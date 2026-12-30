# Silver layer: config-driven DuckDB transforms over bronze Delta

Silver turns the raw, minimally processed bronze tables that the demo parser lands into trustworthy,
analysis-ready event and state tables. Bronze keeps raw enum codes and every event the parser saw. Silver
decides what is a real round, who a player really is, which clan a row belongs to, which maps are unusable,
and it adds the derived fields. It is the layer where "the data is wrong in this particular way" is
turned into explicit, tested rules.

The engine is plain Python plus [DuckDB](https://duckdb.org/). It reads bronze Delta tables from the object
store with DuckDB's `delta_scan` and writes silver Delta tables back with `delta-rs`. There is no JVM, no
cluster and no catalog service involved.

## Where it sits

```mermaid
flowchart LR
    P[Demo parser<br/>Go, raw facts only] --> B[(Bronze Delta<br/>raw enums, all events)]
    ID[(Identity tables<br/>HLTV metadata in Postgres)] --> S
    B -->|delta_scan| S[Silver engine<br/>DuckDB + config.yaml]
    S -->|delta-rs, one commit per table and run| SD[(Silver Delta<br/>about 19 tables, partitioned by match_date)]
    S --> RJ[dq_rejected_maps<br/>map-level verdicts]
    SD --> G[Gold marts<br/>dbt + DuckDB]
    SD --> GT[Ground-truth replay gate<br/>silver vs HLTV scoreboards]
    G --> BI[Dashboards, ML, agent]
```

The parts around it have their own documentation: ingestion and the Go parser are covered in
[ingestion](../docs/components/ingestion.md), the gold marts in [../gold/README.md](../gold/README.md), and
the end-to-end narrative in [the data lakehouse overview](../docs/components/data-lakehouse.md). The grain
and keys of the tables are in [the data model](../docs/data-model.md).

## What silver does

| Concern | What silver does |
|---|---|
| Enums | Integer codes become strings (team side, hit group, bomb site, weapon class, round end reason). One source of truth: `enum_mappings.py`. |
| Derived fields | Round clock fields, kill classification (wallbang, knife, suicide, team kill), flash effectiveness, bomb timing, item prices (from the shared `weapon_prices` table in `common/`). |
| Round integrity | A round is one *round instance* (one RoundStart tick), not a `round_num` label. Pre-live warm-up rows and voided rows (before a backup-restore) are removed, aborted and post-round instances are kept and flagged, round numbers are recomputed from the score sum. |
| Identity | Players and teams are resolved to HLTV ids against the identity tables of the platform Postgres database. Steam ids that bronze corrupted by float rounding are repaired per map before resolution. |
| Clan hygiene | One majority clan per player and map is voted over all tables; minority labels are relabelled, never deleted. Team rows are stamped with the clan of their starting-side slot. |
| Non-players | Coaches and observers are detected and excluded from team money, equipment and alive-player aggregates; player tables keep the rows and carry `is_non_player`. |
| Map verdicts | `dq_rejected_maps` lists maps that cannot be trusted (see below), and maps whose rows are unusable are purged from every other silver table. It also marks [held matches](#deferred-matches), which keep their rows. |
| Data-quality gates | Per-entity filters from config, plus gates that fail the run instead of silently thinning data. |

## How it is built

### Config-first, one pipeline class per entity

Everything that differs between entities is declared in [`pipeline/config.yaml`](pipeline/config.yaml)
(and its local twin [`pipeline/config_local.yaml`](pipeline/config_local.yaml)): which bronze source an
entity reads (`bronze_source_name`), deduplication keys, merge keys and the ordering column, DQ filter
conditions, partition columns and the tie-break rule. The Python side holds the logic that cannot be
declared: [`duckdb_base_pipeline.py`](pipeline/duckdb_base_pipeline.py) is the shared base class,
[`duckdb_entity_pipelines.py`](pipeline/duckdb_entity_pipelines.py) the per-entity pipelines registered in
`DUCKDB_PIPELINE_REGISTRY`, and [`duckdb_runner.py`](pipeline/duckdb_runner.py) the orchestrator behind the
`local_runner` CLI.

Each entity is processed as one chain of SQL CTEs built by `_build_pre_transform_ctes`, in a fixed order:

```mermaid
flowchart LR
    A[Read bronze window] --> B[Round-instance filter]
    B --> C[Steam-id repair by map]
    C --> D[Identity resolution]
    D --> E[Deduplicate]
    E --> F[Round numbering]
    F --> G[Team stamping]
    G --> H[Clan relabel]
    H --> I[Entity transform + DQ filters]
    I --> J[Boundary-row guard]
    J --> K[Write per-date partition]
```

The order matters and is guarded by tests. For example every entity transform must read the relation
returned by `_build_pre_transform_ctes`, never an earlier CTE, otherwise it would skip round renumbering
and the clan relabel.

### Deterministic deduplication

Bronze contains duplicates and conflicting rows (for example conflicting `round_events` rows for the same
round). Every deduplicating entity orders duplicates totally: `merge_sequence_by DESC`, then entity-specific
tie-break terms, then an md5 content hash of the whole row as the last term. Two runs over the same data
keep the same row regardless of input order or thread count. `test_dedup_tiebreak_determinism.py` shuffles
the input and compares one thread against many for every entity of both configs.

### Windowed, idempotent writes

Silver is partitioned by `match_date` and written once per run ([`run_outputs.py`](pipeline/run_outputs.py)):

- The entities hand their rows to the run, which keeps them as parquet files in the DuckDB temp directory.
  After the last entity, every output table gets one commit for the whole window (`replaceWhere` semantics in
  Delta), the tables concurrently. A step of the same run that reads one of these tables (the SteamID
  authority, the rejected-maps detection) reads the run's rows.
- A run **owns** every date in its window. The commit also removes the window dates the run produced no row
  for (a map that moved to another date, or vanished from bronze), so stale rows cannot survive a rerun. An
  entity that failed commits nothing.
- When the commit of one table fails, the other tables are still committed and the run fails. Re-running the
  window is safe and never produces duplicates.
- A commit streams the held rows and writes them as one stream, so its memory does not grow with the rows of the
  window. With one stream per CPU, delta-rs would queue without limit the rows it cannot encode as fast as they are
  read. delta-rs fixes the number of streams once per process, so a run sets it before anything else
  (`limit_delta_writes_to_one_stream` in [`delta_snapshots.py`](pipeline/delta_snapshots.py)).
- A window run that does not finish (a failed entity or commit, a killed process) is built again. Before anything
  else it records the dates of its window in `unfinished_window_dates`
  ([`unfinished_windows.py`](pipeline/unfinished_windows.py)), under its output prefix, and it removes them only
  after every commit and every step after the commits succeeded. Both date selections take the recorded dates,
  whether silver had built them before or not. A run of fewer than all enabled entities removes only what it
  recorded itself. Not recorded, so not brought back by this: the dates of a window that never started (the later
  windows after a failed one, a refused start) and of a run that died before it wrote the record.
- Dates to build are not picked by hand or by "yesterday". [`window_selection.py`](pipeline/window_selection.py)
  compares bronze ingestion dates with the silver build time and returns the dates that are new, changed or
  never built, grouped into runs of consecutive days. `incremental` selects only what bronze changed, the recorded
  dates of unfinished runs and the dates of [released matches](#deferred-matches); `backfill` also adds every
  bronze date silver has no rows for.
  It first lists the files of the two Delta logs (partition value, write time and the per-file statistics of
  `ingest_date` and `transformation_timestamp`; no data file is read) and compares by rows, with the
  `(match_id, map_partition)` sets, only the dates that could be selected; a date silver built from files that
  have not changed since is left out. `--full-read` compares every date by reading both tables.
- The cost of a real window is dominated by Delta snapshot loads and commits over object storage, not
  compute, so a run has one commit per output table and window, one open table per output shared across the
  run, and the rejected-maps detection reads each source once.

### SteamID authority ordering

Bronze steam ids are the weakest link (see Identity below), so a run builds `economy_events` first and
repairs every other entity from it. [`docker/run_silver_window.sh`](docker/run_silver_window.sh) starts one
`local_runner` process (identity setup, `match_metadata` and the registries run once) that

1. builds `economy_events` with the steam-id authority pinned to `bronze`
   (`--steam-id-authority-layer-for economy_events=bronze`), then
2. builds all other entities (`kill_events`, `damage_events`, `player_states`, `round_events`,
   `dq_rejected_maps`, ...) with the authority switched to the `silver.economy_events` rows the same run built
   and holds; the lake gets them at the run's commits (`--steam-id-authority-layer silver`).

`match_metadata` is always forced first, then the authority source entity, and `dq_rejected_maps` always last,
because the verdicts read the silver output of every event entity. If the authority source entity fails, the
entities that read it are skipped and the run exits non-zero.

### Registries before the first write

A run that writes a date window builds its run-wide registries before its first entity and fails, writing no
silver table, when one cannot be built in full: the round instances (from bronze `round_events`, `event_index`,
`freeze_time_changed_events` and `kill_events`) with their event-index map, the round numbering and, with clan
cleaning on, the clan majority over every table that votes and the team side evidence. Without this an entity
goes on with a weaker rule and the dates count as built. The failed run's dates stay recorded, so the window
selection takes them again. So a lake needs all these bronze tables to build silver windows. Runs that write
nothing or have no date window keep the weaker rules.

## Identity: where a player is decided

Identity resolution (`pipeline/identity_resolution.py` plus the shared resolver under the root `pipeline/`
tree) matches the clan names, nicknames and steam ids seen in a map against the HLTV roster of that match,
held in the identity tables of the platform Postgres database. The rules worth knowing:

- Steam ids rounded by a float64 column in some old bronze batches (a multiple of 16, within 8 of the real
  id) are "ghosts" that never belong to a player of that map. They are repaired against the map's own
  `player_states` ids ([`steam_id_map_repair.py`](pipeline/steam_id_map_repair.py)); ids of other maps are
  never candidates.
- The expected roster of a map is the HLTV roster completed from other maps and the scoreboard; one HLTV
  team id per team. `identity_resolution.strict: true` (both checked-in configs) fails the run when the
  identity results cannot be produced for every map; a player who stays unresolved does not fail it.
- The identity dictionary keeps the state of the **newest observation** (by match date, not by run time),
  so re-running an older date can add history but never overwrite newer state.
- Team-name normalisation has exactly one definition (Greek and Cyrillic look-alikes folded to Latin,
  case and punctuation removed); the SQL form is built from the same constants as the Python form and a
  parity test sweeps every code point.

### Team names for demos without them

A demo recorded on a server without team names has a blank clan name on every row, or from some round on, and the map
is rejected as `blank_clan_identity`. A run with a date window fills those blank cells in its copy of bronze, before
identity resolution, from the lineups of the match ([`demo_team_names.py`](pipeline/demo_team_names.py)). It splits
the players of the map into two groups by who shares a side within a round and resolves each player to an HLTV team,
storing nothing about the map in the identity database. The map is filled only when both groups have at least five
players (a coach is named with his group but not counted), every player is on his group's side in at least 90 % of his
rounds, each group has at least three identified players who all belong to one team, and the two teams differ. A group
takes the name the demo has for it, where there is one, else the team name of the match metadata, and identity
resolution must map that name to the group's team. A round number can be started more than once, with the sides
swapped (a restart, a restored or a knife round), so team cells are filled per start of a round, from the sides the
players hold in it; a map is not filled when a start has a blank cell that only its side can fill and neither its
player states nor the rows that carry its start tick tell the sides. Any other map stays blank, and so stays rejected.
The run statistics (`demo_team_names`) list the filled and the refused maps with the reason, and each refused map is
logged as a warning.

Only maps with a decided round that lacks a team name are touched. A run without a date window fills nothing, bronze
is not changed, and the map kill signatures are computed from the unfilled rows.

### Deferred matches

With `identity_resolution.defer_unresolved_matches: true` (both checked-in configs; a deployment without an HLTV
metadata database sets `false`) a match is held while one of its players has no HLTV identity, unresolved
or the loser of a conflict. A held match is published and marked, so a consumer can filter it. Such an id blocks
its match when the map shows that it played: the non-player flag is false, or it has a kill or a death while unflagged. A non-player and an id on the do-not-map list never block. An
id without any event state on a map that has them blocks too, unless it is a sixth or later member of a team (a
coach or an observer). The exact rule is in [`match_deferral.py`](pipeline/match_deferral.py).

- Every map of the match gets an `unresolved_player` row in `dq_rejected_maps`. The row is a mark: the match keeps
  its rows in every silver table, gold publishes it, and the gold table `held_maps` lists its maps. A consumer leaves
  held matches out with an anti-join on `(match_id, map_partition)`. A map that also has another reason is treated
  as that reason says, so a map with unusable rows is still purged and stays out of gold.
- `deferred_match_maps` holds, per map with a blocking id, who blocks and what is needed to judge the map again.
- `deferred_match_history` keeps one record per match and holding period, for every match with a map in
  `dq_rejected_maps`, whatever the reason: held since, rejection reasons, affected maps, blocking ids (empty when no
  player blocks the match), released at. A match with only some maps rejected gets a record too. Rejections are
  recorded with deferral on or off. `released_at` is set by the first run of the match's window that finds no
  rejected or deferred map of it, or no match. The history holds what runs saw; earlier rejections are not
  backfilled.
- A run with deferral on fails when it has no identity results, instead of publishing unmarked matches nobody
  judged.
  Both tables are written under the run's output prefix.

A held match is released by itself. Every date selection, `incremental` or `backfill`, judges the deferred maps of
the silver prefix it compares against: the resolver runs on the stored observations with the current HLTV rosters,
identity dictionary, overrides and do-not-map list, and stores nothing. A match with no blocking id left on any of
its maps is released: its date is selected and listed in `released_matches` of the selection line, and the build of
that date fills the identity and removes the mark. A match that still has a blocking id does not select its date.
A date with deferred matches counts as built on the day its deferral rows were written, so a date whose matches are all held is not selected
again and again. With deferral on the selection needs `IDENTITY_RESOLUTION_POSTGRES_DSN` and fails without it.

### Marking already built silver

[`held_match_marking.py`](pipeline/held_match_marking.py) applies the same rule to the maps silver already holds in
a date range, without rebuilding them: the identities are resolved from the silver rows with the current rosters,
dictionary, overrides and do-not-map list, and the identity database is opened read-only. It reports the held
matches, the blocking ids by waiting matches and, apart from those, the maps that are not held but hold a NULL player
id which resolves today. With `--apply` it adds the missing `deferred_match_maps` rows, `unresolved_player` rows and
history records and changes nothing else; a deferral row it adds is dated to the last silver build of its date, so
the date selection picks what it would have picked. Do not apply while a silver run builds a date of the range.

In the silver image it runs from `/opt/silver` with `--entrypoint python`, with the `OVH_S3_*` variables,
`CS_IDENTITY_PACKAGE_PATH` and `IDENTITY_RESOLUTION_POSTGRES_DSN` in the environment of the container.

```bash
# from silver/ ; a dry run without --apply ; --output takes another silver root
python -m pipeline.held_match_marking --match-date-from 2026-01-01 --match-date-to 2026-06-30
```

## Data quality

Three tiers, from cheap to strict:

1. **Entity filters** declared in config (`data_quality.filters`), for example `alive_players BETWEEN 0 AND 5`.
2. **Gates that fail the run.** The boundary-row guard counts, per map, the boundary events (`round_start`,
   `freeze_time_start`, `freeze_time_end`, `round_end`) that a DQ filter or the restore voiding removed from
   live rounds, and aborts when one map loses more than `data_quality.boundary_row_guard.max_removed_events_per_map`.
   Gold reads team money at exactly those rows, so a quietly dropped boundary row would turn into a NULL
   buy type downstream. The threshold is required by config validation and has no default in code.
   `event_state_availability` fails a window when a recent map is not fully captured and is not on the
   explicit, reasoned allow-list.
3. **Map verdicts** in `dq_rejected_maps`. One rule per reason, no lists of ids (except `foreign_demo`, the
   one list a person maintains): `partition_out_of_range`, `no_usable_round`, `foreign_demo`,
   `overlapping_recordings` (two recordings under one map key), `no_state_tables`, `duplicate_recording`
   (the same demo filed under two map keys) and `blank_clan_identity` (a row that needs a team name has none,
   also after the [team names from the lineups](#team-names-for-demos-without-them)). Maps of the first six reasons are
   purged from every other silver table; only the verdict row remains. Gold excludes all of them through
   one shared key model per generation: `int_rejected_map_keys` (gold_v2), `gold_rejected_maps_keys` (legacy).

On top of the unit tests, a read-only **ground-truth replay** ([`groundtruth_replay/`](groundtruth_replay/))
compares silver against HLTV scoreboards (kills and deaths per player-map, round tally, empty rounds, rows
before the live start, stamped team ids) and gates a rebuild with thresholds in its config. The kill
extraction rule of the duel-rating model, which follows the same round-instance logic as gold, reproduces HLTV's per-player kills and deaths
exactly for 98.09 percent of player-maps over 8,645 maps.

### Map kill signatures

The `duplicate_recording` rule and the map-name check compare the maps of a window with every map ever recorded.
So that a run does not read all of bronze `kill_events` for that, `silver.map_kill_signatures` holds what the two
checks need, one row per map: the match date, the HLTV team names and the clan names as bronze holds them, digests of the kill
sequences, the map name and layout features of the kill positions, plus a digest of the SQL that computed the row
and one of the bronze files of its date ([`map_kill_signatures.py`](pipeline/map_kill_signatures.py)). A window run
computes the rows of its own dates from bronze, and also those of every other stored date whose bronze files changed
(a late demo, a new ingest copy, a removed map, a compaction); it drops the dates bronze no longer lists. A table
that lacks a current column or was computed by another definition is built again by the next run, from all of bronze.

The window runs keep the table up to date, so no step is needed after bronze changes or after an upgrade. To build
it again by hand, which reads every bronze kill row once and replaces the stored table, run from the repository root:

```bash
python -m silver.pipeline.rebuild_map_kill_signatures [--config PATH] [--output SILVER_ROOT]
```

Do that to create the table before several windows run in parallel on a silver root that has none (otherwise each
of them builds it), or when the stored table itself is suspect.

## Event-state availability

`silver.event_state_availability` reports, per `(match_id, map_partition, match_date)`, whether the parser
captured the event-state snapshots (`event_index`, `player_event_states`, `team_event_states`). Its status is
`captured`, `partial` or `unavailable`. Missing rows mean "not captured", never "zero money" or "nobody
alive": consumers must check `event_state_capture_status` before using state-derived features. Gold routes
per map through this table instead of gating on a date. Coverage denominators and the allow-list of known
exceptions are in `pipeline/config_local.yaml`.

## Directory structure

```
silver/
  pipeline/                       # the active engine
    config.yaml, config_local.yaml  # entity, DQ and identity configuration
    duckdb_runner.py              # run_pipeline_duckdb(), orchestration, entity ordering
    duckdb_base_pipeline.py       # shared CTE chain: instances, repair, identity, dedup, numbering, stamping
    duckdb_entity_pipelines.py    # per-entity pipelines and result batching
    local_runner.py               # CLI entry point
    window_selection.py           # which dates to build (incremental / backfill)
    held_match_marking.py         # marks held matches in already built silver
    round_instances.py, round_numbering.py, team_stamping.py, clan_majority.py
    steam_id_map_repair.py, identity_resolution.py, non_player_detection.py
    rejected_maps_dq.py, rejected_maps_purge.py, boundary_row_guard.py
    duplicate_recordings.py, map_kill_signatures.py, rebuild_map_kill_signatures.py
    window_sources.py                # one read of each bronze table of a window run
    run_outputs.py, delta_snapshots.py, delta_table_properties.py and .yaml
    README.md, LOCAL_TESTING_GUIDE.md
  groundtruth_replay/             # read-only gate against HLTV scoreboards
  maintenance/                    # Delta compaction, vacuum, table properties
  docker/                         # silver image and the window entrypoint (run_silver_window.sh)
  tools/                          # one-off rebuild tooling
  tests/                          # pytest suite
  enum_mappings.py, item_values.py  # shared constants used by the engine
  silver_schema.sql, postgres_schema.sql  # reference DDL (silver tables, HLTV metadata schema)
  archive/                        # retired Spark pipeline and its tests (not maintained)
  RUNBOOK_windowed_silver_gold_rebuild.md
```

The silver tables, all partitioned by `match_date`: `match_metadata`, `round_events`, `kill_events`,
`damage_events`, `flash_events`, `grenade_events`, `weapon_fire_events`, `economy_events`, `bomb_plant_events`,
`bomb_defuses`, `bomb_pickup_drop_events`, `freeze_events`, `event_index`, `player_event_states`,
`team_event_states`, `player_states`, `team_states`, `event_state_availability`, `dq_rejected_maps` and
`unfinished_window_dates` (the dates of window runs that have not finished, see above).
`player_states` and `team_states` are per-tick snapshots and by far the largest; always filter by
`match_date` first and prefer the event-state tables.

## Running and testing

Local runs need the five `OVH_S3_*` object-storage variables (endpoint, access key id, secret, bucket,
region). All are required and none has a default; a missing one makes the runner exit naming the variable.
Use read-only credentials for development. Native Windows is not supported for local runs; use WSL or Linux.

```bash
# from silver/ ; the shared package must be installed once: python -m pip install -e ../common[duckdb]
python -m pipeline.local_runner --engine duckdb --entities kill_events --no-write

# a date range, still without writing
python -m pipeline.local_runner --engine duckdb \
  --entities kill_events freeze_events \
  --match-date-from 2026-04-10 --match-date-to 2026-04-13 --no-write

# resource knobs for bigger windows
python -m pipeline.local_runner --engine duckdb --entities kill_events \
  --match-date-from 2026-04-10 --match-date-to 2026-04-13 \
  --duckdb-threads 2 --duckdb-memory-limit 8GB --duckdb-temp-directory /tmp/duckdb-tmp
```

Without `--output` the runner writes to the `silver` prefix of the configured bucket; pass
`--output s3://<bucket>/<scratch-prefix>` to write elsewhere. Full windows against the real lake are run
through the `lake_runs` supervisor in a container (see the
[windowed rebuild runbook](RUNBOOK_windowed_silver_gold_rebuild.md) and the deployment documentation), not
from a laptop.

```bash
cd silver
pytest tests/                       # whole suite
pytest tests/test_dedup_tiebreak_determinism.py tests/test_boundary_row_guard.py   # focused
# read-only acceptance gate (needs HLTV exports and lake read access):
python -m silver.groundtruth_replay --config silver/groundtruth_replay/config.yaml --output-dir <dir>   # from the repo root
```

The test suite imports the shared `cs_platform_common` package, so install it first
(`python -m pip install -e common` from the repository root). Continuous integration runs an enumerated
subset of `silver/tests` in a PySpark-free environment rather than collecting the whole directory.

## Design notes

- **Rules, not repairs by hand.** Every known defect in bronze (ghost steam ids, replayed rounds, duplicate
  recordings, coach rows) is handled by a general rule with a test and, where possible, a replay-gate
  metric, instead of per-map patches.
- **Relabel, never delete** for clans; **flag, never silently drop** for aborted and post-round instances;
  **fail loudly** rather than thin data when a gate is crossed.
- **Cheap to rerun.** Per-date overwrite plus owned-date clearing makes every window a pure function of
  bronze, which is what allows a full rebuild from bronze without re-parsing a single demo.
- **No secrets or defaults in code.** The object store is reached only through
  `cs_platform_common.lake_access`; a pipeline without lake settings is valid only for local paths.
- **Silver ids, gold facts.** Silver resolves identity and integrity once; gold never re-derives them.

## Legacy

The first implementation of silver was PySpark on Databricks (Delta Live Tables). It was replaced by the
DuckDB engine and is **legacy and unsupported**:

- The Spark pipeline classes and Databricks orchestrator are archived under [`archive/`](archive/); the
  Spark local runner and its metastore tooling were removed.
- The top-level entity modules (`kill_events.py`, `bomb_events.py`, `damage_events.py`, `round_events.py`,
  `flash_events.py`, ...) and `common.py` are the original PySpark transformations. They remain importable
  and some are still covered by tests, but the DuckDB engine does not use them (apart from the shared
  `enum_mappings.py` and `item_values.py`). Do not build new work on them.
- Some silver modules still import PySpark at load time, so the `pyspark` package stays installed in the
  image; a JVM is never started.

## More documentation

- [Pipeline package notes](pipeline/README.md) and [local testing guide](pipeline/LOCAL_TESTING_GUIDE.md)
- [Windowed silver and gold rebuild runbook](RUNBOOK_windowed_silver_gold_rebuild.md)
- [Maintenance runbook](maintenance/SILVER_MAINTENANCE_RUNBOOK.md) (compaction, vacuum, table properties)
- Ground-truth replay: [`groundtruth_replay/`](groundtruth_replay/)
- Next layer: [gold](../gold/README.md); overview: [data lakehouse](../docs/components/data-lakehouse.md);
  keys and grains: [data model](../docs/data-model.md)
