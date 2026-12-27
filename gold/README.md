# Gold layer: dbt marts, schema contracts and a semantic catalog

Gold turns the clean silver tables into the analytical facts and dimensions that dashboards, the
machine-learning models and the analytics agent consume. It is a [dbt](https://www.getdbt.com/) project that
runs on **DuckDB** (`dbt-duckdb`), reads silver Delta tables (the legacy marts straight from object storage
with `delta_scan`; gold_v2 from a local slice of the window, prefetched from the lake or, in a `silver-gold` lake
run, from the silver step's window copy) and writes its marts back as Delta tables.

Gold does not re-derive what silver already decided. Identity, round integrity and rejected maps are
settled in silver; gold's job is grain, joins, atoms and a governed vocabulary of measures on top.

## Two generations of marts

| | Legacy gold | gold_v2 |
|---|---|---|
| dbt tag | `gold` | `gold_v2` |
| Models | `models/marts/gold/` (`gold_player_round_stats`, `gold_economy_round`, `gold_trades`, ...) | `models/marts/gold_v2/` (`fact_*`, `dim_*`, `int_*`) |
| Lake prefix | `warehouse/gold/` | `warehouse/gold_v2/` |
| Status | **Frozen**: not developed further, kept as the reference for parity checks and for consumers that have not migrated yet | **Current** build target |
| Design | One wide model per question | A small set of atom-level facts plus a semantic catalog; rates are catalog metrics, not stored columns |

gold_v2 is built in a parallel prefix on purpose: the legacy marts stay readable while consumers migrate, and
a parity harness compares the two. Several downstream readers (the dashboard serving views, the analytics agent
and some ML loaders) were written against the legacy tables and are being moved over; check each consumer
before assuming which generation it reads.

## Where it sits

```mermaid
flowchart LR
    S[(Silver Delta<br/>match_date partitions)] -->|prefetched window slice| I[int_* SQL intermediates<br/>the only place that touches silver]
    PG[(HLTV metadata<br/>Postgres, read-only attach)] --> M
    I --> M[Terminal Python models<br/>fact_* and dim_*, ref-only]
    M -->|delta-rs predicate overwrite| G[(gold_v2 Delta<br/>warehouse/gold_v2)]
    G --> C[Semantic catalog<br/>grain, measures, policies]
    G --> BI[SQL serving views<br/>Evidence app retired]
    G --> ML[ML feature readers]
    C --> AG[Analytics agent]
```

## The gold_v2 model

Twelve facts and a few dimensions, each described by a spec card in
[`models/marts/gold_v2/specs/`](models/marts/gold_v2/specs/) and a catalog entry in
[`catalog/`](catalog/).

| Mart | Grain |
|---|---|
| `fact_player_round` (hub) | player x round |
| `fact_team_round` | team x round |
| `fact_economy_round` | team x round (freeze-time money, equipment, buy type) |
| `fact_match_player` | player x map |
| `fact_match_team` | team x side stint (a stint ends at every side swap) |
| `fact_map_outcome` | team x map |
| `fact_clutch` | one 1vN clutch opportunity |
| `fact_opening_duel` | first kill of a round |
| `fact_trade` | (trade kill, original death) pair |
| `fact_weapon_usage` | player x round x weapon |
| `fact_pistol_followup` | player of the pistol-winning team x pistol win |
| `fact_position_sample` | player x round x sample offset (10 s, 25 s, 40 s after freeze end) |
| `dim_player_identity`, `dim_team_identity` | player or team observed on a map, with resolution status |
| `dim_team_rank_asof`, `dim_players`, `dim_team` | HLTV reference data, attached read-only from Postgres |
| `held_maps` | map of a held match (a match with a player without an HLTV identity) |

The build order is a plain dbt DAG. Silver is read only inside the `int_*` intermediates (round spine,
cleaned kills, team and player round state, scoped event reads); the terminal `fact_*` and `dim_*` models
are Python models that `ref()` only other gold_v2 models (except `held_maps`, below), convert the relation to Arrow and write it with
`gold_pipeline/delta_writer.py`.

### Design rules worth knowing

- **Atoms only.** Marts store counts and sums, never rates. An average is a sum and a count; the division
  is declared once in the catalog with an identical numerator and denominator population. This removed a
  class of bugs where two dashboards computed "the same" rate over different row sets.
- **Policy-neutral facts.** Marts keep every row and carry identity state as columns (`*_hltv_id`,
  `*_identity_status`). Whether to drop unresolved identities is a per-measure policy in the catalog
  (`strict_hltv`, `synthetic_fallback`, `keep_all`), so consumers choose it explicitly.
- **Canonical names win.** Display names come from identity resolution only; raw per-round names are
  diagnostic columns.
- **Map-grain keys everywhere.** `match_id` identifies a series, not a map, so every round- or map-grain
  key carries `map_partition` (see the [data model](../docs/data-model.md)).
- **Event-state routing by capture, not by date.** Rounds on maps whose event-state snapshots were captured
  use exact boundary states; other rounds fall back to sampled tick states. The decision is read per map
  from `silver.event_state_availability`.
- **One exclusion rule.** `int_rejected_map_keys` is the single key set of rejected and
  incomplete maps of the window (the legacy `gold_rejected_maps_keys` holds all history and serves the legacy
  marts); the round spine anti-joins it so every mart inherits the exclusion, and a leakage test checks every
  mart against the same set.
- **Held matches are published.** A match with a player who has no HLTV identity is in the facts and
  dimensions, with NULL player ids for that player. `held_maps` (`match_id`, `map_partition`, `match_date`)
  lists its maps; a consumer that leaves such matches out anti-joins it on `(match_id, map_partition)`. Every
  run rewrites the table as a whole with every held map of the lake, whatever its window, and writes it with
  its schema when there is none. A held map that also has another rejection reason stays excluded from the
  facts. Two runs may write the same prefix at once: the model takes the table version, reads
  `dq_rejected_maps`, and commits against that version only; after a lost commit it reads and writes again.
- **Deterministic windows.** Window functions over shared keys carry a total `ORDER BY`, because ties would
  otherwise follow thread scheduling and make two identical builds differ.

## Windowed, idempotent builds

Gold is built one date window at a time (7 days, 8 inclusive, by default) by
[`scripts/rebuild_gold_v2_dbt_weekly.py`](scripts/rebuild_gold_v2_dbt_weekly.py). For each window it runs one
dbt process that builds the intermediates and the terminal marts; on a Windows host it runs two processes against
the same DuckDB file (intermediates, then marts), because one process crashes there. Terminal models write with a
predicate overwrite (`match_date` inside the window), so re-running a window replaces exactly its own days. There is
therefore no accumulated state and no full-refresh path. `--threads` (default: `DBT_THREADS`, else 1) builds and
writes independent models at the same time; a lake run takes the number from the host configuration
(`gold_dbt_threads`). A model that fails to write fails the run.

Before the intermediates of a window, the driver reads each silver table they use once, limited to the
window's dates and to the columns the models use, all tables at the same time, into the run's DuckDB file
(`DBT_DUCKDB_PATH`; [`gold_pipeline/silver_window_prefetch.py`](gold_pipeline/silver_window_prefetch.py)). The
intermediates, and the gold_v2 data tests that read silver, read those local tables through the dbt source
`silver_window`, so no node of the chain pays a Delta snapshot load of the lake. Those tests require the window,
like the key model they read (`int_rejected_map_keys`): without a window they fail at compile.
`--silver-source-dir DIR` reads the silver tables from local Delta tables (`DIR/<table>`) instead of the lake.
The one read of the lake beyond that is for `held_maps`: the `unresolved_player` rows of `dq_rejected_maps` of
every date, read when the table is written, from the lake also when `DIR` holds the window.

`dbt_project.yml` creates the DuckDB S3 secret on start from the shared `OVH_S3_*` environment contract,
scoped to the bucket prefix so that a stray ambient secret on the host cannot win the lookup. Silver's
location for the `silver` source (legacy marts) is in [`models/sources/silver.yml`](models/sources/silver.yml).
The gold_v2 prefetch takes it from [`gold_pipeline/duckdb_paths.py`](gold_pipeline/duckdb_paths.py) (or from
`--silver-source-dir`). Both read the same variables, which
[`tests/test_silver_source_path.py`](tests/test_silver_source_path.py) pins; no model hand-writes a silver path.

## Quality: contracts, tests and the semantic catalog

- **Schema contracts.** Native dbt contracts cannot be used on Python models, so the custom generic test
  `schema_contract` describes the on-disk Delta table and fails when the live schema differs from the declared
  columns and types. Schema changes follow an additive, versioned policy
  ([`docs/schema_evolution_policy.md`](docs/schema_evolution_policy.md)); a deliberate change goes through the
  driver's `--schema-evolution` option on the first window only.
- **Window-scoped tests.** Source-level dbt tests compile to full-history scans, so DQ tests run against the
  window: leakage of rejected maps, canonical-identity coverage, team ids that do not belong to the match,
  freeze-spend boundary order, kills before the live start. Negative-control tests prove each SQL check
  catches its named defect on a fixture.
- **Semantic catalog.** [`catalog/`](catalog/) holds one YAML per mart (grain, dimensions, measures,
  additivity) plus [`policies.yaml`](catalog/policies.yaml), the only home of shared vocabulary and named
  constants such as the 5-second trade window or the equipment-value thresholds of buy types.
  [`catalog/lint.py`](catalog/lint.py) enforces twelve rules (grain uniqueness, additivity, ratio
  discipline, one rating proxy catalog-wide, ...).
- **Parity harness.** [`gold_pipeline/parity_harness.py`](gold_pipeline/parity_harness.py) compares gold_v2
  metrics with the frozen legacy marts. Differences caused by the rebuilt silver are listed with reasons in
  [`models/marts/gold_v2/pins/known_deltas.md`](models/marts/gold_v2/pins/known_deltas.md); an unexplained
  mismatch is a failure.

## Directory structure

```
gold/
  dbt_project.yml, profiles.yml.example, requirements-dbt.txt
  models/
    sources/            # silver.yml (single silver path), platform_pg.yml (HLTV reference, lineage only)
    staging/silver/     # stg_silver_* for the legacy marts
    marts/gold/         # legacy marts (frozen)
    marts/gold_v2/      # int_*, fact_*, dim_*, specs/ (one spec card per mart), pins/ (parity pins)
  macros/               # scope predicates, lake S3 contract, schema_contract and leakage tests
  gold_pipeline/        # Delta writer, window bootstrap, paths, parity harness, schema evolution
  catalog/              # semantic catalog YAML, policies.yaml, lint.py
  scripts/              # rebuild_gold_v2_dbt_weekly.py (current), rebuild_gold_dbt_weekly.py (legacy)
  tests/                # pytest: SQL logic on fixtures, contracts, guards
  docs/, pipeline/      # schema-evolution policy, BI semantic contracts, operations notes
  gold_powerbi_*.sql    # thin serving views for BI
```

## Running and testing

```bash
# one-time setup (from gold/)
python -m pip install -r requirements-dbt.txt
python -m pip install -e ../common            # shared lake_access package
mkdir -p ~/.dbt && cp profiles.yml.example ~/.dbt/profiles.yml

# offline: print the windows and the exact dbt commands, touching nothing
python scripts/rebuild_gold_v2_dbt_weekly.py --dry-run --start 2026-04-01 --end 2026-04-14

# semantic catalog lint (needs only PyYAML)
python catalog/lint.py

# unit and guard tests; CI sets no OVH variable, the tests inject their own
python -m pytest tests -q
```

A real build needs the five `OVH_S3_*` variables (endpoint, access key id, secret, bucket, region, none
defaulted) and read access to silver. Pointing a scratch build at a silver copy uses `SILVER_PREFIX`, and
the output prefix is separate (`GOLD_V2_PREFIX`). Builds against the real lake run through the `lake_runs`
supervisor in containers; see the [windowed rebuild runbook](../silver/RUNBOOK_windowed_silver_gold_rebuild.md).
When selecting by tag use `+tag:gold_v2` (the leading `+` also builds the upstream intermediates).

## Downstream interfaces

- **BI.** Thin views over the marts for Power BI (`gold_powerbi_views.sql`) and the DuckDB-native serving
  views ([`../dashboards/README.md`](../dashboards/README.md)); the Evidence app that rendered them is retired and Rill is planned. A semantic-contract validation checks
  required columns and types and enforces an additive-only deprecation policy.
- **ML.** Gold facts and sniper feature tables feed the
  [machine-learning component](../docs/components/machine-learning.md).
- **Agent.** The analytics agent queries governed views built on these marts; see
  [analytics agent](../docs/components/analytics-agent.md).

## Legacy and retired pieces

- The legacy `gold` marts and their driver `scripts/rebuild_gold_dbt_weekly.py` are frozen reference code.
- Trino and Hive Metastore are no longer part of the build or serving path. A few residual Trino-era
  names remain in SQL and in older design documents (for example `main.gold_powerbi`-style schema names and
  the superseded `pipeline/DBT_MIGRATION_DESIGN.md`); treat them as historical.
- The sniper feature models (`gold_tables/sniper_features/`) are still waiting for their dbt port.

## More documentation

[Data lakehouse overview](../docs/components/data-lakehouse.md), [data model](../docs/data-model.md),
[silver layer](../silver/README.md), [gold build runbook](pipeline/DBT_RUNBOOK.md),
[spec cards](models/marts/gold_v2/specs/_crosscutting.md), [schema evolution policy](docs/schema_evolution_policy.md).
