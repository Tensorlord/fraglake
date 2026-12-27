# Ingestion: from demo to bronze

This page explains how a Counter-Strike 2 demo file becomes rows in the platform's bronze Delta tables, how HLTV metadata is joined to it, and why the pieces are shaped the way they are. It covers two directories: [`parser/`](../../parser/README.md) (a Go demo parser) and [`pipeline/`](../../pipeline/README.md) (Airflow DAGs, identity mapping, landing). What happens to bronze afterwards is in [`data-lakehouse.md`](data-lakehouse.md). HLTV metadata ingestion and demo acquisition are not part of the public repository; this page describes what the pipeline expects from them.

## The problem

A demo (`.dem`) is a tick-by-tick recording of one map. It contains everything a game server saw, but it knows nothing about the world outside: it has no HLTV match id, no event name, and its players are Steam ids with whatever nickname or clan tag they typed. To analyse professional matches you need both halves:

- **what happened**: kills, damage, grenades, bomb events, economy, positions, at tick resolution, from the demo;
- **who and in what context**: which team and tournament, which real player, which map of the series, from HLTV.

Ingestion produces bronze tables that carry both, in a form that can be re-run safely, without silently trusting either side.

## Overview

```mermaid
flowchart TD
    subgraph Meta["HLTV metadata (Postgres)"]
        EXTM["HLTV metadata<br/>(loaded outside this repo)"] --> PG[("hltv_metadata_bronze")]
    end

    subgraph Acq["Demo acquisition"]
        EXTD["demo files + trigger payload<br/>(external)"] --> TRIG["trigger cs2_demo_processing<br/>with a payload of matches / demos"]
    end

    TRIG --> PREP["prepare batch:<br/>skip processed maps,<br/>resolve match_key, guardrails"]

    subgraph PerMap["Per map (dynamic task mapping)"]
        PARSE["parse_demo<br/>Go parser, one process per demo"] --> CHECK["validate parser output<br/>against the manifest + required tables"]
        CHECK --> ENR["enrich: match_id, map_partition, map_name,<br/>match_date, team names<br/>resolve player identity<br/>remove coach rows, normalise inventory"]
        ENR --> DUP["duplicate-demo check"]
    end

    PREP --> PARSE
    PG --> ENR
    DUP --> MERGE["merge per-map Parquet per match"]
    MERGE --> LAND["Delta write:<br/>delete (match_id, map_partition) slice, append"]
    LAND --> BRONZE[("Bronze Delta tables<br/>partitioned by match_date")]
    LAND --> OPS["upsert fact_demo_processing_ops<br/>(status, parser version, error)"]
    OPS --> PG
```

## 1. HLTV metadata (input)

Enrichment and identity resolution read a Postgres schema, `hltv_metadata_bronze`: finished matches with their maps and veto process, per-map player statistics, teams, players, coaches, events, rosters, transfers and team rankings, modelled as dimensions updated in place (SCD type 1) with roster membership in bridge tables. HLTV metadata ingestion is not part of the public repository; the tables are defined in `silver/postgres_schema.sql` and `pipeline/migrations/`.

This metadata is the "expected world" the demo is compared with: which two teams played, which players are on their rosters, when and at which event.

## 2. Demo acquisition (not included)

Demo acquisition is not part of the public repository. The processing DAG is triggered externally with a payload `{matches: [{match_id, demos: [...]}]}` and expects the `.dem` files under the Airflow demo mount.

## 3. Parsing: raw facts only

For every demo in the payload, the DAG runs the Go [bronze parser](../../parser/README.md) as a subprocess (`BashOperator`, one mapped task instance per demo, with a cap on concurrent parsers). The shell wrapper records the parser's exit code in a file and exits 0 so that the *next* task, not Airflow's generic failure handling, decides what a non-zero exit means: a demo that ends abruptly still produces partial output, and the DAG can mark that map failed with a precise reason while the other maps of the match continue.

The parser's contract is deliberately narrow. It writes the same 14 required Parquet tables for every demo, plus a manifest with row counts, SHA-256 checksums, the parser version and commit, and every feature flag. It never calls out to HLTV or Postgres, never infers anything (no round winners, no "clutch" flags, no price tables) and stores the game's own enum codes. Tick-sampled state (`player_states`, `team_states`) is sampled at a configurable rate; event tables are always complete. Event-linked snapshots (`event_index`, `player_event_states`, `team_event_states`) make "state of all players at the moment of this kill" a join.

The `parse_parser_output` task then validates what came back: required files present, manifest consistent with the files, parser identity captured. Only a map that passes continues.

## 4. Enrichment

`enrich_and_clean_parquet_with_postgres` (`pipeline/dags/tasks/demo_processing_tasks_s3.py`) reads the parser's Parquet files for one map and stamps the context the demo cannot know:

- `match_id` (the HLTV match id; the parser's own `match_id` is only a label derived from the file name), `map_partition` (which map of the series, parsed from the demo file name; split into several files, a map has parts), `map_name`, `match_date`, `ingest_date`, and match-level columns such as team names, HLTV team ids and the event;
- identity columns (below);
- **coach removal**: rows that belong to a coach slot (nickname prefix `coach|`) are dropped from the player-keyed tables;
- **inventory normalisation**: inventory columns are cast to one strict Arrow schema, validated again before the write.

The task writes new Parquet files and leaves the parser's originals untouched, so a failure at this stage can be diagnosed and re-run from the parser output.

### Identity resolution

Mapping "a Steam id with a nickname and a clan tag" to "an HLTV player of an HLTV team" is the part of ingestion where a wrong answer is most expensive, because every per-player statistic downstream depends on it. The resolver (`pipeline/cs_data_pipeline/identity_resolution`) is designed as follows:

- **A pure core.** `IdentityResolver.resolve(context, observed_players, observed_teams)` has no database access. The context holds the expected teams and players of the match (rosters assembled from several HLTV sources, whichever is most complete for that map), already known Steam-id to player mappings, and manual overrides. The result is a list of decisions, each with a score, a status (`confirmed`, `auto_confident`, `needs_review`, `unresolved`), the method that produced it and the candidates that were considered.
- **Explainable methods, ranked.** Manual override, known Steam id, normalised exact alias, roster vote, team alias, safe affix/prefix (a clan tag glued to a nickname), complement inference ("the other team of the match") and unique fuzzy match; the method is recorded on every decision and ranks competing decisions. Thresholds and a minimum margin to the runner-up are named constants; ambiguity yields `needs_review`, not a guess.
- **One-to-one constraints.** One HLTV player cannot be assigned to two Steam ids in a map, and two clans cannot share one team id. When the clan tag disagrees with the roster, the roster of the players under that clan wins (a majority of a five-player line-up is needed), decided for that map only, without editing alias tables.
- **Overrides are scoped.** A manual override can be global or limited to a match/map; a global override that points at a team that is not playing in this match is ignored and the reason is recorded in the evidence, so one bad row cannot hijack a different match.
- **Persisted for audit.** Each run's decisions and evidence are stored in an `identity_resolution` schema, with views for review. A small review UI (`pipeline/tools/identity_mapping_ui`) lets a person inspect decisions and write overrides.
- **Failure behaviour is configurable.** If resolution fails the default is to fall back to a plain nickname lookup and log a warning; a strict mode makes it fail the map instead.

Silver later uses the identity columns as evidence, not as unquestioned truth; see [silver's identity section](../../silver/README.md#identity-where-a-player-is-decided) for how conflicts are repaired at read time.

## 5. Guarding against the same game twice

HLTV and file naming make it possible to land one demo under two map keys (for example the wrong `map_partition`). The duplicate-demo check (`cs_data_pipeline/utils/duplicate_demo_check.py`, task `refuse_duplicate_demos`) compares the **kill sequence** of each incoming map, the sorted set of `(tick, victim_steam_id)` pairs of its `kill_events` (at least 20 kills; killer ids and round numbers are deliberately excluded because older batches have rounded killer ids and silver renumbers rounds), against what bronze already holds under other keys. A demo whose sequence another key holds is refused as a failed result, with the other keys and the evidence named; reprocessing the same key is allowed. When two demos of one batch are the same game, the one whose clan tags carry fewer of the match's HLTV team names is refused, and equal evidence lands both and leaves the decision to silver.

The definition of "same kill sequence" lives in one module (`utils/kill_sequence.py`) that silver's duplicate-recording rule also reads, so the two layers cannot disagree. The measured cost of the check on the real bronze table is about 10 s per call for up to four demos with 1.2 GB peak memory, dominated by opening a table made of hundreds of small files (measured 2026-11-30). The check reads before it writes, so two runs landing one game at the same instant can both pass; silver rejects one of them.

## 6. Landing and idempotency

After the per-map tasks, the maps of each match are merged into one Parquet file per table and written to Delta (`upload_parquet_to_minio`, using `delta-rs`) with its own limit on concurrent uploads.

- **Delete then append.** For each table, the exact `(match_id, map_partition)` pairs present in the incoming data are deleted from the target table, then the data is appended. A retry, a forced reprocess or a re-run of a subset of maps therefore replaces its own slice and touches nothing else. Rows with a NULL key are refused outright, because a `NULL` can never match the delete predicate and would be duplicated on every rerun.
- **One demo per slice.** The main DAG takes `map_partition` from the run configuration, or else from the file name (map 1 when the name has no readable map number). When two demos of one match resolve to the same value, the match is not parsed: each of its new demos fails with the reason and the other matches of the run go on. Rerun it with a distinct `map_partition` for each demo. The check covers the demos of one run. A `map_partition` given in the run configuration is also the map number of the demo's status row, and picks the map from HLTV's list when the file name names none.
- **Partitioning.** Tables are partitioned physically by `match_date` only; `match_id` and `map_partition` stay ordinary columns. This keeps partition counts bounded; the slice delete is a predicate on ordinary columns.
- **Schema contract.** Required columns and types (`map_name`, `event_id` as string, the typed inventory struct) are validated before writing. If the target table rejects the write for a schema mismatch, the write is retried once with Delta schema merge (when that fallback is enabled), logged and counted in the upload metrics; failures are classified in the per-match upload result.
- **Per-map visibility.** The per-match result lists which maps succeeded and which failed and why, and the status upserts follow it, so a partially processed match is visible as partial.
- **Status as source of truth.** `fact_demo_processing_ops` is upserted on `(hltv_match_id, dem_file_s3_key)` with status, error text, output path, parser version and parser commit. The next trigger for the same demo is a no-op if the row says `success`; `force_reprocess` bypasses it. Success and failure updates are separate tasks, and a final summary task decides whether the run fails (`strict`: any failed map; `best_effort`: only if nothing landed).

Split demos (a map recorded in several files) use a stricter sibling DAG, `cs2_demo_processing_split_strict_backfill`, which reconciles rounds across parts and de-duplicates events before landing; split groups are triggered on it separately and the main DAG defers their status updates to it.

## 7. Orchestration and resource control

- **Executor.** Airflow 3 with the LocalExecutor: tasks run inside the scheduler, so there is no broker or worker fleet. Parallelism limits of the host configuration and per-task caps bound the load.
- **Fan-out guardrails.** Per run: maximum demos, maximum matches, warnings for matches with many demos, optional payload size cap; per task type: maximum concurrent mapped instances.
- **Heavy lake work is bounded.** Silver and gold are built by the `lake_runs` supervisor, which takes at most `max_concurrent_runs` (host configuration) runs at once; the demo DAGs bound their own parallelism.
- **Observability.** Each run emits a structured run artifact (guardrail snapshot, per-match upload outcomes, failure reasons) to the task log, failures post to Slack, and `demo_run_health.py` reports on processing health.

## Key design decisions

| Decision | Why |
| --- | --- |
| The parser emits raw facts and nothing else; enrichment lives in Python | The binary stays deterministic and testable from a demo alone; HLTV knowledge changes often, parser releases should not. |
| Parquet written natively by the parser | An earlier JSON-then-convert path rounded nullable 64-bit Steam ids through floating point in some batches. Native typed Parquet removes the class of bug. |
| Delete-then-append on `(match_id, map_partition)` instead of Delta `MERGE` | Re-runs have a trivial correctness argument (the slice is replaced), cost scales with the slice, and no key columns or upsert semantics are needed on very wide event tables. |
| Physical partition by `match_date` only | Per-map partitions would create a very large number of tiny partitions; the slice key is a column, not a directory. |
| Identity resolution as a pure, scored, explained function | Wrong joins are the costly error; decisions need to be reviewable, overridable and reproducible. |
| Bronze is append-only and "not clean" | Defects of earlier batches are repaired at read time in silver rather than by a days-long reparse. |
| Processing status persisted in Postgres | Retries, skips and completeness checks are queries, not in-memory state. |

## Limits and honest caveats

- Historical bronze contains known defects (rounded Steam ids in batches ingested between early February and mid April 2026, restarts and restores inside the row stream, some wrongly numbered rounds, some foreign or duplicate demos). The audit is internal; do not treat any bronze table as already clean.
- `ammo_in_clip` of bronze rows written by parser v1.1.0 and older is one round less than the true count (and `4294967295` for an empty magazine); from v1.2.0 it is the true count ([parser contract](../../parser/docs/bronze_parser_v1_contract.md#magazine-ammunition-ammo_in_clip)). Bronze is not rewritten.
- Parser v1.2.0 and older could put a player's data under another player, or drop the player, in some demos (a CS2 string-table defect of demoinfocs-golang v5.3.0); v1.2.1 builds against a fork with the fix. Bronze is not rewritten.
- A demo that ends before any round finishes is refused at landing with `Demo recording is incomplete: no round finished before it ends`.
- Coach rows are removed by a nickname prefix convention, so coaches with other naming are only caught later, by silver's non-player detection.
- The duplicate check and the status table cannot make two truly simultaneous runs of the same game safe; silver is the second line of defence.
- Some module names (`*_databricks*`) and the JSON conversion tasks are leftovers of earlier migrations and are not part of the current production path.

## Where to look in the code

| Topic | Location |
| --- | --- |
| Parser entry point, sampling, manifest | `parser/cmd/bronze_parser/main.go`, `manifest.go`, `event_snapshots.go` |
| Parser output contract | `parser/docs/bronze_parser_v1_contract.md` |
| Main DAG | `pipeline/dags/cs2_demo_processing_dag_databricks.py` |
| Enrichment, identity wiring, ops upsert | `pipeline/dags/tasks/demo_processing_tasks_s3.py` |
| Merge and Delta write, schema contract | `pipeline/dags/tasks/parquet_conversion_tasks.py` |
| Duplicate-demo check | `pipeline/cs_data_pipeline/utils/duplicate_demo_check.py`, `kill_sequence.py` |
| Identity resolver | `pipeline/cs_data_pipeline/identity_resolution/` |
