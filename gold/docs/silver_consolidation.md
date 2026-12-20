# Silver vs silver_optimized consolidation

## Decision

**`silver_optimized` is redundant and dead. No `gold_layer` consumer reads it, no
producer writes it today, and the physical path does not exist in the live lake.**
No gold_layer code change was required to fix a split, because none exists in this
repo. One clarifying line was added to `models/sources/silver.yml` recording this
investigation so a future reader doesn't have to redo it. The substantive
retirement (deleting dead code + a stale README example) belongs in the
`databricks_cs_transformations` repo — see Cross-repo follow-ups below.

## Evidence

### 1. gold_layer (this repo) — consumer side, verified clean

- `grep -ri silver_optimized` across the entire `gold_layer` worktree: **zero hits**.
- `models/sources/silver.yml` defines every silver source with
  `external_location: "delta_scan('s3://example-legacy-lake-bucket/silver/<table>')"` — one
  physical prefix, `s3://example-legacy-lake-bucket/silver/`, for all 18 tables (match_metadata,
  round_events, freeze_events, kill_events, damage_events, flash_events,
  economy_events, team_states, player_states, event_index,
  player_event_states, team_event_states, event_state_availability,
  grenade_events, weapon_fire_events, bomb_pickup_drop_events,
  bomb_plant_events, bomb_defuses, dq_rejected_maps).
- Every `models/staging/silver/stg_silver_*.sql` model reads exclusively via
  `{{ source('silver', '<table>') }}` (e.g.
  `models/staging/silver/stg_silver_kill_events.sql:5`) — never a raw path,
  never `silver_optimized`. The gold contributor rule is: "Never
  reference `{{ source('silver', ...) }}` directly from a mart model. Always go
  through the `stg_silver_*` staging model."
- `gold_pipeline/duckdb_paths.py` and `macros/gold_delta_path.sql` (the
  path-registry helpers for **gold** output) have no silver-side path logic at
  all — they only build `s3://example-legacy-lake-bucket/warehouse/gold/<table>` paths. They
  don't touch silver, confirming gold_layer has no independent opinion about
  which silver layout to read; it fully delegates to `silver.yml`.

### 2. Physical lake — verified via cheap non-recursive MinIO listing (no full scan)

Trino is currently down (per project state — DuckDB is now the query/build
engine; matches user's `duckdb_over_trino_rating` note), so the schema-catalog
route wasn't available. Instead checked the object store directly with `mc ls`
(non-recursive, listing only — no data scan):

```
$ mc ls localminio/example-legacy-lake-bucket/
  bronze/
  map_prediction/
  poc/
  scratch/
  silver/
  warehouse/
  ... (no silver_optimized/)

$ mc ls localminio/example-legacy-lake-bucket/silver/
  bomb_defuses/  bomb_pickup_drop_events/  bomb_plant_events/  damage_events/
  dq_rejected_maps/  economy_events/  event_index/  event_state_availability/
  flash_events/  freeze_events/  grenade_events/  kill_events/  match_metadata/
  player_event_states/  player_states/  round_events/  team_event_states/
  team_states/  weapon_fire_events/
  (18 entities — exact 1:1 match with models/sources/silver.yml)

$ mc ls localminio/example-legacy-lake-bucket/warehouse/
  _research_tmp/  gold/  gold_poc/  gold_stage/
```

**There is no `silver_optimized/` prefix in the live `example-legacy-lake-bucket` bucket.**
Only `silver/` exists, and it contains exactly the 18 entities gold_layer's
`silver.yml` expects. This is the strongest possible evidence: whatever wrote
to `silver_optimized` historically, it is not present in the bucket gold_layer
(or anything else) reads from today.

### 3. Producer side — `silver_optimized` traced to legacy Spark code, superseded by a DuckDB pipeline

Investigated (read-only) `C:/path/to/databricks_cs_transformations` (the
silver producer repo) and `C:/path/to/cs-platform/pipeline` (owns the Trino
schema/catalog config referenced in the orchestrator recon).

**`databricks_cs_transformations` (silver producer) — where `silver_optimized` really lives:**

- `pipeline/silver_optimizer.py` — real Spark/Delta code:
  `rewrite_entity_to_optimized()` / `compact_optimized_days_from_source_table()`
  rewrite a silver entity into a **separate physical root**,
  `s3://example-legacy-lake-bucket/silver_optimized/<entity>/`, partitioned by `match_date`
  only, with `files_per_day` compaction and in-partition sort — i.e. exactly a
  Spark-`OPTIMIZE`-era workaround (row-group compaction + basic clustering)
  implemented as a copy-to-a-new-path job rather than native Delta `OPTIMIZE`.
- `tools/delta_optimize/README.md` documents CLI tools (`rewrite_entity.py`,
  `compact_day.py`) with defaults `source root: s3a://example-legacy-lake-bucket/silver`,
  `target root: s3a://example-legacy-lake-bucket/silver_optimized`.
- `pipeline/cdf_batch_runner.py:550-638`
  (`_write_silver_and_compact_optimized`) is the wiring point: after writing
  silver, it runs an **in-place `OPTIMIZE ... ZORDER BY (...)`** on the silver
  Delta table directly (line 588), and then, if
  `config.cdf.enable_silver_optimized_compaction` is true, calls
  `compact_optimized_days_from_source_table(...)` to also populate
  `silver_optimized`.
- `pipeline/config.yaml` (labelled "Platform: Databricks with Delta Lake and
  Auto Loader") has `enable_silver_optimized_compaction: true` (line 62) and
  `silver_optimized_root: "s3://example-legacy-lake-bucket/silver_optimized"` (line 63) —
  i.e. in the Spark/Databricks config, `silver_optimized` was a real,
  intentional second physical copy, not a typo.
- By contrast, all three **local/dev** configs
  (`pipeline/config_local.yaml:51`, `config_local_no_match_metadata.yaml:51`,
  `config_local_event_state_no_identity.yaml:51`) set
  `enable_silver_optimized_compaction: false` — the optimized-copy step was
  already being skipped in every non-production config well before this task.

**But this whole Spark/CDF code path is legacy, not the live production pipeline:**

- `RUNBOOK_windowed_silver_gold_rebuild.md:1-9` (the current, actively-used
  rebuild runbook) states explicitly: *"Repo (silver):
  `Demoinfocs/databricks_cs_transformations` — **DuckDB engine only**"* and
  *"Engine fact: This reads bronze Delta from MinIO and rewrites silver Delta
  to MinIO."* No mention of `silver_optimized` or `OPTIMIZE` anywhere in the
  runbook.
- The actual production silver writer is
  `pipeline/duckdb_entity_pipelines.py` (confirmed via
  `RUNBOOK_windowed_silver_gold_rebuild.md:25`, `_write_day_chunk_to_delta`).
  Grep for `silver_optimized|OPTIMIZE` in that file: **zero matches**. It only
  ever writes to the single `silver` path, per-day partition-scoped
  overwrite/append — no optimized-copy step at all.
- `git log -1` on the DuckDB pipeline
  (`pipeline/duckdb_entity_pipelines.py`) and on the Spark
  optimizer/config (`pipeline/silver_optimizer.py`, `pipeline/config.yaml`)
  land on the **same date, 2026-06-20** — both were touched around the same
  time, but only the DuckDB path is what the current runbook documents as the
  path forward; the Spark CDF/optimize path has no scheduled caller.
- Searched `CS_data_pipeline/dags/**` (the Airflow DAG repo) for any caller of
  `cdf_batch_runner` / `run_cdf_batch_pipeline` / `silver_optimizer` /
  `databricks_cs_transformations`: **zero matches** in any `.py` DAG file. The
  only related artifact is a stale compiled `dags/__pycache__/cs2_silver_duckdb.cpython-312.pyc`
  — i.e. Airflow has picked up the **DuckDB** silver DAG (`cs2_silver_duckdb`,
  confirmed live-scheduled via Airflow logs by a parallel investigation agent:
  `logs/dag_processor/2026-06-29..07-01/cs-dags/cs2_silver_duckdb.py.log`), not
  the Spark one. `cdf_batch_runner.py` is now only reachable via
  `pipeline/local_runner.py` (a local/manual test harness *within the legacy
  `databricks_cs_transformations` repo* — unrelated to, and not to be confused
  with, gold_layer's own `gold/pipeline/local_runner.py`, which was itself
  deleted) — there is no
  Airflow DAG, cron, or CI step in either repo that runs the Spark CDF+optimize
  pipeline today.
- The `main.silver_optimized` schema mentioned in
  `C:/path/to/cs-platform/pipeline/trino/README.md:27,33` is a DataGrip
  connection **example** ("Schema: `silver_optimized` (or `silver`, `bronze`,
  etc.)") introduced in the very first commit of that file
  (`443cd5b`, 2026-03-15) and never touched again — `git log -S"silver_optimized" --all`
  on that repo shows only that one commit, no decommission commit, no
  "deprecated" comment nearby. `CS_data_pipeline/trino/catalog/main.properties`
  defines a single Delta Lake connector against one Hive Metastore + one S3
  endpoint; there's no separate schema-creation script for `silver_optimized`
  anywhere in that repo (confirmed by a parallel research agent covering
  `CS_data_pipeline` in full). Given the MinIO listing above shows no
  `silver_optimized/` prefix exists, this README line describes a schema that,
  even if a Spark job once created it via `CREATE SCHEMA IF NOT EXISTS`
  (`silver_optimizer.py:143`), is not present in the bucket today — most
  likely because that Spark CDF path was never run against this environment's
  MinIO, or its output was cleaned up when the lake was reset for the DuckDB
  migration.
- `gold_pipeline/delta_maintenance.py` (this repo) replaced Spark
  `OPTIMIZE` for **gold** tables only. The equivalent replacement for
  **bronze** tables is `CS_data_pipeline/dags/tasks/bronze_v2_maintenance_tasks.py`
  + DAG `cs2_bronze_v2_delta_maintenance` (delta-rs `compact()`/`vacuum()`,
  confirmed by a parallel research agent). **No delta-rs maintenance job
  targets `silver` or `silver_optimized`** — none is needed, because the live
  DuckDB silver writer already writes one compact file per day per partition
  (no small-file accumulation to begin with, per the runbook's per-day
  `replaceWhere` write pattern).

### 4. Consumers other than gold_layer — verified clean, no split

- **Evidence dashboards** (`C:/path/to/dashboards`): `evidence.config.yaml`
  configures the Trino datasource; none of the 32 files under
  `sources/trino_main/*.sql` reference `silver` or `gold` schemas directly —
  every query reads `main.evidence_views.*` (e.g.
  `sources/trino_main/player_match_summary.sql:52`,
  `from main.evidence_views.v_player_match_summary`). Zero occurrences of
  `silver_optimized` anywhere in the repo.
- **CS_data_pipeline's own copy of the Evidence view layer**
  (`C:/path/to/cs-platform/pipeline/evidence/sources/trino_main/*.sql`): same
  pattern, `main.evidence_views.*`, chained views ultimately reading
  `main.gold.*`. The Evidence connection default schema was hardened to
  `evidence_views` in the most recent commit in that repo
  (2026-07-01, `feat: right-size Trino for serving-only +
  fix Evidence schema`) — "all queries fully qualified to
  `main.evidence_views.*`". Zero occurrences of `silver_optimized`.
- **CS_ML** (`C:/path/to/cs-platform/ml`): zero occurrences of `silver_optimized`.

No consumer anywhere reads `silver_optimized`. There is no silent split — every
consumer (gold_layer sources/staging, Evidence dashboards, CS_ML) reads the
single `silver` path (directly or via `gold`/`evidence_views` marts built on
top of it).

## Acceptance criteria status

1. **Determine whether `silver_optimized` is still produced/needed post-Spark,
   or made redundant by the gold maintenance job — MET.** It is redundant and
   dead: it was a Spark-only, config-gated second-copy job
   (`databricks_cs_transformations/pipeline/cdf_batch_runner.py` +
   `silver_optimizer.py`) that is not invoked by any current DAG/cron, is
   disabled in every local/dev config, and has no corresponding data in the
   live MinIO bucket (`mc ls` shows only `silver/`, no `silver_optimized/`).
   The live production silver writer (`duckdb_entity_pipelines.py`, per
   `RUNBOOK_windowed_silver_gold_rebuild.md`) never references it. It is not
   "superseded by the gold delta-rs maintenance job" in a 1:1 sense (that job
   only maintains **gold**, and bronze has its own separate delta-rs job) —
   rather, silver's per-day DuckDB write pattern makes a post-hoc compaction
   copy unnecessary in the first place.
2. **Consumers confirmed reading consistent paths, no silent split — MET.**
   gold_layer, Evidence dashboards (both the `dashboards` repo and
   CS_data_pipeline's internal copy), and CS_ML all read only the single
   `silver` physical path (directly, or transitively via `gold`/
   `evidence_views`). No consumer, anywhere searched, references
   `silver_optimized`.

**Required check ("no consumer reads a stale/diverging physical path") — MET**,
verified by full-text search across gold_layer, dashboards, and CS_ML plus a
live non-recursive MinIO listing showing the path doesn't even exist.

## Files changed in gold_layer

- `models/sources/silver.yml` — added a short header comment recording that
  `silver_optimized` was investigated and found not to exist in this
  environment / not read by any gold_layer source, so a future reader doesn't
  need to re-derive this. No path, source, or test logic changed — this repo
  had no split to fix.
- `docs/silver_consolidation.md` (this file) — the investigation record.

No dbt model, macro, or test logic changed. There was nothing unsafe to retire
in this repo because gold_layer never referenced `silver_optimized` to begin
with.

## Recommended cross-repo follow-ups (file as separate tasks)

1. **`databricks_cs_transformations` — delete the dead Spark
   `silver_optimized` code path.**
   Remove or clearly mark deprecated: `pipeline/silver_optimizer.py`,
   `tools/delta_optimize/` (README + `rewrite_entity.py` + `compact_day.py`),
   the `_write_silver_and_compact_optimized` in-place `OPTIMIZE`/ZORDER branch
   and the `compact_optimized_days_from_source_table` call in
   `pipeline/cdf_batch_runner.py:578-638`, and the
   `enable_silver_optimized_compaction` / `silver_optimized_*` keys in
   `pipeline/config.yaml`. Rationale: confirmed unreachable from any scheduled
   DAG/cron (only `pipeline/local_runner.py` — that same legacy
   `databricks_cs_transformations`-repo harness noted above, not gold_layer's
   deleted one — and its own tests import
   `cdf_batch_runner`), confirmed disabled in every non-prod config already,
   and confirmed absent from the live bucket. Low risk to remove; high value
   to stop it looking like a live option to a future reader. If there's any
   uncertainty about fully deleting Spark/Databricks support (e.g. a DR/legacy
   fallback requirement), at minimum gate `cdf_batch_runner.py`/`local_runner.py`
   (same legacy repo) behind a "legacy, DuckDB is authoritative" doc banner
   matching the runbook.

2. **`CS_data_pipeline` — fix the stale `trino/README.md` example.**
   Line 27/33 (`Schema: silver_optimized (or silver, bronze, etc.)` /
   `FROM main.silver_optimized.flash_events`) references a schema that doesn't
   exist in the bucket. Replace the example with `silver` (or `gold` /
   `evidence_views`, whichever is more representative of what a DataGrip user
   would actually query today) to avoid sending a future reader down a dead
   path. Trivial, no runtime risk — doc-only.

3. **No action needed for Evidence dashboards or CS_ML** — both already read
   exclusively through `evidence_views`/`gold` marts and never touched
   `silver_optimized`; confirmed by direct search, no divergence to fix.

Neither follow-up is blocking for gold_layer: gold_layer's own consumer paths
are already single-path-consistent, so the acceptance criteria are met
purely by this investigation plus the one clarifying comment in `silver.yml`.
