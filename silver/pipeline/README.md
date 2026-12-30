# CS2 Demo Parser - Silver Layer Transformation Pipeline

## Overview

This pipeline transforms data from the **Bronze Layer** to the **Silver Layer** in the CS2 Demo
Parser medallion architecture.

The **primary, current execution engine is DuckDB** (`duckdb_runner.py`, dispatched via
`python -m pipeline.local_runner --engine duckdb`). A window run reads the window's bronze Delta from the
OVH lake once into a local copy that the entities share (`delta-rs`/PyArrow — no JVM, no Databricks, no
Auto Loader) and writes silver Delta back to
the OVH lake with per-`match_date` partition overwrite (idempotent, safe to re-run).

A **legacy** PySpark / Databricks Delta Live Tables path also existed (`base_pipeline.py`,
`dlt_orchestrator.py`, `postgres_enrichment.py`, `cdf_batch_runner.py`, `data_quality_unified.py`,
`postgres_reference_provider.py`) and is documented further down for historical reference. It
**was later archived to `silver/archive/pipeline/`** (preserved, not maintained) and removed
from the active `silver.pipeline` package; the code examples below show its historical import paths
and no longer resolve against `silver.pipeline`. It is **not** the recommended path for new work.

> **Path convention:** unqualified `pipeline/...` paths in this README, and the
> `python -m pipeline.local_runner` command, refer to **this** directory — `silver/pipeline/` —
> and assume you run the command from `silver/`. This is a distinct directory from the
> monorepo-**root** `pipeline/` (the former CS_data_pipeline / Airflow tree, a sibling of
> `silver/`); this README does not reference that root directory.

### Key Features

✅ **DuckDB engine (primary)**: No JVM, no Databricks, no Auto Loader — reads/writes Delta directly against the OVH lake
✅ **Unified Data Quality**: Merges `data_quality_framework` classes with notebook-specific filters (legacy Spark path)
✅ **Automatic Clan Name Cleaning**: Relabels minority-clan records with the player's majority clan (no row is deleted)
✅ **Identity resolution**: Both engines resolve player/team identity against the platform database `cs_platform` (`pipeline/identity_resolution.py`); the legacy Spark path additionally has its own JDBC nickname-fuzzy-matching enrichment (`postgres_enrichment.py`, not used by DuckDB)
✅ **Modular & Scalable**: Entity-based architecture, easy to extend
✅ **Idempotent**: Both engines overwrite by `match_date` partition — safe to re-run

---

## Engine: DuckDB (primary)

### Architecture

```
Bronze Layer (Delta Lake, OVH Object Storage)
         ↓
   ┌───────────────────────────────────────┐
   │  DuckDB + delta-rs / PyArrow           │
   │  (bronze read once per window run)     │
   └───────────────────────────────────────┘
         ↓
   ┌───────────────────────────────────────┐
   │    Data Quality + Transformations     │
   │  • Enum mappings (int → string)       │
   │  • Calculated fields                  │
   │  • SteamID authority repair           │
   └───────────────────────────────────────┘
         ↓
   ┌───────────────────────────────────────┐
   │    Identity Resolution                │
   │  • Postgres cs_platform (:5433)       │
   │  • player/team alias normalization    │
   └───────────────────────────────────────┘
         ↓
   Silver Layer (Delta Lake, OVH Object Storage) — `replaceWhere` overwrite of the run's `match_date` window
```

### Implementation

```
pipeline/
├── duckdb_runner.py                # DuckDB engine entry point: run_pipeline_duckdb()
├── duckdb_entity_pipelines.py      # Per-entity DuckDB pipeline implementations
├── duckdb_base_pipeline.py         # DuckDB base entity pipeline class
├── duckdb_partition_normalization.py
├── duckdb_type_helpers.py
├── identity_resolution.py          # Identity resolution shared by both engines
├── local_runner.py                 # CLI entry point (DuckDB engine)
├── config.yaml / config_local.yaml # Shared pipeline configuration (both engines)
└── config_loader.py                # YAML config loader (shared)
```

### Usage

`--engine duckdb` is the default and only engine.

Smoke test (no write):

```bash
python -m pipeline.local_runner --engine duckdb \
  --entities kill_events \
  --no-write
```

Date-range dry-run:

```bash
python -m pipeline.local_runner --engine duckdb \
  --entities kill_events freeze_events \
  --match-date-from 2026-04-10 --match-date-to 2026-04-13 \
  --no-write
```

Lake access comes from the five required `OVH_S3_*` variables (`OVH_S3_ENDPOINT_URL`, `OVH_S3_ACCESS_KEY_ID`,
`OVH_S3_SECRET_ACCESS_KEY`, `OVH_S3_BUCKET`, `OVH_S3_REGION`; no defaults, https only;
`docs/development.md#configuration-and-secrets`). The runner exits with code 2 naming the first missing variable.

Writing output, with resource knobs for larger windows:

```bash
python -m pipeline.local_runner --engine duckdb \
  --entities kill_events damage_events freeze_events \
  --match-date-from 2026-04-10 --match-date-to 2026-04-13 \
  --duckdb-threads 2 --duckdb-memory-limit 8GB \
  --duckdb-temp-directory /tmp/duckdb-tmp
```

Without `--output` the runner writes silver to `s3://$OVH_S3_BUCKET/silver` (the bucket named by the lake settings, not by the
config's `silver_base_path`). Pass `--output s3://<bucket>/<prefix>` to write elsewhere, for example a scratch prefix.

Windows against the real lake (scratch or live) run on the batch host through `lake_runs`. See `LOCAL_TESTING_GUIDE.md` for local development
setup and troubleshooting, and `../RUNBOOK_windowed_silver_gold_rebuild.md` for the production windowed
full-rebuild recipe (silver + gold), including the `economy_events`-first SteamID-authority ordering
(`--steam-id-authority-source economy_events --steam-id-authority-layer silver --steam-id-authority-layer-for economy_events=bronze`).

Notes:
- `--config` defaults to `pipeline/config_local.yaml` — the same config file used by the legacy
  Spark path.
- PostgreSQL/JDBC enrichment (`postgres_enrichment.py`, legacy Spark only) is not supported in
  DuckDB mode; if the config has it enabled, the DuckDB runner disables it with a warning.
  Identity resolution (`identity_resolution.py`) still runs for both engines.
- Writes are **one commit per output table and run**, replacing the run window's `match_date`
  partitions (`replaceWhere`), the tables concurrently, after the last entity (`run_outputs.py`), each written
  as one stream to bound its memory (`limit_delta_writes_to_one_stream` in `delta_snapshots.py`) —
  re-running a date window is idempotent. A window run records its dates in `unfinished_window_dates`
  before anything else and removes them when it has finished (`unfinished_windows.py`).

---

## Legacy: PySpark / Databricks Delta Live Tables

The sections below describe the legacy Spark/Databricks path. It is preserved and tested, but new
work should target the DuckDB engine above unless a specific DLT/Spark feature is strictly
required.

### Directory Structure

```
pipeline/
├── __init__.py                    # Package exports
├── config.yaml                     # Pipeline configuration (shared with DuckDB engine)
├── config_loader.py               # YAML config loader (shared)
└── README.md                       # This file
```

> **Archived:** the legacy Spark/DLT modules — `data_quality_unified.py`,
> `postgres_enrichment.py`, `postgres_reference_provider.py`, `base_pipeline.py`,
> `dlt_orchestrator.py`, `cdf_batch_runner.py`, `test_setup.py` — moved to `silver/archive/pipeline/`
> (preserved, not maintained). They are no longer imported or re-exported by
> `silver.pipeline`.

### Configuration

#### YAML Configuration (`config.yaml`)

The pipeline is configured via `config.yaml`. Key sections:

#### 1. Bronze & Delta Lake Settings
```yaml
bronze:
  catalog: "cs_catalog"
  schema: "bronze_cs_data"
  base_path: "s3://example-legacy-lake-bucket/bronze"
  autoloader:
    schema_location: "s3://example-legacy-lake-bucket/pipeline/schema/cs2_silver_pipeline"
    checkpoint_location: "s3://example-legacy-lake-bucket/pipeline/checkpoints/cs2_silver_pipeline"
    include_existing_files: false

delta:
  silver_schema: "silver_cs_data"
  catalog: "cs_catalog"
  optimize_write: true
  auto_optimize: true
```

#### 2. PostgreSQL Enrichment (legacy Spark JDBC path)
```yaml
postgres:
  enabled: true
  jdbc_url: "jdbc:postgresql://host:5432/cs_platform"
  enrich_with_match_metadata: true
  enrich_with_player_metadata: true

  nickname_matching:
    enabled: true
    fuzzy_threshold: 0.85
    log_failures: true
```

#### 3. Data Quality
```yaml
data_quality:
  enable_framework: true
  enable_notebook_filters: true

  clan_name_cleaning:
    enabled: true
    auto_clean: true  # Automatically remove inconsistent records
    log_cleaning_stats: true
```

#### 4. Entity-Specific Configuration
Each entity (table) has its own configuration:

```yaml
entities:
  kill_events:
    enabled: true
    partition_columns: ["match_id", "map_partition", "map_name"]

    data_quality:
      filters:
        - name: "valid_kills"
          condition: "(weapon_type NOT IN (406, 407, 402, 403, 408, 0))"

    transformations:
      - enum_mappings: ["killer_team", "victim_team", "hit_group"]

    enrichment:
      player_columns: ["killer_name", "victim_name"]

    error_handling: "best_effort"  # or "fail_fast"
```

---

### Usage (legacy)

#### Option 1: Databricks Delta Live Tables

##### Step 1: Deploy Configuration to DBFS

```python
# Upload config.yaml to DBFS
dbutils.fs.cp(
    "file:/path/to/pipeline/config.yaml",
    "dbfs:/pipelines/cs2_silver/config.yaml"
)
```

##### Step 2: Create DLT Pipeline Notebook

Create a new notebook in Databricks (e.g., `CS2_Silver_Pipeline`):

```python
# Databricks Notebook: CS2_Silver_Pipeline
# Language: Python

# Import the orchestrator
# ARCHIVED: dlt_orchestrator.py now lives in silver/archive/pipeline/
# and is no longer part of the active package — historical example only.
from pipeline.dlt_orchestrator import create_pipeline

# Run the pipeline
create_pipeline("/dbfs:/pipelines/cs2_silver/config.yaml")
```

##### Step 3: Create DLT Pipeline in UI

1. Go to **Workflows → Delta Live Tables**
2. Click **Create Pipeline**
3. Configure:
   - **Name**: `CS2 Bronze to Silver`
   - **Pipeline Mode**: `Continuous`
   - **Notebook**: Select the notebook from Step 2
   - **Storage**: `dbfs:/pipelines/cs2_silver/storage`
   - **Target**: `cs_catalog.silver_cs_data`
4. Click **Create**

##### Step 4: Start the Pipeline

Click **Start** in the DLT UI. The pipeline will:
- Process all existing bronze data
- Set up Auto Loader checkpoint tracking
- Continuously monitor for new bronze data
- Incrementally process only new/changed data

---

#### Option 2: Programmatic Usage (Python, legacy Spark)

```python
from pyspark.sql import SparkSession
# ARCHIVED: SilverLayerOrchestrator (dlt_orchestrator.py) and the Spark
# entity pipelines (base_pipeline.py) moved to silver/archive/pipeline/ and are no
# longer exported by silver.pipeline — historical example only.
from pipeline import SilverLayerOrchestrator

# Initialize Spark
spark = SparkSession.builder.getOrCreate()

# Initialize orchestrator
orchestrator = SilverLayerOrchestrator(
    config_path="/path/to/config.yaml"
)

# Run a single entity pipeline
from pipeline import KillEventsPipeline

pipeline = KillEventsPipeline(spark, orchestrator.config)
silver_df = pipeline.run()

# Get statistics
stats = pipeline.get_statistics()
print(f"Bronze records: {stats['bronze_record_count']:,}")
print(f"Silver records: {stats['silver_record_count']:,}")
print(f"Removed by DQ: {stats['data_quality']['total_removed']:,}")
```

---

#### Option 3: Batch ETL with Change Data Feed (CDF, legacy Spark)

Use this when you want scheduled batch runs without Auto Loader, while still
processing only new changes.

```python
# ARCHIVED: run_cdf_batch_pipeline (cdf_batch_runner.py) moved to
# silver/archive/pipeline/ and is no longer exported by silver.pipeline —
# historical example only.
from pipeline import run_cdf_batch_pipeline

run_cdf_batch_pipeline("/dbfs:/pipelines/cs2_silver/config.yaml")
```

**Notes**:
- Enable CDF on bronze Delta tables:
  `ALTER TABLE main.bronze.kill_events SET TBLPROPERTIES (delta.enableChangeDataFeed = true);`
- Offsets are stored in `cdf.offsets_catalog/schema/table` (default: `main.logs.cdf_offsets`).
- `cdf.change_types` controls whether deletes are applied or ignored.

---

## Data Quality Features

### 1. Notebook Filters (legacy Spark)

The legacy pipeline includes data quality filters originally sourced from a Databricks notebook:

| Entity | Filters Applied |
|--------|-----------------|
| **Kill Events** | Invalid weapons, headshot/grenade logic |
| **Damage Events** | Round > 0, valid damage ranges, weapon validation |
| **Flash Events** | Duration > 0, self-flash exclusion |
| **Grenade Events** | Movement validation (throw ≠ explode) |
| **Weapon Fire** | View angles, ammo ranges, weapon class filters |
| **Economy Events** | Valid items, round > 0 |
| **Player States** | Logical consistency, equipment/money ranges |
| **Team States** | Team value ranges (×5 for 5 players) |
| **Bomb Events** | Tick logic, bomb time ranges |
| **Round Events** | Round number > 0 |

### 2. Clan Name Consistency Cleaning

Detects records where a player has inconsistent clan names on a map and relabels them (DuckDB engine):

```python
# Example:
# Player "Hk" has 100 records with clan "TEAM USA" and 5 records with clan "UNDERGROUND ESPORTS"
# Pipeline: keeps all 105 records; the 5 minority records get clan "TEAM USA"
```

The majority is per player and per `scope_columns` (match and map), counted over the clan columns of ALL tables
that carry a player and a clan (for example the attacker and victim clan of `damage_events` and the killer and victim
clan of `kill_events` vote together) and applied to every clan column of every table, so a player who is killer
with clan A in `kill_events` and attacker with clan B in `damage_events` (pooled majority B) carries B in every
row of every table. A tie for the top pooled count has no majority and leaves the rows unchanged in all tables
(stand-in safety); a stand-in tied in one table is relabelled only if the pooled count has a strict top clan. Rows
with a null player or clan are unchanged. The pooled counts are a run-global registry (`clan_majority.py`, temp tables
on the run connection) built once from bronze before any table is relabelled; both the per-chunk and the shared-state
path join its `_clan_majority` keys. A table whose bronze cannot be read is relabelled from its own rows; a run that writes
a date window fails instead, before its first entity (`../README.md`, "Registries before the first write"). Per-map relabel
and drop counts are in `stats["clan_cleaning"]["maps"]`, the registry in `stats["clan_cleaning"]["registry"]`. The step
drops no row (`rows_dropped` is 0); the former `round_num > 0` filter is replaced by the round-instance filter.

### 2b. Team stamping

`team_states` and `team_event_states` rows get the clan of their starting-side slot (team that starts CT or T,
flipped by the side-swap schedule), voted per map, so the first rows after a side swap no longer carry the
opponent's clan; `team_hltv_id` and the canonical name/status come from the alias map on the stamped clan.
Statistics: `stats["team_stamp"]`.

**Configuration** (legacy Spark path):
```yaml
data_quality:
  clan_name_cleaning:
    enabled: true
    auto_clean: true  # Set to false for detection-only (logs but doesn't remove)
```

**Statistics tracked**:
- Players cleaned
- Records removed
- Percentage of data removed

### 3. Framework-Based Quality Rules (legacy Spark)

Leverages the `../data_quality_framework/` package:
- `DataQualityChecker` - Validation rules
- `OutlierFilter` - IQR/Z-score outlier detection
- `MetricsCollector` - Quality metrics
- `QualityReporter` - Quality reports

---

## PostgreSQL Enrichment (legacy Spark / JDBC path)

This section describes `postgres_enrichment.py`, the legacy Spark-only JDBC enrichment path. It is
not used by the DuckDB engine, which instead uses `identity_resolution.py` (see the DuckDB section
above).

### Match Metadata Enrichment

Adds the following columns to all tables:
- `match_key` - Surrogate key from PostgreSQL
- `match_datetime` - Match timestamp
- `event_key`, `event_name` - Tournament event information
- `team1_key`, `team2_key` - Team surrogate keys
- `team1_name`, `team2_name` - Team names

### Player Metadata Enrichment

Adds HLTV player IDs via nickname matching:
- `killer_hltv_id`, `victim_hltv_id` (for kill_events)
- `attacker_hltv_id`, `victim_hltv_id` (for damage_events)
- etc.

**Nickname Matching Strategy**:
1. **Exact Match**: Normalize nicknames (lowercase, remove special chars)
2. **Fuzzy Match**: Levenshtein similarity (threshold: 0.85)
3. **Fallback**: Clan name matching (if enabled)
4. **Logging**: All failed matches logged to `pipeline_logs` table

---

## Transformations

### Enum Mappings

Converts integer codes to human-readable strings (shared by both engines, via `../enum_mappings.py`):

| Bronze Column | Silver Column | Example Mapping |
|---------------|---------------|-----------------|
| `killer_team: 2` | `killer_team: "T"` | Team enum |
| `hit_group: 1` | `hit_group_name: "Head"` | Hit group |
| `weapon_type: 502` | `weapon: "HE Grenade"` | Weapon |
| `bomb_site_code: 65` | `bomb_site: "A"` | Bomb site |

### Calculated Fields

Business logic fields added:
- `is_wallbang` - penetrated_objects > 0
- `is_team_damage` - attacker_team = victim_team
- `is_self_damage` - attacker_steam_id = victim_steam_id
- `round_duration_seconds` - (end_tick - start_tick) / 128
- `flash_duration_seconds` - flash_duration_raw / 128

---

## Monitoring & Logging (legacy Spark)

### Logging Configuration

```yaml
logging:
  level: "INFO"  # DEBUG, INFO, WARNING, ERROR
  format: "json"  # json or text

  delta_table:
    enabled: true
    catalog: "cs_catalog"
    schema: "logs"
    table_name: "silver_pipeline_logs"
```

### Pipeline Statistics

Each pipeline run collects:

```python
{
    "entity_name": "kill_events",
    "bronze_record_count": 50000,
    "silver_record_count": 49500,
    "steps_completed": [
        "read_bronze",
        "data_quality",
        "enum_mappings",
        "calculated_fields",
        "postgres_enrichment",
        "add_metadata"
    ],
    "data_quality": {
        "total_removed": 500,
        "total_removed_pct": 1.0,
        "clan_name_cleaning": {
            "players_cleaned": 3,
            "records_removed": 50
        }
    },
    "enrichment": {
        "match_metadata_enriched": true,
        "player_metadata_enriched": true,
        "matches_enriched": 10,
        "matched_players": 45000,
        "unmatched_players": 500
    }
}
```

The DuckDB engine prints an equivalent per-entity summary (bronze/silver row counts, chunks
processed, duration) directly to stdout — see `duckdb_runner.py :: run_pipeline_duckdb`.

---

## Error Handling

Two modes (legacy Spark config; DuckDB entity pipelines fail per-entity and continue with the rest):

### `fail_fast` (Default for critical tables)
Stops pipeline on first error
```yaml
entities:
  kill_events:
    error_handling: "fail_fast"
```

### `best_effort` (Default for non-critical tables)
Logs errors but continues processing
```yaml
entities:
  economy_events:
    error_handling: "best_effort"
```

---

## Idempotency & Checkpointing (legacy Spark Auto Loader)

The legacy Databricks path is **idempotent** thanks to Auto Loader:

1. **Checkpoint Location**: Tracks processed files
   ```yaml
   bronze:
     autoloader:
       checkpoint_location: "s3://example-legacy-lake-bucket/pipeline/checkpoints/cs2_silver_pipeline"
   ```

2. **Safe Reprocessing**:
   - Re-running processes only new/changed files
   - Existing silver data not affected
   - No duplicate records

3. **Manual Reset** (avoid in prod):
   - Prefer key-based merge/apply_changes to tolerate replays.
   - If you must reset checkpoints, treat it as a backfill run (see below).

The DuckDB engine achieves the same idempotency guarantee differently — it has no checkpoints or
streaming state; every run overwrites its own `match_date` partitions (`replaceWhere`), so
re-running the same date window is always safe (see the DuckDB Usage section above).

## Backfill Procedure (legacy Spark Auto Loader)

Use a separate checkpoint and schema location for backfills so the primary stream state is not corrupted.

Example config override for a one-time backfill:
```yaml
bronze:
  autoloader:
    backfill:
      enabled: true
      run_id: "2024-02-15"
      include_existing_files: true
      use_available_now: true
```

Run the pipeline once, then disable backfill and revert `include_existing_files` to false for normal processing.

For the DuckDB engine, a backfill is just a `--match-date` / `--match-date-from`/`--match-date-to`
re-run over the affected window — see `../RUNBOOK_windowed_silver_gold_rebuild.md`.

---

## Performance Optimization

### Delta Lake Optimization (legacy Spark)

```yaml
delta:
  optimize_write: true    # Automatically optimize file sizes
  auto_optimize: true     # Auto-compaction
```

### Spark Configuration (legacy)

```yaml
advanced:
  spark_conf:
    "spark.sql.adaptive.enabled": "true"
    "spark.sql.adaptive.coalescePartitions.enabled": "true"
    "spark.sql.shuffle.partitions": "200"

  max_parallel_entities: 5  # Process up to 5 entities in parallel
```

### Caching Strategy (legacy Spark)

```yaml
advanced:
  cache_intermediate_results: false  # Set to true for large datasets
```

### DuckDB resource knobs

For the DuckDB engine, use `--duckdb-threads`, `--duckdb-memory-limit`, and
`--duckdb-temp-directory` on `local_runner.py`/`duckdb_runner.py` invocations (see the Usage
section above and `../RUNBOOK_windowed_silver_gold_rebuild.md` for the recommended per-window
values and OOM-shrink fallback).

---

## Troubleshooting

### Issue: PostgreSQL Connection Fails (legacy Spark JDBC path)

**Error**: `java.sql.SQLException: Refused connection`

**Solution**:
1. Verify `jdbc_url` in `config.yaml`
2. Check database is accessible from Databricks
3. Set credentials via environment variables or secrets:
   ```python
   os.environ["POSTGRES_USER"] = "your_user"
   os.environ["POSTGRES_PASSWORD"] = "your_password"
   ```

For the DuckDB engine's identity resolution instead, check `IDENTITY_RESOLUTION_POSTGRES_DSN`
and confirm the runner prints `Registered maps: N player rows...` rather than `Skipped` (see
`../RUNBOOK_windowed_silver_gold_rebuild.md` §7 Troubleshooting).

### Issue: Clan Name Cleaning Relabels Too Much Data

**Solution**:
1. Switch to detection-only mode:
   ```yaml
   clan_name_cleaning:
     enabled: true
     auto_clean: false  # Detect but don't relabel
   ```
2. Review logs for problematic players
3. Add manual overrides if needed

### Issue: Nickname Matching Fails Too Often (legacy Spark JDBC path)

**Solution**:
1. Lower fuzzy threshold:
   ```yaml
   nickname_matching:
     fuzzy_threshold: 0.80  # More permissive
   ```
2. Enable clan name fallback:
   ```yaml
   nickname_matching:
     fallback_to_clan_name: true
   ```
3. Review unmatched players and update PostgreSQL metadata

---

## Extension Guide

### Adding a New Entity

1. **Add configuration** to `config.yaml`:
   ```yaml
   entities:
     your_new_entity:
       enabled: true
       partition_columns: ["match_id", "map_partition"]
       # ... (add data quality, transformations, etc.)
   ```

2. For the DuckDB engine (primary): add a pipeline class in `duckdb_entity_pipelines.py` and
   register it in `DUCKDB_PIPELINE_REGISTRY`.

3. For the legacy Spark engine: **create pipeline class** in `base_pipeline.py`:
   ```python
   class YourNewEntityPipeline(BaseEntityPipeline):
       def __init__(self, spark: SparkSession, config: PipelineConfig):
           super().__init__(spark, config, "your_new_entity")
   ```

   **Register in orchestrator** (`dlt_orchestrator.py`):
   ```python
   PIPELINE_REGISTRY = {
       # ...
       "your_new_entity": YourNewEntityPipeline
   }
   ```

### Adding Custom Data Quality Rules (legacy Spark)

```python
# In data_quality_unified.py
def custom_filter(self, df: DataFrame) -> DataFrame:
    return df.filter(col("your_column") > 100)

# Then call it from apply_all_notebook_filters()
```

---

## References

- **Bronze Schema**: `../bronze_layer_parquet_fixed.sql`
- **PostgreSQL Schema**: `../postgres_schema.sql`
- **Data Quality Framework**: `../data_quality_framework/`
- **DuckDB Engine**: `duckdb_runner.py`, `duckdb_entity_pipelines.py`
- **Windowed Rebuild Runbook**: `../RUNBOOK_windowed_silver_gold_rebuild.md`

---

## Support

For issues or questions:
1. Check `tests/` for expected behavior (`../tests/`)
2. For the legacy Spark/DLT path: check logs in `cs_catalog.logs.silver_pipeline_logs` and review the DLT pipeline UI in Databricks
3. Enable DEBUG logging in `config.yaml` for detailed traces

---

**Maintainer**: Data Engineering Team

---

## Namespace Convention: `silver/pipeline/` vs root `pipeline/`

*Added to disambiguate the colliding `pipeline/` namespace (doc/process only, no
code change, no rename). This section is the authoritative record of the convention and the
rename decision for this epic; it complements the "Path convention" callout near the top of this
file rather than replacing it.*

### The collision

Two directories in this monorepo are both named `pipeline/`:

| Directory | What it is |
|---|---|
| `silver/pipeline/` (**this directory**) | The DuckDB (+ archived legacy Spark) silver-layer entity transformation pipeline described throughout this README. |
| `pipeline/` (repo root, i.e. `cs-platform/pipeline/`) | An unrelated project: the Airflow demo parse/bronze-ingest orchestration tree (formerly `CS_data_pipeline`). Different owner, different layer (bronze ingest, not silver transform), different tech stack (Airflow DAGs, not DuckDB/Delta). |

Because both directories are literally named `pipeline`, a bare `pipeline/...` path or a bare
`import pipeline...` is ambiguous — it can resolve to either tree depending on cwd/PYTHONPATH.
This causes confusion in greps, docs, commit messages, and imports unless a convention is
followed consistently.

### Convention (recorded)

- **Always qualify paths** as `silver/pipeline/...` — never write a bare `pipeline/...` path in
  docs, comments, commit messages, or grep/search commands when referring to this directory.
- **In Python, prefer the fully-qualified package import** `silver.pipeline.<module>` (e.g.
  `from silver.pipeline.duckdb_runner import run_pipeline_duckdb`) over a bare `import pipeline...`
  or `from pipeline import ...`, to avoid resolving against the wrong tree.
- This is consistent with the existing "Path convention" callout above: CLI
  invocations like `python -m pipeline.local_runner` are run with `silver/` as the working
  directory, so `pipeline` resolves to `silver/pipeline/` in that specific context — but anywhere
  the working directory isn't guaranteed (docs, cross-directory references, scripts invoked from
  the repo root, search tooling), use the fully-qualified `silver/pipeline/...` path or
  `silver.pipeline.<module>` import instead.

### Decision on renaming: DEFER

A rename of `silver/pipeline/` to something collision-free (e.g. `silver/duckdb_pipeline/`) was
considered as a more permanent fix. **Decision: DEFER.**

- This epic does **not** rename anything as part of this task — no directory rename,
  no code change. The only change here is this documentation.
- Rationale: renaming `silver/pipeline/` would touch every importer of `silver.pipeline.*` across
  the codebase (the silver pipeline runner, gold rebuild scripts, tests, docs, the windowed
  rebuild runbook, etc.) for a naming-hygiene benefit with no behavior change — high blast radius,
  low immediate payoff. It is better executed as its own isolated, reviewed pass than folded into
  unrelated pipeline work.
- The repo owner may elect to proceed with the rename later via a **new, separate task** dedicated
  solely to that rename (mechanical rename + grep-and-fix all `silver.pipeline` /
  `silver/pipeline` references + verify). Until such a task is created and completed, this
  directory remains named `silver/pipeline/`, and the qualification convention above is the
  mitigation in effect.
