# Local Testing Guide

This guide describes the supported local path for the CS2 silver pipeline: the **DuckDB engine**.
The PySpark/Databricks path and its MinIO + Hive metastore tooling (`--runtime`, `--minio-endpoint`,
`--output-format`, the Spark thrift scripts) were removed; the Spark transformation modules
are archived under `silver/archive/pipeline/`.

Native Windows PowerShell execution is not supported for local runs; use WSL.

This guide is for local development. Silver windows against the real lake (scratch or live) run on the batch
host through `lake_runs`: `silver/RUNBOOK_windowed_silver_gold_rebuild.md`.

> **Path convention:** in this guide an unqualified `pipeline/...` path (and the
> `python -m pipeline.local_runner` command, run from `silver/`) refers to **this package's own
> `silver/pipeline/` directory**. The few references to the monorepo-**root** `pipeline/` directory
> (the former CS_data_pipeline / Airflow tree, a **sibling** of `silver/`, not under it — e.g.
> `pipeline/dags/cs2_silver_duckdb.py`) are called out
> explicitly as "monorepo-root" each time.

---

## DuckDB (primary)

Supported target:
- WSL/Linux shell (native Windows PowerShell is not supported)
- Python `3.11` for a local WSL venv (matching the existing local dev convention in this guide);
  the production container (`silver/docker/Dockerfile`, used by the Airflow DAG) instead pins
  Python `3.12` — both are fine, `duckdb`/`deltalake`/`pyarrow`/`pyspark==3.5.1` support either
- `duckdb>=0.10`, `deltalake>=0.17`, `pyarrow>=14` (see `pipeline/duckdb_runner.py` module docstring)
- The five `OVH_S3_*` variables in the environment (DuckDB engine; see "Lake settings" below). There is no
  local MinIO any more.

### Setup

```bash
cd /path/to/cs-platform/silver

python3.11 -m venv .venv-local
source .venv-local/bin/activate

pip install --upgrade pip
pip install duckdb==1.5.2 deltalake==1.5.1 pyarrow==24.0.0 psycopg2-binary==2.9.12 pyyaml==6.0.3 \
  pyspark==3.5.1 delta-spark==3.2.0
```

`local_runner.py` no longer imports PySpark. The `pyspark`/`delta-spark` pins stay in this setup
because other silver modules (for example `data_quality_framework`) still import PySpark at load time; the
JVM/Spark session is never started. See `silver/docker/Dockerfile`, which pre-installs the same pinned versions.

Recommended WSL environment (identity resolution against the platform database `cs_platform`; optional but needed
for enriched output):

```bash
export IDENTITY_RESOLUTION_POSTGRES_DSN="postgresql://<user>:<password>@127.0.0.1:5433/<db>"
```

### Lake settings (DuckDB engine)

The DuckDB engine reads the lake through `cs_platform_common.lake_access`. Source the host secret file
(`set -a; . /etc/cs-platform/ovh-s3.env; set +a`) or export the five variables, all required, none defaulted:

```bash
export OVH_S3_ENDPOINT_URL=https://s3.<region>.io.cloud.ovh.net
export OVH_S3_ACCESS_KEY_ID=<read-only key id for development>
export OVH_S3_SECRET_ACCESS_KEY=<secret>
export OVH_S3_BUCKET=<bucket>
export OVH_S3_REGION=<region>
```

A missing or blank variable makes `local_runner --engine duckdb` exit with code 2 and name the variable (never its
value). Use read-only credentials for development; writes need the pipeline's key.

### Canonical smoke command

`--engine duckdb` is the default and the only engine; the examples below keep passing it for clarity.

```bash
python -m pipeline.local_runner --engine duckdb \
  --entities kill_events \
  --no-write
```

Expected result:
- DuckDB connection initializes (extensions `httpfs`/`delta` load, OVH S3 secret configured)
- identity resolution line prints either `Registered maps: N player rows...` or `Skipped: <reason>`
- `kill_events` transforms without writing output

### Canonical date-range command

Use this after the smoke command succeeds:

```bash
python -m pipeline.local_runner --engine duckdb \
  --entities kill_events freeze_events \
  --match-date-from 2026-04-10 --match-date-to 2026-04-13 \
  --no-write
```

This validates:
- inclusive date-window filtering (`--match-date-from`/`--match-date-to` are inclusive bounds;
  `--match-date` is mutually exclusive with the from/to pair)
- DuckDB entity run-order guarantees (`match_metadata` first, `dq_rejected_maps` last, when
  multiple entities and writes are requested)

### Writing output

Silver output on the OVH lake, with the resource knobs used for larger windows:

```bash
python -m pipeline.local_runner --engine duckdb \
  --entities kill_events damage_events freeze_events \
  --match-date-from 2026-04-10 --match-date-to 2026-04-13 \
  --duckdb-threads 2 --duckdb-memory-limit 8GB \
  --duckdb-temp-directory /tmp/duckdb-tmp
```

Without `--output` the runner writes silver to `s3://$OVH_S3_BUCKET/silver` (the bucket named by the lake settings, not by the
config's `silver_base_path`). Pass `--output s3://<bucket>/<prefix>` to write elsewhere, for example a scratch prefix.

Notes:
- `--config` defaults to `pipeline/config_local.yaml`.
- PostgreSQL/JDBC enrichment is **not** supported in DuckDB mode; if `config.postgres.enabled` is
  true, the DuckDB runner disables it with a `WARN` and continues. Identity resolution
  (`IDENTITY_RESOLUTION_POSTGRES_DSN`) is a separate mechanism and still runs.
- Writes are **per-`match_date` partition overwrite**: one commit per output table at the end of the run
  (`replaceWhere` over the whole window) — re-running a date window is idempotent; it only replaces the days
  in that window. The one exception is the `map_kill_signatures` table, whose commit also replaces the dates
  outside the window whose bronze `kill_events` files changed (see [the silver README](../README.md)).
- `economy_events` is built first for a window when it is run with `--steam-id-authority-source economy_events`
  and `--steam-id-authority-layer-for economy_events=bronze` next to `--steam-id-authority-layer silver` (the
  other entities then read the `economy_events` rows the same run wrote); see
  `../RUNBOOK_windowed_silver_gold_rebuild.md` for the per-window production recipe and the OOM-shrink fallback.

### Freeze events

The local bronze source is not named `freeze_events`. It is
mapped in config as:

```yaml
entities:
  freeze_events:
    bronze_source_name: "freeze_time_changed_events"
```

If this value is removed or changed incorrectly, `freeze_events` local reads will fail (for either
engine).

### DuckDB acceptance checklist

- DuckDB smoke command succeeds for `kill_events`
- DuckDB date-range command succeeds for `kill_events` and `freeze_events`
- Identity resolution line prints `Registered maps: ...` (or an expected `Skipped: <reason>` if the
  platform database is intentionally not configured for this test)

---

## Troubleshooting

### The lake cannot be reached

DuckDB engine: check the five `OVH_S3_*` variables (a missing one fails at start with exit code 2) and that
`OVH_S3_ENDPOINT_URL` is the https OVH endpoint; there is no local MinIO to start.
