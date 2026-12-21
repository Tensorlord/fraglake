# Ingestion pipeline

The Airflow project that gets data into the platform. Its job:

1. **Demo ingestion**: take CS2 demos, run the [bronze parser](../parser/README.md) on them, enrich the raw output with match context and player identity, and land it as idempotent **bronze Delta tables** on S3-compatible object storage.
2. It reads HLTV match metadata (matches, teams, players, events, rankings, transfers) from a Postgres schema, `hltv_metadata_bronze`; that metadata turns anonymous demo rows into "this player of this team in this match of this event". HLTV metadata ingestion and demo acquisition are not part of the public repository; the schema is in `../silver/postgres_schema.sql` and `migrations/`.

Everything downstream (silver, gold, dashboards, models) reads what this project writes. For the narrative explanation of the design, read [`../docs/components/ingestion.md`](../docs/components/ingestion.md); this file is the map of the directory.

## How it fits the platform

```mermaid
flowchart LR
    EXT["HLTV metadata<br/>(loaded outside this repo)"] --> PG[("Postgres<br/>hltv_metadata_bronze")]
    DEM["demo files + trigger payload<br/>(external)"] -->|trigger with payload| MAIN["cs2_demo_processing"]
    PG --> MAIN
    MAIN -->|per map| PARSER["Go bronze parser"]
    PARSER --> ENR["enrich + identity resolution<br/>+ coach removal"]
    ENR --> DUP["duplicate-demo check"]
    DUP --> DELTA[("Bronze Delta tables")]
    MAIN -->|status upsert| PG
    DELTA --> SILVER["silver / gold"]
    PG --> SILVER
```

## Directory structure

```
pipeline/
├── dags/                         # Airflow DAG definitions
│   └── tasks/                    # task implementations imported by the DAGs
│       └── shared/               # postgres helper, Slack alerts, assets, nickname audit
├── cs_data_pipeline/             # importable library used by DAGs, scripts and tests
│   ├── identity_resolution/      # steam id -> HLTV player/team resolver (pure core + Postgres repository)
│   ├── demo_tasks/               # run-health report for the processing DAG
│   ├── utils/                    # Delta/S3 clients, kill-sequence + duplicate-demo check, map metadata
│   └── config/                   # runtime config resolution and write-ownership guards
├── scripts/                      # parser release install, backfill trigger, run-health report, one-off repair tools
├── tools/                        # identity review UI, CSV lookups for identity mapping
├── docker/                       # Airflow image, dbt runner image, parser wrapper image
├── migrations/                   # idempotent SQL migrations for the metadata schema
└── tests/                        # unit/ and integration/ (pytest)
```

## DAGs

| DAG | Trigger | What it does |
| --- | --- | --- |
| `cs2_demo_processing` | external, with a payload of matches and demos | Main path: per-map parse, enrich, identity-resolve, duplicate check, merge per match, Delta write, status upsert |
| `cs2_demo_processing_split_strict_backfill` | manual, or by an external trigger | Same landing for maps whose demo was recorded in several parts (`-p1`, `-p2`, ...); parts are parsed, reconciled and checked strictly before landing |
| `cs2_bronze_v2_delta_maintenance` | the gold_v2 Asset (after a live gold build) | Compaction and vacuum of the highest-churn bronze tables, with dry-run, quiet-period and rollback guards |

The directory also holds the silver and gold DAGs (`cs2_silver_duckdb`, `cs2_gold_v2_pipeline`, `cs2_silver_delta_maintenance`), described in [`../docs/components/data-lakehouse.md`](../docs/components/data-lakehouse.md), and the match-winner DAGs (`match_winner_daily`, `match_winner_fit_monthly`), described in [`../docs/components/machine-learning.md`](../docs/components/machine-learning.md).

Note on names: several modules still carry `databricks` in their names (for example `cs2_demo_processing_dag_databricks.py`). They are historical; the code writes Delta tables with delta-rs and metadata to Postgres, and uses no Databricks service.

## Stack

- Apache Airflow 3.0.2 (`apache/airflow:3.0.2` base image) with the LocalExecutor: tasks run inside the scheduler, with no broker or worker containers.
- Python for tasks and library code: pandas and pyarrow for enrichment, `deltalake` (delta-rs) for Delta writes, DuckDB for the duplicate-demo check, psycopg2 for Postgres.
- Storage: S3-compatible object storage for bronze Delta tables, Postgres for HLTV metadata and processing status.
- Deployment: `platform_release` delivers a commit to a host and builds the image; the compose file of the stack is not part of the public repository (see [deployment](../docs/deployment.md#the-airflow-stack)).

## Inputs not included

HLTV metadata ingestion and demo acquisition are not part of the public repository. `cs2_demo_processing` is triggered with `{matches: [{match_id, demos: [...]}]}` (or a single legacy `s3_key` and `match_id`) for `.dem` files already present under the Airflow demo mount.

## Run and test

The DAGs load in the image built from `docker/Dockerfile.airflow`, with this directory, `dags/`, the repository root and `common/src` on `PYTHONPATH`. The demo-processing DAGs run the Go parser binary named by `PARSER_BINARY_PATH` (default `/opt/airflow/parsers/parser.exe`); `scripts/install_parser_release.py --version <version> --expected-sha256 <digest>` installs a release whose Linux binary has that SHA-256. Installing it is not yet a step of the release tooling. `PARSER_SAMPLING_RATE` has no default: the demo-processing DAGs do not import without it.

Unit and integration tests use pytest (`pytest.ini` sets `testpaths = tests`):

```bash
cd pipeline
python -m pytest tests/unit/test_duplicate_demo_check.py tests/unit/test_identity_resolution.py
python -m pytest tests/unit                  # the unit suite (some files need the Airflow dependencies)
```

Tests that need a real Postgres (`tests/integration/test_identity_recency_postgres.py`) run in the `identity-resolution-tests` GitHub workflow against a scratch server. The DAG wiring tests (`tests/integration/test_main_dag_wiring*.py`, `test_split_strict_dag_wiring.py`) check task dependencies without running Airflow tasks.

## Design notes

- **Idempotent landing.** Before each Delta append, the exact `(match_id, map_partition)` slice about to be written is deleted from the target table, so retries and forced reprocessing replace data instead of duplicating it. Tables are physically partitioned by `match_date` only.
- **Status in Postgres, data in Delta.** `fact_demo_processing_ops` holds one row per `(hltv_match_id, dem_file_s3_key)` with status, error, parser version and commit; a successful row makes a demo a no-op on the next trigger.
- **Identity is evidence-based and auditable.** The resolver (`cs_data_pipeline/identity_resolution`) is a pure function from a match context and observed players to scored, explained decisions; Postgres persistence is a thin layer around it. Manual overrides are first-class and match-scoped.
- **Lake builds are delegated.** The silver and gold DAGs start no container themselves; `tasks/lake_run_tasks.py` calls the `lake_runs` supervisor, which bounds how many lake runs the host takes at once. The silver DAG runs one task per date window, that many at once, in an Airflow pool with as many slots.
- **Bounded fan-out.** The main DAG caps demos and matches per run and the parallelism of parse and upload tasks, and its final outcome mode (`best_effort` or `strict`) decides whether partial failures fail the run.
- **Legacy paths.** The JSON-to-Parquet conversion tasks (`tasks/parquet_conversion_tasks.py: convert_json_to_parquet`) and the `databricks`-named modules are migration leftovers; the production path is parser-native Parquet enriched in `tasks/demo_processing_tasks_s3.py`.

## See also

- [`../docs/components/ingestion.md`](../docs/components/ingestion.md)
- [`../parser/README.md`](../parser/README.md)
- [`migrations/README.md`](migrations/README.md)
