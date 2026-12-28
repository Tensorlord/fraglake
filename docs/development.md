# Development guide

How to set up, run and test each component of the monorepo locally. Every command below is either taken from a
component's own documentation or from the CI workflow that runs it (see [ci-cd.md](ci-cd.md)), so what passes
here is what CI runs.

Important: most of the platform reads and writes a real object-storage data lake. You do not need a lake to
build, lint and test any component: tests inject fake credentials and use small in-memory or local fixtures.
You only need one to run the pipelines against real data.

## Prerequisites

| Tool | Version | Needed for |
|---|---|---|
| Git | any recent | everything |
| Go | 1.24.5 (see `parser/go.mod`) | the demo parser |
| Python | 3.12 recommended; 3.11 is the minimum for `common`, the gold CI job and the map prediction model | every Python component |
| pip + `venv` | recent pip | dependency management; there is no Poetry or uv lockfile. Each component installs from its `pyproject.toml` or `requirements*.txt` |
| Docker with Compose 2.17+ and BuildKit | current | the Airflow image, silver/gold run images, the agent image |
| dbt | `dbt-core>=1.10`, `dbt-duckdb>=1.10` | the gold layer (installed from `gold/requirements-dbt.txt`) |
| Postgres | 16 or 17 | only for tests that need a real server (CI starts one as a service container; you can use a throwaway Docker container) |

Use one virtual environment per working tree, and install the shared package first:

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
python -m pip install --upgrade pip
python -m pip install -e common  # cs-platform-common, imported by almost every component
```

## Configuration and secrets

Configuration is read from environment variables and checked-in YAML. Credentials are never defaulted in code,
compose files or YAML: a missing value fails closed and the error names the variable, never its value.

- **Lake access** uses one five-variable contract (`OVH_S3_ENDPOINT_URL`, `OVH_S3_ACCESS_KEY_ID`,
  `OVH_S3_SECRET_ACCESS_KEY`, `OVH_S3_BUCKET`, `OVH_S3_REGION`). The endpoint must be HTTPS. Python code never
  reads these directly; it calls `cs_platform_common.lake_access`, which validates and redacts them. Components
  that cannot import Python (dbt) map the same five names in one wrapper each. The contract is
  enforced and documented in `common/src/cs_platform_common/lake_access/settings.py`.
- **Ranking database** (Postgres) uses its own contract, in `common/src/cs_platform_common/platform_pg.py`.
- **Templates, not values.** Copy the template for the component you run and fill in your own values. Never commit
  the filled file.

| Component | Template |
|---|---|
| Ingestion and pipeline code | [`pipeline/.env.example`](../pipeline/.env.example) |
| Machine learning | [`ml/.env.example`](../ml/.env.example) |
| Agent deployment | [`agent/deploy/.env.example`](../agent/deploy/.env.example) |
| dbt (gold) | [`gold/profiles.yml.example`](../gold/profiles.yml.example) |

## Components

Paths are relative to the repository root. For what each component does, see the component documents:
[ingestion](components/ingestion.md), [data lakehouse](components/data-lakehouse.md),
[analytics agent](components/analytics-agent.md), [machine learning](components/machine-learning.md),
and the [data model](data-model.md).

### common (shared Python package)

```bash
python -m pip install -e "common[duckdb,boto3,deltalake]" "mypy>=1.11,<2.0" "pytest>=8.3,<9.0" "ruff>=0.6,<1.0"
cd common
python -m pytest -q
python -m ruff check .
python -m mypy
```

### parser (Go)

Extracts raw events from CS2 demo files (`.dem`) into bronze Parquet/JSON.

```bash
cd parser
go build -o bronze_parser ./cmd/bronze_parser
./bronze_parser -demo path/to/match.dem -output bronze_output -verbose

go test ./...                          # unit tests
./scripts/bronze_quality_gates.sh      # what CI runs: build, tests, coverage floors
python -m unittest discover -s scripts -p 'test_*.py'   # tests of the gate scripts
```

The real-demo integration test needs a corpus of demo fixtures that is not in the repository. It is not run in CI;
it is skipped unless you hydrate your own fixtures with
`scripts/hydrate_bronze_fixtures.py` and set `CS2_RUN_INTEGRATION=1`. Build and flag reference:
[`parser/BUILD_INSTRUCTIONS.md`](../parser/BUILD_INSTRUCTIONS.md).

### pipeline (Airflow DAGs, ingestion code)

Apache Airflow 3.0.2 with the LocalExecutor. The image is built from
[`pipeline/docker/Dockerfile.airflow`](../pipeline/docker/Dockerfile.airflow) and holds only the pinned
dependencies of the DAGs ([`airflow-requirements.txt`](../pipeline/docker/airflow-requirements.txt)); DAG and
library code is mounted into it. There is no local all-in-one stack: the compose file of the deployed stack is not
part of the public repository (see [deployment](deployment.md#the-airflow-stack)). DAGs are created paused.

```bash
docker build -t cs-airflow:dev -f pipeline/docker/Dockerfile.airflow pipeline
```

Tests (`pipeline/pytest.ini` uses `tests/` and writes scratch files to `.pytest_tmp`):

```bash
cd pipeline
# Identity-resolution tests need a real Postgres; CI starts postgres:17 and sets the DSN.
POSTGRES_TEST_DSN=postgresql://postgres:<password>@127.0.0.1:5432/postgres \
  python -m pytest -rs tests/integration/test_identity_recency_postgres.py
```

The remaining `pipeline/tests/unit` files exercise loaders, DAG wiring and parsing helpers and need the Airflow
dependencies installed (the image above, or the same requirements file); apart from the DAG structure checks listed
under silver below they are not part of PR CI. [`TESTING.md`](../TESTING.md) has the full command.

### silver (DuckDB transforms)

Silver reads bronze Delta tables from the lake and writes cleaned, enum-decoded tables back. DuckDB is the engine;
the PySpark code in the package is legacy.

```bash
cd silver
# versions match silver/docker/Dockerfile; pyspark must be importable (the package imports it at load time) but is never started
python -m pip install "duckdb==1.5.5" "deltalake==1.5.1" "pyarrow==24.0.0" psycopg2-binary pyyaml pytest \
  "pyspark==3.5.1" "delta-spark==3.2.0"
python -m pip install -e ../common
python -m pipeline.local_runner --engine duckdb --help    # needs OVH_S3_* set for real runs
```

Run from `silver/` (the package imports as `pipeline`, which is unrelated to the top-level `pipeline/`
directory). Run options and window semantics: [`silver/pipeline/README.md`](../silver/pipeline/README.md).

Tests: CI runs a fixed list of clean, fast files (from the repository root):

```bash
python -m pytest -q --rootdir=. --override-ini=addopts= --override-ini=filterwarnings= \
  silver/tests/test_delta_backend.py \
  silver/tests/test_silver_delta_maintenance_guards.py \
  silver/tests/test_delta_table_properties_manifest.py \
  pipeline/tests/unit/test_silver_delta_maintenance_tasks.py \
  pipeline/tests/unit/test_cs2_gold_v2_pipeline_dag.py
```

The full suite is `cd silver && pytest tests/`, but see [ci-cd.md](ci-cd.md#known-gaps): some files need PySpark
and some are known red, so run individual files rather than the directory.

### gold (dbt on DuckDB)

```bash
cd gold
python -m pip install -r requirements.txt -r requirements-dbt.txt "pytest>=8.3,<9.0"
python -m pip install -e ../common
python -m pytest tests -q                       # CI: structure, SQL negative controls, dbt compile checks
python -m pytest ../dashboards/tests/test_gold_powerbi_duckdb_port_lake_access.py -q

mkdir -p ~/.dbt && cp profiles.yml.example ~/.dbt/profiles.yml
dbt debug --target duckdb                        # needs OVH_S3_* in the environment
python scripts/rebuild_gold_v2_dbt_weekly.py --dry-run --start 2026-04-01 --end 2026-04-14   # print the windowed gold_v2 plan offline
```

The semantic catalog has its own lint:

```bash
cd gold/catalog
python -m pip install pyyaml
python lint.py
python -m unittest discover -s tests -p "test_*.py"
```

Build rules (selectors, thread counts, windowed rebuilds) are in [`gold/pipeline/DBT_RUNBOOK.md`](../gold/pipeline/DBT_RUNBOOK.md).

### lake_runs and platform_release (batch runs and delivery)

`lake_runs` starts detached, windowed silver and gold runs on a Linux host; it needs only Python and Docker there.
`platform_release` delivers a commit to that host from the workstation and builds its images.

```bash
python -m pip install -e "common[duckdb]" "pytest>=8.3,<9.0" "pyyaml>=6.0,<7.0"
python -m pytest -q -rs lake_runs/tests platform_release/tests   # the remote-shell tests skip on Windows
python -m lake_runs --help              # start {silver,select,gold,silver-gold,replay}, status, prune
python -m platform_release --help       # deliver
```

Procedure: [`silver/RUNBOOK_windowed_silver_gold_rebuild.md`](../silver/RUNBOOK_windowed_silver_gold_rebuild.md)
and [deployment](deployment.md#delivering-a-commit).

### agent (governed analytics agent)

Five Python distributions that must be installed in a single pip invocation (the agent exact-pins its siblings).

```bash
cd agent
python -m pip install -e ../common -e packages/cs2-metric-contracts -e packages/cs2-semantic-registry \
  -e packages/cs2-metric-compiler -e ".[planner,mcp,query-engines]" \
  "httpx>=0.27,<1.0" "import-linter>=2.0,<3.0" "mypy>=1.11,<2.0" "pytest>=8.3,<9.0" "ruff>=0.6,<1.0" "types-PyYAML>=6.0,<7.0"

python -m pytest tests
lint-imports                                      # layering contract
python -m ruff check src tests scripts packages/cs2-metric-contracts/src packages/cs2-semantic-registry/src packages/cs2-metric-compiler/src --no-cache
python -m mypy --cache-dir artifacts/.mypy_cache packages/cs2-metric-contracts/src   # repeat per root, see CI
cs2-agent eval run --mode mocked --suite all --output artifacts/evals/latest_eval_report.json
python -m scripts.release.generate_release --check   # versions and pins are generated; --write to refresh
```

Run it: `cs2-agent health`, `cs2-agent metrics list`, or `uvicorn cs2_analytics_agent.interfaces.api:app --reload`.
Answering natural-language questions needs an LLM provider key; the mocked evals and metric commands do not.
Details: [`agent/docs/local_setup.md`](../agent/docs/local_setup.md).

### ml (machine learning)

Several independent sub-projects with separate requirements (see [`ml/README.md`](../ml/README.md)); the ones with their own CI are `map_prediction_model`, `player_duel_rating` and `map_round_projection`.

```bash
cd ml
cp .env.example .env
python -m pip install -e ../common
pip install -r map_prediction_model/requirements.txt pytest ruff
python -m pytest -q tests/test_feature_contract.py                  # feature parity gate
python -m pytest -q map_prediction_model/tests map_prediction_model/test_data_quality_gates.py \
  tests/test_lake_duckdb_access.py tests/test_duckdb_sql_porting.py   # map prediction CI test gate
```

The duel rating needs PyTorch (CI uses the CPU wheel from the PyTorch index plus
`player_duel_rating/requirements.txt`); the round projection needs `map_round_projection/requirements.txt` only.
Training and registry clients take the MLflow tracking URI from configuration; the repository defines no MLflow
server, so start your own (for example `mlflow server`) or point them at an existing one.
See [machine-learning.md](components/machine-learning.md).

### dashboards (SQL serving views)

The Evidence app in `dashboards/` is retired (Rill is the planned replacement and is not in the repository
yet); the directory is kept for its SQL serving views. The Python scripts under `dashboards/scripts` have tests
in `dashboards/tests` (one of them runs in the gold CI job), see [`dashboards/README.md`](../dashboards/README.md#testing).

```bash
python -m pip install -e "common[duckdb]"
python -m pytest dashboards/tests -q
```

## Repository conventions

- **Config-first, no silent defaults.** Tunable values live in YAML or environment variables and are validated at
  start-up; credentials, endpoints, buckets and regions have no default anywhere. Tests assert that a
  documented variable is real, and that none is read outside `lake_access`.
- **Tests inject, never read.** Components accept an environment mapping for tests; a unit test needs no secrets
  and no running object store.
- **Layering.** Medallion data flow: bronze is raw facts only (no business logic in the Go handlers), silver
  holds all transformation and enum decoding, gold is dbt models that read silver only through staging models.
  In the agent, imports run strictly downward through five layers, enforced by import-linter.
- **Shared code lives in `common/`.** Lake access, redaction, weapon prices and match format exist once; other
  components import them rather than keep copies, and a test fails if a second copy of the price table appears.
- **One canonical home per fact.** Each convention has one home: the component README or the page in `docs/` it links to. A convention change updates that page in the same commit.
- **Windowed, idempotent batch work.** Silver and gold rebuild by date window; a window owns its dates and can
  be rerun, and runs that share no date may work side by side.
- **Negative controls for data-quality checks.** A data-quality query is only trusted after a test shows it
  catches a seeded defect.

Start with [docs/README.md](README.md): it routes each kind of task to the page to read first.
