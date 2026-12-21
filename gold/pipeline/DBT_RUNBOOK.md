# dbt-duckdb Local Runbook

This repository now includes a dbt project skeleton for the gold layer. The dbt
project is side-by-side with the existing Python local runner; the runner remains
the operational fallback while dbt model parity is built out.

## Install dbt Dependencies

Use a virtual environment, then install the dbt dependency set from the repo
root:

```bash
python -m pip install -r requirements-dbt.txt
```

## Configure the DuckDB Profile

Copy the example profile into your dbt profiles directory:

```bash
mkdir -p ~/.dbt
cp profiles.yml.example ~/.dbt/profiles.yml
```

The profile has one target, `duckdb` (the default). The lake connection comes
from the `OVH_S3_*` contract (`ENDPOINT_URL`, `ACCESS_KEY_ID`,
`SECRET_ACCESS_KEY`, `REGION`, `BUCKET`); see
`docs/development.md#configuration-and-secrets`. `DBT_THREADS` defaults to `1`.
The gold_v2 driver accepts more (each model writes its own table); a lake run
sets it from the host configuration. The legacy layer builds with one thread.

## Lake Builds

gold_v2 builds against the lake (scratch or live) run on the batch host through `lake_runs`: `silver/RUNBOOK_windowed_silver_gold_rebuild.md`.

## Local Acceptance

The local Docker Compose stack and its `cs-gold-dbt` runner were retired;
containerised builds run through `lake_runs` on the home server. Run
dbt from the host venv (`requirements-dbt.txt`, target `duckdb`, lake reached
through the `OVH_S3_*` contract) from `cs-platform/gold`:

```powershell
dbt debug --target duckdb
dbt parse --target duckdb
dbt ls --select tag:gold --target duckdb
```

Keep `DBT_THREADS=1` for builds of the legacy layer.

Use `tag:gold` for enabled gold marts. The bare selector `gold` is not a
supported acceptance selector in this project; in dbt 1.11 it matches no enabled
nodes because there is no model, package, or path named exactly `gold`.

## Validate the dbt Project

From the repo root:

```bash
dbt debug
dbt parse
dbt ls --select tag:gold
dbt compile --select tag:gold
```

Staging models are configured to build into `main.gold_stage`, and mart models
are configured to build into `main.gold`. Both layers use table materialization
for full-refresh validation; incremental dbt materialization is out of scope
until connector behavior is proven.

The schema-name macro preserves custom schemas exactly, so dbt resolves custom
model schemas to `gold_stage` and `gold` instead of concatenating them with the
target schema.
