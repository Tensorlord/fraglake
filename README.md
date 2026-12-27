# fraglake

An end-to-end data platform for professional Counter-Strike 2 (CS2) esports: from raw demo files to a governed lakehouse, dashboards, ML models and an LLM analytics agent.

## What this is

CS2 demo files and HLTV match metadata go in; analysis-ready data and the things built on it come out. HLTV metadata ingestion and demo acquisition are not part of the public repository: the pipeline starts from demo files and a populated metadata schema. A Go parser turns each demo into raw event-level Parquet (bronze). Airflow enriches it with match context and a resolved player identity and lands it as Delta tables on S3-compatible storage. A DuckDB engine cleans and repairs it (silver), and dbt builds governed, atom-level facts with a semantic catalog (gold). On top of gold sit ML models (map-pick prediction, a Kalman-style player rating, experimental duel rating and round projection), a governed natural-language analytics agent that never writes SQL, and SQL serving views for dashboards (the Evidence app is retired; Rill is the planned replacement).

It is a one-maintainer monorepo (history of seven merged repositories), and it is documented as it is: what works, what is experimental, and what is unfinished.

> **Data acquisition is not included.** HLTV metadata scraping and demo download are not part of this repository. The platform's input is (1) CS2 `.dem` files already present on the Airflow demo mount and (2) a Postgres schema, `hltv_metadata_bronze`, already populated with HLTV match metadata (matches, maps, teams, players, events, rankings, transfers). The demo-processing DAG is triggered externally with the matches and demos to parse. Everything from the parser onwards (bronze, silver, gold, dashboards, ML, agent) is here. See [ingestion](docs/components/ingestion.md) for what the pipeline expects from its inputs.

## Architecture

```mermaid
flowchart LR
    DEM["CS2 demo files"] --> PARSER["Go parser<br/>raw facts, Parquet"]
    HLTV["HLTV match metadata<br/>(loaded outside this repo)"] --> PG
    PARSER --> AF["Airflow<br/>enrich, identity resolution"]
    AF --> BRONZE[("Bronze<br/>Delta")]
    AF --> PG[("Postgres<br/>HLTV metadata<br/>+ identity")]
    BRONZE --> SILVER[("Silver<br/>DuckDB engine")]
    PG <--> SILVER
    SILVER --> GOLD[("Gold<br/>dbt + DuckDB")]
    PG --> GOLD
    GOLD --> BI["SQL serving views<br/>(dashboards)"]
    GOLD --> ML["ML models<br/>(MLflow)"]
    GOLD --> AGENT["Analytics agent<br/>CLI / API / MCP"]
    PG --> ML
```

The layer rule: **bronze records what happened, silver decides what it means, gold decides what to count.** Details, storage formats and design decisions are in [docs/architecture.md](docs/architecture.md).

## Highlights

- **Raw-facts parser with a contract.** The Go parser emits 14 required tables plus a manifest with row counts, SHA-256 checksums and its own version and commit; coverage floors and a "parser changes need test changes" gate run in CI. See [`parser/README.md`](parser/README.md#the-manifest).
- **Idempotent, windowed rebuilds.** Every silver and gold table is partitioned by `match_date` and written per date, so any window can be re-run and a full rebuild needs no re-parse. See [data lakehouse](docs/components/data-lakehouse.md#windowed-idempotent-rebuilds).
- **Data quality that can fail, and is checked against an independent source.** Boundary-row guards, rule-based rejected-map verdicts, negative-control tests for every gold DQ query, and a ground-truth replay against HLTV scoreboards that matches per-player kills and deaths exactly for 98.09 percent of player-maps over 8,645 maps. See [data lakehouse](docs/components/data-lakehouse.md#data-quality-gates).
- **Explainable identity resolution.** A pure, scored resolver maps Steam ids and nicknames to HLTV players and teams, records the method and candidates for every decision, and supports scoped manual overrides. See [ingestion](docs/components/ingestion.md#identity-resolution).
- **An LLM agent that structurally cannot write SQL.** The model fills a typed intent; a checksum-pinned registry (36 metrics, 25 accepted) and a deterministic compiler produce read-only SQL. Layering across five wheels is enforced by import-linter. See [analytics agent](docs/components/analytics-agent.md#safety-model-and-tool-allow-list) and [`agent/README.md`](agent/README.md).
- **ML with leakage control and machine-checked release gates.** Rolling out-of-time backtests against popularity baselines, train/serve feature-contract hashes, and go/no-go release bundles with manual, audited promotion. Results are reported as offline backtests only. See [machine learning](docs/components/machine-learning.md#leakage-prevention).
- **Fail-closed configuration.** One validated lake contract, no credential defaults anywhere, secrets redacted in every display path, tests inject their environment. See [development guide](docs/development.md#configuration-and-secrets) and [`common/README.md`](common/README.md).
- **Resource-aware operation on a small host.** A bounded number of lake runs (a start lock, the host's limit on runs at once and an Airflow pool of that many slots), bounded DuckDB memory and spill, concurrent runs kept to different dates, and detached, resumable window runs. See [deployment](docs/deployment.md#resource-discipline).

## Tech stack

| Area | Technology |
|---|---|
| Parser | Go 1.24.5, demoinfocs-golang v5.3.0 (fork with one fix), parquet-go; static `scratch` container image |
| Orchestration | Apache Airflow 3.0.2 (LocalExecutor) in Docker containers; `platform_release` delivery, `lake_runs` batch runs |
| Lake | Delta Lake on S3-compatible object storage; delta-rs (`deltalake`), PyArrow |
| Silver | Python 3.12, DuckDB 1.5.5, YAML-configured pipeline (PySpark code is legacy) |
| Gold | dbt-core and dbt-duckdb >= 1.10, DuckDB 1.5.6, Python models writing Delta |
| Reference data | Postgres 17 (HLTV metadata, identity dictionaries, ratings) |
| Dashboards | SQL serving views on DuckDB; the Evidence app (40.1.8, Node 18+) is retired, Rill is planned |
| ML | scikit-learn 1.5.2, MLflow 3.10.1, FastAPI, PyTorch (duel rating); Python 3.11 for the map model |
| Agent | Python >= 3.12, FastAPI, Pydantic v2, Pydantic AI, Typer, MCP; DuckDB (default) or Trino engine |
| Quality and CI | GitHub Actions (17 workflows), pytest, ruff, mypy, import-linter, `go test`, dbt tests |

Versions come from the pinned files of each component (`go.mod`, `requirements*.txt`, Dockerfiles, `pyproject.toml`); see the component pages for the exact pins.

## Repository map

| Path | What it is | Status |
|---|---|---|
| [`parser/`](parser/README.md) | Go demo parser, bronze Parquet output | Production |
| [`pipeline/`](pipeline/README.md) | Airflow DAGs: demo processing, identity resolution, bronze landing | Production (some migration leftovers) |
| [`silver/`](silver/README.md) | DuckDB silver engine, ground-truth replay, maintenance | Production; top-level PySpark modules are legacy |
| [`gold/`](gold/README.md) | dbt project: `gold_v2` facts, semantic catalog, parity harness | `gold_v2` current; legacy `gold` marts frozen |
| [`dashboards/`](dashboards/README.md) | SQL serving views loaded by the agent; retired Evidence app | Serving views in use; Evidence app retired |
| [`agent/`](agent/README.md) | Governed analytics agent (five packages) | Production-grade service |
| [`ml/`](ml/README.md) | Map prediction, match winner model and API, player rating, duel rating, round projection, tactics | Mixed; per-project status in the ML README |
| [`common/`](common/README.md) | Shared package: lake access, redaction, weapon prices | Production |
| `lake_runs/` | Supervisor for detached, windowed silver and gold runs on a host | Production tooling |
| `platform_release/` | Delivers a commit to a host, builds its images and recreates the Airflow stack | Production tooling |
| `deploy/` | Host configuration (placeholder values) and the query-engine benchmark mapping manifest | Reference configuration |
| [`docs/`](docs/README.md) | Architecture, component pages, data model, development, CI/CD, deployment, process | Public documentation |
| `.github/workflows/` | 16 GitHub Actions workflows | See [CI/CD](docs/ci-cd.md) |

## Quick start

Running the full platform needs infrastructure and data you bring yourself: an S3-compatible bucket, a Postgres database seeded with HLTV metadata, demo files, and (for the agent) an LLM provider key. Building, linting and testing most components needs none of that, because tests inject their own environment. Everything below runs offline; the commands are the ones CI runs. Per-component setup is in the [development guide](docs/development.md).

```bash
git clone https://github.com/Tensorlord/fraglake.git && cd fraglake
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
python -m pip install -e common

# Go parser (Go 1.24.5)
cd parser
go test ./...
./scripts/bronze_quality_gates.sh        # build, tests, coverage floors
go build -o bronze_parser ./cmd/bronze_parser && ./bronze_parser -version
cd ..

# Gold semantic catalog lint (PyYAML only)
python -m pip install pyyaml
python gold/catalog/lint.py

# Analytics agent: install all five packages in ONE pip call, then run the gates
cd agent
python -m pip install -e ../common -e packages/cs2-metric-contracts -e packages/cs2-semantic-registry \
  -e packages/cs2-metric-compiler -e ".[planner,mcp,query-engines]" \
  pytest ruff mypy import-linter httpx types-PyYAML
python -m pytest tests
lint-imports
cs2-agent eval run --mode mocked --suite all --output artifacts/evals/latest_eval_report.json
```

Anything that touches a real lake additionally needs the five `OVH_S3_*` variables described in the [development guide](docs/development.md#configuration-and-secrets) (the names are historical; any HTTPS S3-compatible provider is meant to work, but only one has been exercised). The compose file of the deployed Airflow stack is not part of the public repository ([deployment](docs/deployment.md#the-airflow-stack)).

## Testing and CI

All automation is GitHub Actions: one path-filtered workflow per component, gates that are scripts you can run locally, and releases triggered only by a tag or a manual dispatch. Notable gates are the import-linter layering contract, a test-count floor, enumerated test lists, "no skipped tests" for database-backed tests, parser coverage floors, a release lockfile and API-surface check for the agent, and a feature-contract parity gate for the map model. CI covers a subset of the repository by design (data-dependent checks run on the batch host). See [CI/CD](docs/ci-cd.md) for the workflow table and the known gaps.

## How this was built

This is a solo project developed with AI coding agents under an explicit process: written specs approved before work, plans split into waves of small tasks in isolated git worktrees, an independent reviewer and a verification auditor for every epic, bounded review loops, tests that must be able to fail, and a human gate before merge. The process and its limits are described in [engineering process](docs/engineering-process.md).

## Project status and known limitations

- **Gold is mid-migration.** `gold_v2` is the current build target; the legacy `gold` marts are frozen but still read by the dashboard serving views, the agent's source views and some ML loaders. Not every consumer has moved ([gold README](gold/README.md#two-generations-of-marts)).
- **Bronze is not clean, by design.** Historical batches contain known defects that silver repairs at read time instead of re-parsing ([ingestion](docs/components/ingestion.md#limits-and-honest-caveats)).
- **Short data history.** The ingested HLTV history starts on 24 January 2026, which limits per-team ML features ([machine learning](docs/components/machine-learning.md#thin-history-is-a-first-class-modelling-constraint)).
- **ML results are offline.** There is no record of live prediction accuracy in the repository. The duel rating and round projection are experimental. `match_winner_model` is implemented end to end (jobs, gates, registry, publication, read-only API) but its only committed evidence is one monthly log-loss figure per promoted model (largely in-sample), and its scheduled-match feed is not in the public repository. The map-prediction release bundles record `no_go` because comparison inputs were missing ([results and caveats](docs/components/machine-learning.md#results-as-reported-in-the-repository)).
- **Dashboards are between tools.** The Evidence app is retired and kept only for its SQL serving views; Rill is the planned replacement and is not in the repository yet ([dashboards README](dashboards/README.md)).
- **CI covers a subset.** Large parts of the silver and pipeline test suites are legacy, heavy or known red and are not in PR CI; a few dashboard and feature-contract tests are known failures ([CI/CD known gaps](docs/ci-cd.md#known-gaps)).
- **Not turnkey.** There is no script that creates the full Postgres schema from scratch, HLTV metadata ingestion and demo acquisition are not part of the public repository, so the metadata and the demo files must come from your own sources, the Airflow compose file is not included, and demo ingestion on the server is not wired up by this repository ([deployment](docs/deployment.md#demo-ingestion-on-the-host)).
- **Legacy leftovers remain.** Modules still named after the earlier Databricks stack, archived Spark code, and Trino-era wording in older design documents.

## Documentation

Start at the [documentation index](docs/README.md): [architecture](docs/architecture.md), component pages, [data model](docs/data-model.md), [development](docs/development.md), [CI/CD](docs/ci-cd.md), [deployment](docs/deployment.md), [engineering process](docs/engineering-process.md).

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request; coding agents also follow [AGENTS.md](AGENTS.md).

## Disclaimer

Not affiliated with or endorsed by Valve or HLTV. Counter-Strike is a trademark of Valve Corporation.

## License

Licensed under the [MIT License](LICENSE).
