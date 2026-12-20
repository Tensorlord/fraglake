# Getting Started

This guide walks through running the governed CS2 gold-layer analytics agent
(`cs2_analytics_agent`) locally: installing it, invoking the CLI/API, trying a
few example queries, configuring it for your environment, and diagnosing the
most common local problems.

For the full reference (all settings, quality gates, live dashboard-design
verification, and the accepted metric/source-view table) see
[`docs/local_setup.md`](local_setup.md). This page is the fast path to a
working local session.

## Prerequisites

- Python 3.12
- A virtual environment (recommended) or a `PYTHONPATH` pointing at `src/`
- Network access to Ollama Cloud only if you want live planner (`ask`)
  responses; imports, `--help`, `health`, and `metrics` commands never contact
  a provider or a query engine
- A reachable query-engine target (Trino, DuckDB, or ClickHouse) only if you
  want `ask` (CLI) or `POST /query` (API) to actually execute a compiled metric query end to end

None of the steps below require gold data, Trino, or Ollama credentials to
get a working CLI/API session — those are only needed for live query
execution and live planner calls.

## Setup

The code ships as five distributions: `cs-platform-common` (L0, the
repo-root `common/`, i.e. `../common` from `agent/`), `cs2-metric-contracts`
(L1), `cs2-semantic-registry` (L2), and `cs2-metric-compiler` (L3) under
`packages/`, plus `cs2-analytics-agent` (L4) under `src/`. The agent
exact-pins its four siblings and none is published to an index,
so ALL FIVE must be installed in ONE pip invocation — installing `.` alone
resolves the sibling pins against PyPI and fails.

From the `agent/` directory, create a virtual environment and install all
five distributions with the extras used by local acceptance checks:

```bat
python -m venv .venv
.venv\Scripts\python -m pip install -U pip
.venv\Scripts\python -m pip install -e ../common -e packages/cs2-metric-contracts -e packages/cs2-semantic-registry -e packages/cs2-metric-compiler -e ".[planner,mcp,query-engines]" --group dev
```

If your installer does not support dependency groups, install the dev tools
explicitly after the editable install:

```bat
.venv\Scripts\python -m pip install -e ../common -e packages/cs2-metric-contracts -e packages/cs2-semantic-registry -e packages/cs2-metric-compiler -e ".[planner,mcp,query-engines]"
.venv\Scripts\python -m pip install pytest ruff mypy httpx import-linter
```

This registers the `cs2-agent` and `cs2-agent-mcp` console scripts (see
`[project.scripts]` in `pyproject.toml`). If you would rather not install the
packages, you can run the same CLI as a module with `PYTHONPATH` set to all
five src roots, for example:

```bat
set PYTHONPATH=src;../common/src;packages/cs2-metric-contracts/src;packages/cs2-semantic-registry/src;packages/cs2-metric-compiler/src
python -m cs2_analytics_agent --help
```

(`python -m cs2_analytics_agent.interfaces.cli` is **not** a valid entrypoint —
it imports the module but does not invoke `main()`, so it silently exits
without output. Always use `python -m cs2_analytics_agent` or the installed
`cs2-agent` script.)

## Running locally

Verify the install and check operational health:

```bash
cs2-agent --help
cs2-agent health
```

Run the FastAPI app locally:

```bash
uvicorn cs2_analytics_agent.interfaces.api:app --reload
```

This exposes `GET /health`, `GET /metrics`, `GET /metrics/{name}`,
`POST /query`, `POST /ask`, and `POST /dashboards/design` on
`http://127.0.0.1:8000` by default.

Optionally start the MCP stdio server (disabled unless explicitly enabled):

```bat
set CS2_AGENT_SECURITY__MCP_ENABLED=true
cs2-agent-mcp
```

## Example usage

List and inspect the governed metric catalog (no network or query engine
required):

```bash
cs2-agent metrics list
cs2-agent metrics list --family utility
cs2-agent metrics explain opening_success_rate
```

Ask a governed natural-language question through the planner (requires
`OLLAMA_API_KEY` for the planning step; the final query execution additionally
requires a reachable, configured query engine):

```bash
cs2-agent ask "Who had the best opening success rate since 2026-03-01?" --session-id local-demo
```

Run the deterministic, offline eval harness (no provider or query engine
contact in mocked mode):

```bash
cs2-agent eval run --mode mocked --suite golden --output artifacts/evals/golden_report.json
cs2-agent eval run --mode mocked --suite all --output artifacts/evals/latest_eval_report.json
```

A successful mocked golden run reports `"status": "pass"` with
`"integration_status": "not_requested"` and a registry checksum.

## Configuration

Settings use the `CS2_AGENT_` prefix, with `__` separating nested groups
(Pydantic Settings). Defaults are safe for local development and never
perform network I/O during import, `--help`, or app creation. Key groups:

- Provider: `OLLAMA_API_KEY` / `CS2_AGENT_PROVIDER__API_KEY`,
  `CS2_AGENT_PROVIDER__HOST` (default `https://ollama.com`),
  `CS2_AGENT_PROVIDER__MODEL` (default `gpt-oss:120b`)
- Query engine: `CS2_AGENT_QUERY_ENGINE__ENGINE` (`trino`, `duckdb`, or
  `clickhouse`), `CS2_AGENT_QUERY_ENGINE__HOST`/`PORT`,
  `CS2_AGENT_QUERY_ENGINE__CATALOG`/`SCHEMA_NAME`,
  `CS2_AGENT_QUERY_ENGINE__DATABASE_PATH` (local DuckDB path)
- Security: `CS2_AGENT_SECURITY__AUTH_MODE` (`local` or `api_key`),
  `CS2_AGENT_SECURITY__LOCAL_ONLY`, `CS2_AGENT_SECURITY__API_KEY`,
  `CS2_AGENT_SECURITY__MCP_ENABLED`
- Semantic registry: `CS2_AGENT_SEMANTIC_REGISTRY__INCLUDE_STAGED_METRICS`
  (default `false`, hides `staged` metrics from planner/CLI/API listing)

Do not store secrets in repository files; use environment variables or a local
secret manager. See the "Environment Variables" section of
[`docs/local_setup.md`](local_setup.md) for the complete, authoritative list.

## Troubleshooting

- **`python -m cs2_analytics_agent.interfaces.cli --help` prints nothing.**
  This module has no `if __name__ == "__main__"` guard. Use
  `python -m cs2_analytics_agent` (which delegates to
  `cs2_analytics_agent.interfaces.cli:main` via `__main__.py`) or the installed
  `cs2-agent` script instead.
- **`ModuleNotFoundError: No module named 'cs2_analytics_agent'`.** The
  package is not installed and `src/` is not on `PYTHONPATH`. Either install
  all five distributions (see Setup above) from `agent/`, or set `PYTHONPATH`
  to all five src roots before invoking `python -m cs2_analytics_agent`.
  The sibling error `No module named 'cs2_semantic_registry'` (or
  `cs2_metric_compiler` / `cs2_metric_contracts`) means one of the extracted
  distributions is missing — same fix.
- **`ask` fails with a Trino/query-engine connection error** (for example
  `TrinoConnectionError`/`connection_abort` while trying to reach
  `localhost:8080`). This is expected when no query engine is configured or
  reachable; the planner step (LLM call) can still succeed while the final
  metric execution fails. Configure `CS2_AGENT_QUERY_ENGINE__*` for a reachable
  engine, or use `cs2-agent eval run --mode mocked` and `cs2-agent metrics
  list`/`metrics explain`, which never require a query engine.
- **Live `ask` (CLI) / `POST /query` (API) calls fail with a provider/auth error.** Set
  `OLLAMA_API_KEY` (or `CS2_AGENT_PROVIDER__API_KEY`). Unit tests and mocked
  evals do not need this.
- **`pip install -e ".[planner,mcp,query-engines]" --group dev` fails.** Two
  common causes: (1) your installer may not support PEP 735 dependency
  groups — install the extras first, then install
  `pytest ruff mypy httpx import-linter` explicitly (see Setup above);
  (2) you omitted the four sibling distributions (`-e ../common` first) — `cs2-analytics-agent`
  exact-pins `cs2-metric-contracts`, `cs2-semantic-registry`, and
  `cs2-metric-compiler` (`==0.1.0`), which are not on PyPI, so all five
  local paths must appear in the SAME pip command.
- **Quality gates.** From an environment installed with the full local
  acceptance profile, run:

  ```bash
  python -m pytest
  lint-imports
  python -m ruff check src tests packages/cs2-metric-contracts/src packages/cs2-semantic-registry/src packages/cs2-metric-compiler/src --no-cache
  python -m mypy --cache-dir artifacts/.mypy_cache packages/cs2-metric-contracts/src
  python -m mypy --cache-dir artifacts/.mypy_cache packages/cs2-semantic-registry/src
  python -m mypy --cache-dir artifacts/.mypy_cache packages/cs2-metric-compiler/src
  python -m mypy --cache-dir artifacts/.mypy_cache src tests
  ```

  These are local-only and must not contact Ollama Cloud or a live query
  engine.
