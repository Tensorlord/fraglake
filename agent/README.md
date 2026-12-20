# CS2 Analytics Agent

A governed natural-language analytics service for the platform's gold layer. A user asks a question such as *"Who had the best opening success rate since 2026-03-01?"* and gets back an answer that is backed by an **approved metric definition**, **deterministically compiled read-only SQL** and full provenance. The language model never writes or executes SQL.

> Narrative overview with diagrams: [docs/components/analytics-agent.md](../docs/components/analytics-agent.md).
> This README is the module entry point: layout, how to run it, how to test it.

## Place in the platform

```mermaid
flowchart LR
    gold[("Gold Delta tables<br/>+ agent SQL views<br/>(object storage)")] --> engine
    subgraph agent["agent/ (this module)"]
        direction LR
        ui["CLI / FastAPI / MCP / web chat"] --> planner["Planner<br/>(LLM, structured output)"]
        planner --> registry["Semantic registry<br/>(approved metrics)"]
        registry --> compiler["Compiler<br/>(MetricQuery to SQL)"]
        compiler --> engine["Query engine adapter<br/>(DuckDB default)"]
    end
    engine --> ui
```

The agent is a pure consumer of the gold layer (see [data lakehouse](../docs/components/data-lakehouse.md) and the [data model](../docs/data-model.md)). It reads through a set of curated SQL views and never writes to the lake. It shares the platform's object-storage settings through the repo-root [`common/`](../common) package.

## What it does

- **Natural-language `ask`**: the planner turns a question into one of three typed outcomes: a metric query intent, a clarification request, or a refusal.
- **Structured `query`**: callers that already know what they want submit a typed `MetricQuery` directly. The same validator, compiler and executor run.
- **Metric catalog**: list and explain the approved metrics, their dimensions, grain and caveats. The registry currently holds 36 metrics, 25 accepted and 11 staged (hidden from production until they have evidence); the pin is in [`registry.lock.json`](packages/cs2-semantic-registry/src/cs2_semantic_registry/data/registry/registry.lock.json).
- **Dashboard design**: a separate tool that produces a validated dashboard specification built only from approved metric queries, and a preview endpoint that re-validates and executes each widget.
- **Three surfaces, one path**: CLI, FastAPI HTTP API (with a small web chat UI) and an optional MCP stdio server all go through the same validation and compilation code.

There is no `execute_sql` tool, no schema browser and no DDL/DML path on any surface. That absence is the central security property.

## Directory structure

```text
agent/
  src/cs2_analytics_agent/        L4  composition root: planner, query engines, caches,
    interfaces/                       CLI, FastAPI app, MCP server, audit, rate limiting
    evals/                            eval harness + datasets (golden / adversarial / clarification)
    data/prompts, data/answers/       system prompts and answer templates (packaged data files)
    web/static/                       chat UI assets
    input_gate.py, policy.py          input hardening and the policy-strategy registry
  packages/
    cs2-metric-contracts/         L1  typed contracts (MetricQuery, MetricResult, ...)
    cs2-semantic-registry/        L2  metric catalog (YAML) + registry + checksum pin
    cs2-metric-compiler/          L3  validator + SQL compiler + compiled-query cache
  config/agent.yaml               optional YAML settings (annotated sample)
  deploy/                         Dockerfile, Compose file (DuckDB default, Trino rollback)
  scripts/release/                version generator, wheel/PEP 503 index builders, API-surface gate
  scripts/benchmarks/             query-engine parity and benchmark harnesses
  tests/                          unit + contract tests (no live services needed)
  docs/                           design contract, deployment, evaluation reports
```

Layer 0 is [`../common`](../common) (`cs-platform-common`), shared with the rest of the platform. Imports may only point downward: L4 to L3 to L2 to L1 to L0. The `import-linter` contract in [`pyproject.toml`](pyproject.toml) is the primary gate, and `tests/test_layer_dependency_direction.py` checks the same direction per module.

## Run and test locally

The agent exact-pins its four sibling distributions and none is on a public index, so **install all five in one `pip` invocation**:

```bash
python -m venv .venv
.venv/bin/python -m pip install -U pip        # Windows: .venv\Scripts\python
.venv/bin/python -m pip install -e ../common \
  -e packages/cs2-metric-contracts -e packages/cs2-semantic-registry \
  -e packages/cs2-metric-compiler -e ".[planner,mcp,query-engines]" --group dev
```

Quality gates (all local, no live connections):

```bash
python -m pytest
lint-imports                                   # layer direction
python -m ruff check src tests packages/cs2-metric-contracts/src \
  packages/cs2-semantic-registry/src packages/cs2-metric-compiler/src --no-cache
python -m mypy --cache-dir artifacts/.mypy_cache src tests    # plus one run per package, see the `mypy` step in `.github/workflows/agent-ci.yml`
cs2-agent eval run --mode mocked --suite all --output artifacts/evals/latest_eval_report.json
```

Run it:

```bash
cs2-agent health
cs2-agent metrics list --family utility
cs2-agent ask "Who had the best opening success rate since 2026-03-01?" --session-id demo
uvicorn cs2_analytics_agent.interfaces.api:app --reload      # HTTP API on :8000
cs2-agent-mcp                                                # MCP stdio server (needs the mcp extra
                                                             # and CS2_AGENT_SECURITY__MCP_ENABLED=true)
```

`ask` needs an LLM provider key (`OLLAMA_API_KEY`) and a reachable query engine. Imports, `--help`, `metrics list/explain`, the mocked evals and the whole unit suite need neither. Live evals (`--mode live`) need both. Full installation notes, environment variables and acceptance profiles are in [docs/local_setup.md](docs/local_setup.md).

## Configuration

All settings use the `CS2_AGENT_` prefix with `__` for nesting (for example `CS2_AGENT_QUERY_ENGINE__ENGINE`). Precedence, highest first: constructor arguments, environment, `.env`, the optional YAML file ([`config/agent.yaml`](config/agent.yaml)), code defaults. Out-of-range values fail at construction, so the process does not start with a silently clamped value. Secrets come only from the environment. In production the settings validator rejects unauthenticated modes and weak API keys.

## Design notes

- **LLM as planner, not author.** The model fills a typed intent; the registry decides what is allowed, and a deterministic compiler writes the SQL from approved templates and bind parameters.
- **Registry as a lockfile.** The catalog is YAML, pinned by a content checksum. The agent embeds the expected checksum at build time and asserts the installed registry matches at boot, so a mismatched wheel set fails at startup rather than at the first query.
- **Staged before accepted.** A metric is hidden from production planning until it has a stable source view, passing eval evidence and documentation.
- **DuckDB is the deployed engine, Trino is the preserved rollback.** The Compose default reads gold Delta tables straight from object storage. The Python-level settings default is still `trino`; the two are deliberately decoupled until a gated follow-up changes it.
- **Five independently versioned wheels** released from one commit; see [docs/deployment/release_pipeline.md](docs/deployment/release_pipeline.md).

## Further reading

- [Product overview](docs/PRODUCT_OVERVIEW.md) and [harness architecture contract](docs/architecture/agent_harness.md)
- [Local setup](docs/local_setup.md), [getting started](docs/GETTING_STARTED.md)
- [Release pipeline](docs/deployment/release_pipeline.md)
- [Query-engine evaluation](docs/reports/query_engine_evaluation.md), [benchmarks](scripts/benchmarks/README.md)
- [How to un-split the layered packages](packages/HOW_TO_UNSPLIT.md)
- Platform conventions: [architecture](docs/architecture/agent_harness.md), [safety](../docs/components/analytics-agent.md), [deployment](docs/deployment/), [release](docs/deployment/release_pipeline.md)
