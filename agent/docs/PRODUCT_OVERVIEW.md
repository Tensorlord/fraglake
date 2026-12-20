# CS2 Analytics Agent -- Product Overview

## What it is

`cs2_analytics_agent` (package `cs2-analytics-agent`, CLI entry point
`cs2-agent`) is a **governed text-to-metric analytics agent** for parsed
pro CS2 demo data in the `cs-platform` gold layer. It lets a user ask an
analytical question in natural language and get back an answer backed by
an approved metric definition, deterministic read-only SQL, and full
provenance -- instead of an LLM writing or executing arbitrary SQL.

The core design position (see `docs/architecture/agent_harness.md` and
`docs/approved_plan.md`) is: the LLM is a reasoning and
answer-composition component, never a SQL author or warehouse client.
User questions are converted into structured metric-query intent,
validated against a semantic registry, compiled deterministically into
read-only SQL, executed through a bounded query-engine adapter, and
persisted as redacted findings with audit metadata.

## Capabilities

- **Natural-language `ask`** -- resolves a question to a metric query
  intent via a planner backed by an LLM, or returns a typed
  `ClarificationRequest` / `Refusal` when the question is ambiguous or
  unsafe (`interfaces/cli.py: ask`, `planner.py`).
- **Structured metric catalog** -- `metrics list` / `metrics explain`
  expose the approved semantic registry (metric id/version, description,
  allowed dimensions/filters, grain, caveats) without ever dumping raw
  schema or DDL (`semantic_registry/`).
- **Governed metric families** -- the registry currently covers player
  opening, entrying, trading, clutching, sniping, pistol follow-up,
  utility, team/round combat, economy, and objective metric families
  (`semantic_registry/catalog.py`).
- **Deterministic SQL compilation** -- approved templates/views are
  rendered into bind-parameterized, read-only SQL with a stable SQL hash
  and registry checksum; no free-form SQL from the LLM is ever executed
  (`compiler.py`).
- **Bounded query execution** -- compiled queries run through a
  query-engine adapter with timeouts, row limits, and structured
  engine/health metadata. Trino is the accepted production baseline;
  DuckDB and ClickHouse dialects exist and are usable in local/test
  environments but are gated behind an explicit
  `accepted_non_trino_profile` + mapping-manifest requirement before they
  can be used in staging/production (`query_engine.py`, `settings.py`).
- **Operational health checks** -- `cs2-agent health` reports registry,
  cache, provider, and (optionally) query-engine/semantic-contract
  connectivity without making those calls a hard dependency of normal
  startup (`operations.py`).
- **Governed dashboard design** -- a separate, larger-model-backed tool
  (`dashboard_tool.py`) turns a request into a validated
  `DashboardDesignSpec` built only from approved widgets/metric queries;
  `dashboard_preview.py` re-validates every widget binding against the
  registry and executes it through the same compiler/query-engine
  boundary before returning a redaction-safe preview. No raw SQL and no
  dashboard-specific arbitrary query path is introduced.
- **Multi-surface access** -- the same governed request/validation path
  is exposed through a Typer CLI, a FastAPI HTTP API
  (`interfaces/api.py`), and an optional MCP stdio server
  (`interfaces/mcp.py`, script `cs2-agent-mcp`) that exposes only
  `list_metrics`, `explain_metric`, `run_metric_query`, and
  `suggest_clarification` -- there is no `execute_sql` or warehouse
  browser tool.
- **Layered caching** -- semantic-registry, scoped-context,
  compiled-query, result, and health/contract caches key on registry
  checksum plus request-relevant inputs so cache hits can never silently
  bypass the safety/semantic contract (`result_cache.py`,
  `compiled_query_cache.py`, `health_cache.py`,
  `scoped_context_cache.py`, `provider_metadata_cache.py`).
- **Eval harness** -- `eval run` executes golden, adversarial, and
  clarification suites in mocked or live provider mode and writes a JSON
  report with pass/fail counts and registry checksum
  (`evals/runner.py`, `evals/datasets.py`, `evals/data/`).

## Architecture overview

Request flow, end to end:

1. An interface (CLI, API, or MCP) receives a question or a structured
   metric query and assigns request/session/actor ids.
2. Visible session context (if any) may resolve follow-up references,
   but cannot silently add metrics, filters, or defaults.
3. The **planner** retrieves a scoped slice of the semantic registry
   (by keyword/synonym/family match, not the full schema) and asks the
   LLM to emit one of: `MetricQueryIntent`, `ClarificationRequest`, or
   `Refusal`.
4. The **validator** converts a valid intent into a typed `MetricQuery`
   or rejects it (unknown metric, unsupported dimension, unsafe filter,
   raw SQL, DDL/DML, ambiguous prompt, or unbounded scan all fail
   closed).
5. The **compiler** renders deterministic, read-only SQL from approved
   registry-backed templates/views only, recording dialect, template
   id/version, registry checksum, and a stable SQL hash.
6. Caches may short-circuit a compiled query or result, but only when
   the cache key covers every semantic/dialect/filter/auth/data-snapshot
   input needed for correctness.
7. The **query engine** adapter executes the compiled query object
   (never free-form SQL) under a timeout/row-limit, and returns rows
   plus engine metadata.
8. The answer composer turns the validated result into an answer with
   metric provenance, filters, caveats, execution metadata, and cache
   status.
9. A findings store persists a redacted, audit-relevant record of the
   outcome (answered, clarification, refusal, validation failure,
   execution failure, or provider failure).

This mirrors the module-boundary table in
`docs/architecture/agent_harness.md`: `interfaces` never touches SQL or
metric-resolution logic; `planner` never emits executable SQL or
mutates the registry; `validator` never renders SQL or calls the LLM;
`compiler` never accepts free-form SQL from users/LLMs; `query_engine`
never plans or picks semantic defaults.

## Key components

The code ships as four layered distributions: L1
`cs2_metric_contracts` and L2 `cs2_semantic_registry` / L3
`cs2_metric_compiler` under `agent/packages/`, and L4 `cs2_analytics_agent`
under `agent/src/`. Imports may only point downward (L4 → L3 → L2 → L1),
enforced by the import-linter contract and
`tests/test_layer_dependency_direction.py`.

| Component | Responsibility |
| --- | --- |
| `interfaces/cli.py`, `interfaces/api.py`, `interfaces/mcp.py` (L4) | Typer CLI, FastAPI routes, optional MCP stdio server; request/response mapping only |
| `planner.py` (L4) | Pydantic-AI-driven metric-query planning, clarification/refusal routing, answer composition |
| `cs2_semantic_registry` (`registry.py`, `catalog.py`, `data/registry/`) (L2, `agent/packages/cs2-semantic-registry`) | Metric/dimension/synonym/grain definitions, registry checksum and versioning, retrieval API, pinned YAML catalog |
| `cs2_metric_compiler/validator.py` (L3, `agent/packages/cs2-metric-compiler`) | Typed validation of intents/queries: safety rules, ambiguity detection, fan-trap prevention |
| `cs2_metric_compiler/compiler.py` (L3) | Deterministic SQL rendering from approved templates, dialect selection, bind params, SQL hash |
| `query_engine.py` (L4) | Bounded execution adapter (Trino baseline; DuckDB/ClickHouse gated non-production dialects), timeouts, health/contract checks |
| `dashboard_tool.py`, `dashboard_preview.py` (L4) | Governed dashboard design generation and re-validated preview execution, reusing the compiler/query-engine boundary |
| `result_cache.py`, `health_cache.py`, `scoped_context_cache.py`, `provider_metadata_cache.py` (L4); `cs2_metric_compiler/compiled_query_cache.py` (L3) | Layered caches, each keyed to preserve semantic/safety correctness |
| `cs2_metric_contracts/contracts.py` (L1, `agent/packages/cs2-metric-contracts`) | Shared typed Pydantic contracts (intents, queries, results, findings, audit events, safety classification) |
| `settings.py` (L4) | Typed, env-driven configuration for provider, query engine, cache, memory/findings, observability, security |
| `operations.py` (L4) | Operational health aggregation (`cs2-agent health`) |
| `evals/` (L4) | Golden/adversarial/clarification eval datasets and runner, mocked or live provider mode |
| `web/` (L4) | Static assets for a dashboard/UI surface served alongside the API |

All L4 components live under `agent/src/cs2_analytics_agent/`.

Supporting non-source assets: `docs/` (architecture, deployment,
operator, benchmark, acceptance docs), `deploy/` (Trino, agent
Dockerfile/compose, query-engine benchmark harness), `scripts/`
(benchmarks, migration), `tests/`.

## Where it fits in cs-platform

`cs-platform` is a consolidated monorepo covering the full CS2 analytics
pipeline: `parser/` (demo parsing) -> `pipeline/` (orchestration/bronze
ingestion) -> `silver/` (curated transforms) -> `gold/` (dbt marts) ->
`ml/` (rating/prediction models) -> `dashboards/` (BI surfaces) ->
`agent/` (this component).

The agent is the **consumer-facing analytics layer on top of the gold
data**: it does not parse demos, run pipeline orchestration, or build
gold marts itself. It reads from `main.gold`, `main.evidence_views`, and
`main.gold_powerbi` (curated surfaces produced by `gold/` and
`dashboards/`) through its query-engine adapter, and exposes governed,
natural-language and structured access to that data via CLI, API, and
optional MCP -- the same query engine (Trino, with DuckDB/ClickHouse as
evaluated alternatives) used elsewhere in the platform, but constrained
to approved read-only metric templates rather than open-ended SQL.
