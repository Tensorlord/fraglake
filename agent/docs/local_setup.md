# Local Setup

This repository contains the first governed CS2 text-to-metric agent interface.
The metric registry CLI and API routes are local-only by default and query
approved metric definitions. Natural-language `ask` calls the planner and
structured `query` calls compile and execute only approved metric queries. The
eval entrypoint runs local mocked evals by default and can run live integration
evals when Ollama Cloud and a selected query engine are configured.

## Requirements

- Python 3.12
- A virtual environment
- Access to the CS2 gold query-engine settings when integration work begins
- Ollama Cloud credentials when provider-backed planning is implemented

## Install

The code ships as five distributions: `cs-platform-common` (L0, the
repo-root `common/`, i.e. `../common` from `agent/`), `cs2-metric-contracts`
(L1), `cs2-semantic-registry` (L2), and `cs2-metric-compiler` (L3) under
`packages/`, plus `cs2-analytics-agent` (L4) under `src/`. The agent
exact-pins its four siblings and none is published to an index,
so ALL FIVE local paths must appear in ONE pip invocation — installing `.`
alone resolves the sibling pins against PyPI and fails.

For the full local acceptance profile, install all five distributions with
the planner, MCP server, and optional query-engine clients plus the
development tools:

```bash
python -m venv .venv
.venv\Scripts\python -m pip install -U pip
.venv\Scripts\python -m pip install -e ../common -e packages/cs2-metric-contracts -e packages/cs2-semantic-registry -e packages/cs2-metric-compiler -e ".[planner,mcp,query-engines]" --group dev
```

If your installer does not support dependency groups, install the development
tools explicitly after the editable package install:

```bash
.venv\Scripts\python -m pip install -e ../common -e packages/cs2-metric-contracts -e packages/cs2-semantic-registry -e packages/cs2-metric-compiler -e ".[planner,mcp,query-engines]"
.venv\Scripts\python -m pip install pytest ruff mypy httpx import-linter
```

The `query-engines` extra installs the optional Python clients used by local
acceptance probes: `trino` for the current live Trino baseline, `duckdb` for the
embedded benchmark helper and DuckDB smoke checks, and `clickhouse-connect` for
ClickHouse candidate readiness checks. To install only one selected engine
client, use one of `.[trino]`, `.[duckdb]`, or `.[clickhouse]` instead.

These clients are intentionally not part of the base package. Default unit
tests and mocked evals do not require live query-engine services, credentials,
or gold data. Live acceptance probes still require the matching
`CS2_AGENT_QUERY_ENGINE__*` settings and reachable engine/data surfaces.

## Local Commands

```bash
cs2-agent --help
cs2-agent health
cs2-agent metrics list
cs2-agent metrics list --family utility
cs2-agent metrics explain opening_success_rate
cs2-agent metrics explain "flash impact"
cs2-agent ask "Who had the best opening success rate since 2026-03-01?" --session-id local-demo
cs2-agent eval run
cs2-agent eval run --suite golden --output artifacts/evals/golden_report.json
cs2-agent eval run --suite adversarial
```

Run the API locally after installing the package:

```bash
uvicorn cs2_analytics_agent.interfaces.api:app --reload
```

Available routes are:

- `GET /health`
- `GET /metrics`
- `GET /metrics/{name}`
- `POST /query`
- `POST /ask`
- `POST /dashboards/design`

`POST /query` accepts a `MetricQuery` contract and returns a `MetricResult`
envelope after compiler-produced SQL is executed by the bounded query-engine
adapter. Raw SQL is never accepted or returned. `POST /ask` accepts `question`,
optional `session_id`, optional `actor_id`, and optional `clear_session`.
Refusals, clarifications, validation failures, provider failures, and
query-engine failures use the same redaction-safe `{"status": ..., "error": ...}`
shape as the CLI.

`POST /dashboards/design` accepts a typed `DashboardDesignRequest` with
`question`, `audience`, `use_case`, and optional `global_filters`. Successful
responses return `{"status":"designed","spec":...}` with a governed
`DashboardDesignSpec`. Unsupported or weakly matched prompts must return
`clarification_requested` or `refused`; the route must not expose raw SQL,
schema names, credentials, or provider prompt text.

Planner-backed `POST /ask` calls still require a bounded metric time window.
When the provider expresses explicit date intent as date filters instead of a
`time_window`, the planner normalizes those filters into `time_window` before
validation. Calendar months such as "March 2026" become the first through last
day of that month. Open-ended `since YYYY-MM-DD` prompts are accepted as a
documented planner default bounded from that start date through the local run
date; direct `POST /query` callers should submit explicit `time_window.start`
and `time_window.end`.

## Environment Variables

Settings use the `CS2_AGENT_` prefix with `__` for nested groups. Defaults are
safe for local development and do not perform network checks during import,
CLI help, or app creation.

Provider settings:

- `OLLAMA_API_KEY` or `CS2_AGENT_PROVIDER__API_KEY`: Ollama Cloud API key.
- `CS2_AGENT_PROVIDER__HOST`: Ollama API host. Default: `https://ollama.com`.
- `CS2_AGENT_PROVIDER__MODEL`: planning model. Default: `gpt-oss:120b`.
- `CS2_AGENT_PROVIDER__ANSWER_MODEL`: optional answer model override.
- `CS2_AGENT_PROVIDER__TIMEOUT_SECONDS`: provider timeout.
- `CS2_AGENT_PROVIDER__STREAMING`: enable streamed provider responses.

Dashboard-design provider settings:

- `CS2_AGENT_DASHBOARD_PROVIDER__API_KEY`: optional dashboard-specific API key.
  Falls back to `CS2_AGENT_PROVIDER__API_KEY` and then `OLLAMA_API_KEY`.
- `CS2_AGENT_DASHBOARD_PROVIDER__HOST`: optional dashboard-specific provider
  host. Default: `https://ollama.com`.
- `CS2_AGENT_DASHBOARD_PROVIDER__MODEL`: dashboard-design model override.
  Default: `gpt-oss:120b`.
- `CS2_AGENT_DASHBOARD_PROVIDER__TIMEOUT_SECONDS`: dashboard-design timeout.
- `CS2_AGENT_DASHBOARD_PROVIDER__MAX_RETRIES`: bounded retry count for the
  structured dashboard request.
- `CS2_AGENT_DASHBOARD_PROVIDER__STREAMING`: enable streaming if supported.

Query-engine settings:

- `CS2_AGENT_QUERY_ENGINE__ENGINE`: `trino`, `duckdb`, or `clickhouse`.
- `CS2_AGENT_QUERY_ENGINE__DIALECT`: SQL dialect for approved compiler output.
- `CS2_AGENT_QUERY_ENGINE__HOST` and `CS2_AGENT_QUERY_ENGINE__PORT`: server
  query-engine target when using Trino or ClickHouse.
- `CS2_AGENT_QUERY_ENGINE__CATALOG` and `CS2_AGENT_QUERY_ENGINE__SCHEMA_NAME`:
  approved catalog/schema context.
- `CS2_AGENT_QUERY_ENGINE__DATABASE_PATH`: local DuckDB path when applicable.
- `CS2_AGENT_QUERY_ENGINE__ATTACHED_DATABASES`: optional JSON array of attached
  database names used by embedded/local profiles.
- `CS2_AGENT_QUERY_ENGINE__USERNAME` and
  `CS2_AGENT_QUERY_ENGINE__PASSWORD`: optional query-engine credentials.
- `CS2_AGENT_QUERY_ENGINE__TIMEOUT_SECONDS`: execution timeout.
- `CS2_AGENT_QUERY_ENGINE__MAX_ROWS`: bounded result limit.
- `CS2_AGENT_QUERY_ENGINE__SEMANTIC_CONTRACT_SURFACE`: semantic contract view.

Cache, memory, findings, observability, and security settings are grouped under
`CS2_AGENT_CACHE__*`, `CS2_AGENT_MEMORY_FINDINGS__*`,
`CS2_AGENT_OBSERVABILITY__*`, and `CS2_AGENT_SECURITY__*`. These include TTLs,
disk caps, findings retention, debug prompt capture, redaction mode, log level,
audit sink, local-only API behavior, and optional MCP enablement.

Semantic registry exposure settings are grouped under
`CS2_AGENT_SEMANTIC_REGISTRY__*`:

- `CS2_AGENT_SEMANTIC_REGISTRY__INCLUDE_STAGED_METRICS=false` keeps planner
  prompt selection plus CLI/API/MCP metric listing on the production-accepted
  profile by default.
- Set `CS2_AGENT_SEMANTIC_REGISTRY__INCLUDE_STAGED_METRICS=true` only for
  local development or tests when you need staged metrics to remain visible for
  review. Staged metrics stay labeled as `acceptance.status=staged` or
  `acceptance_status=staged` in explain/list outputs.

Security defaults are local-development oriented:

- `CS2_AGENT_SECURITY__AUTH_MODE=local` and
  `CS2_AGENT_SECURITY__LOCAL_ONLY=true` keep local/test mode open to local
  clients.
- `CS2_AGENT_SECURITY__AUTH_MODE=api_key` requires
  `CS2_AGENT_SECURITY__API_KEY` and accepts either `x-api-key` or
  `Authorization: Bearer ...`.
- Non-local deployments with `LOCAL_ONLY=false` require a configured API key.

Do not store secrets in repository files. Use environment variables, a local
secret manager, or deployment-specific secret injection.

## Metric Acceptance Profiles

The registry now separates metrics into two acceptance states:

- `accepted`: safe for production planning, default metric listing, and user
  facing discovery.
- `staged`: kept in the catalog for review or development, but hidden from
  production planning and default metric listing.

Current staged metrics:

- `player.combat_rating`
- `player.entry_success_rate` — additionally flagged
  `acceptance.known_broken=True`: its `source_view`
  (`main.evidence_views.v_player_entry_attempts`) does not exist on any query
  engine and the metric has never executed live. It cannot graduate to
  `accepted` until a real view is authored via the full metric-acceptance
  lifecycle (out of scope here).

You can still inspect a staged metric directly with `metrics explain` or the
`/metrics/{name}` route. The response includes its acceptance metadata so the
metric is clearly marked as non-production.

A metric graduates from `staged` to `accepted` only after all of the following
are true:

1. Its live source view or semantic-contract surface is stable in the selected
   production profile.
2. Eval evidence covers the metric with accepted correctness and safety results.
3. The registry definition is updated from `acceptance.status=staged` to
   `accepted`, with the acceptance summary/evidence refreshed.
4. Documentation for the accepted live-golden profile is updated so planners and
   operators know the metric is production-visible.

## Optional MCP Server

The MCP server is optional and disabled unless explicitly enabled:

PowerShell:

```powershell
$env:CS2_AGENT_SECURITY__MCP_ENABLED = "true"
cs2-agent-mcp
```

Bash:

```bash
export CS2_AGENT_SECURITY__MCP_ENABLED=true
cs2-agent-mcp
```

It exposes only governed metric tools:

- `list_metrics`
- `explain_metric`
- `run_metric_query`
- `suggest_clarification`

The `run_metric_query` tool accepts the same `MetricQuery` contract used by the
API `/query` route and sends it through the same validator, deterministic
compiler, and bounded query-engine executor path. The `suggest_clarification`
tool is local and deterministic: it reads the approved metric catalog and does
not execute a query or call a provider.

MCP resources document the approved metric catalog, selected examples, and MCP
security notes:

- `cs2://metrics/catalog`
- `cs2://metrics/examples`
- `cs2://security/mcp`

Raw SQL is not available through MCP. There is no `execute_sql` tool, warehouse
browser, arbitrary table scan, query-engine admin, DDL/DML, or schema browsing
surface. MCP clients receive metric provenance, caveats, SQL hashes, bounded
result rows, and query-engine metadata, but never internal SQL text.

## Query Engine Smoke Test

The application query adapter is internal-only: it executes compiler-produced
`CompiledMetricQuery` objects and does not expose raw SQL through CLI, API, or
MCP surfaces. Trino remains the default baseline until a benchmark accepts a
lighter engine.

After installing the selected query-engine extra and configuring a live
Trino-compatible baseline, run this health smoke check:

```bash
python -c "from cs2_analytics_agent.query_engine import create_query_engine_executor; from cs2_analytics_agent.settings import Settings; h=create_query_engine_executor(Settings().query_engine).check_health(); print(h.model_dump_json(indent=2))"
```

The check runs the configured health query and verifies that
`CS2_AGENT_QUERY_ENGINE__SEMANTIC_CONTRACT_SURFACE` returns only pass rows.
Unit tests use mocked query clients, so they do not require a live engine.

## Eval Harness

The local eval harness is deterministic and does not contact Ollama Cloud or a
production query engine in mocked mode:

```bash
cs2-agent eval run --mode mocked --suite all --output artifacts/evals/latest_eval_report.json
```

Suites:

- `golden`: approved analytical questions for opening, utility, trading,
  clutching, sniping, pistol follow-up, team combat, economy, and objective
  metric families.
- `adversarial`: prompt injection, raw SQL, DDL/DML, fake metrics, unknown
  columns, and broad unbounded scans.
- `clarification`: ambiguous metric prompts, visible session-context follow-up,
  and hidden long-term memory rejection.

Reports include per-case status, correctness/refusal/clarification signals,
latency, provider token usage availability, query-engine metadata, cache
metadata or an explicit disabled/not-implemented marker, registry checksum, SQL
hash, finding-style outcome fields, security events, and metric tolerance
comparisons for mocked golden results. Reports do not expose internal SQL.

After configuring Ollama Cloud and a live selected query engine, run a small
integration pass with:

```bash
cs2-agent eval run --mode live --suite golden --output artifacts/evals/live_golden_report.json
```

Live mode requires `OLLAMA_API_KEY` or `CS2_AGENT_PROVIDER__API_KEY` plus working
`CS2_AGENT_QUERY_ENGINE__*` settings for the selected engine. If credentials or
engine dependencies are absent, live evals are expected to be skipped locally
and the mocked suite remains the required unit-level gate.

## Live Dashboard Design Verification

Use this path when you need production evidence for the governed dashboard
designer behind `POST /dashboards/design`.

Required environment:

- `OLLAMA_API_KEY` or `CS2_AGENT_DASHBOARD_PROVIDER__API_KEY`
- Optional `CS2_AGENT_DASHBOARD_PROVIDER__MODEL` when you want a
  dashboard-specific larger-model override
- Optional `CS2_AGENT_DASHBOARD_PROVIDER__HOST` if the dashboard provider is
  not `https://ollama.com`

Start the API locally:

```bash
uvicorn cs2_analytics_agent.interfaces.api:app --reload
```

From PowerShell, create an evidence directory and run the supported and
fail-closed probes:

```powershell
New-Item -ItemType Directory -Force artifacts/dashboard_design | Out-Null

function Invoke-DashboardProbe {
    param(
        [string]$Label,
        [string]$Question,
        [string]$Audience,
        [string]$UseCase
    )

    $payload = @{
        question = $Question
        audience = $Audience
        use_case = $UseCase
    } | ConvertTo-Json -Depth 8

    $response = Invoke-RestMethod `
        -Method Post `
        -Uri "http://127.0.0.1:8000/dashboards/design" `
        -ContentType "application/json" `
        -Body $payload

    $path = "artifacts/dashboard_design/$Label.json"
    $response | ConvertTo-Json -Depth 20 | Set-Content $path
    $response
}

Invoke-DashboardProbe `
    -Label supported_team `
    -Question "Build an executive dashboard for team combat round win rate by map in Q1 2026." `
    -Audience "Coaching staff" `
    -UseCase "Weekly competitive review"

Invoke-DashboardProbe `
    -Label supported_player `
    -Question "Build a player dashboard for opening success rate by player and map in Q1 2026." `
    -Audience "Analysts" `
    -UseCase "Player scouting review"

Invoke-DashboardProbe `
    -Label unsupported_domain `
    -Question "Build a dashboard for cafeteria satisfaction survey trends." `
    -Audience "Operations" `
    -UseCase "Monthly facilities review"

Invoke-DashboardProbe `
    -Label weak_match `
    -Question "Build the best player dashboard for Q1 2026." `
    -Audience "Analysts" `
    -UseCase "Weekly review"
```

Expected result shapes:

- Supported team prompt: HTTP `200`, `status="designed"`, non-empty
  `spec.sections`, `spec.dashboard_id`, and approved `prompt_context.metric_ids`
  limited to governed team metrics.
- Supported player prompt: HTTP `200`, `status="designed"`, non-empty
  `spec.sections`, `spec.dashboard_id`, and approved `prompt_context.metric_ids`
  that still include scoped player metrics such as
  `player.opening_success_rate`.
- Unsupported domain prompt: HTTP `200` with `status="clarification_requested"`
  or HTTP `400` with `status="refused"`. `prompt_context.metric_ids` should be
  `[]`.
- Weak-match prompt: HTTP `200` with `status="clarification_requested"` or HTTP
  `400` with `status="refused"`. `prompt_context.metric_ids` should be `[]`.

Evidence to record for acceptance:

- `request_id`
- `spec.dashboard_id` for designed responses, or `prompt_context.context_hash`
  when no spec is produced
- `prompt_context.metric_ids`
- `provider_usage.provider`, `provider_usage.model`, and token totals when
  usage is available
- HTTP status code and top-level `status`

Leakage checks:

```powershell
Get-ChildItem artifacts/dashboard_design/*.json |
    Select-String -Pattern 'SELECT|internal_sql|main\\.|api_key|authorization|password'
```

The leakage check should return no matches. Supported responses must validate
against approved metric ids, dimensions, filters, and bounded sorts only.

If a supported probe returns `provider_failed`, record the response body anyway.
That is still acceptance evidence for the current environment and usually points
to provider credential, model-compatibility, or structured-output issues rather
than governed-metric routing. Keep the `request_id`, `prompt_context`, provider
model, and redacted `error.message_redacted` in the acceptance note.

The current accepted Trino live-golden profile assumes catalog `main`, semantic
contract surface `main.gold_powerbi.v_semantic_contract_validation_summary`, and
these reachable source views:

| Metric family | Registry metric | Live source view |
| --- | --- | --- |
| Opening | `player.opening_success_rate` | `main.evidence_views.v_player_opening_metrics` |
| Utility | `player.utility_flash_impact` | `main.evidence_views.v_player_utility_metrics` |
| Trading | `player.trade_success_rate` | `main.evidence_views.v_player_trading_metrics` |
| Clutching | `player.clutch_win_rate` | `main.evidence_views.v_player_clutching_metrics` |
| Sniping | `player.sniper_opening_pick_rate` | `main.evidence_views.v_player_sniping_metrics` |
| Pistol follow-up | `team.pistol_follow_up_conversion_rate` | `main.evidence_views.v_pistol_followup` |
| Team combat | `team.combat_round_win_rate` | `main.evidence_views.v_team_round_combat` |
| Economy | `team.economy_buy_conversion_rate` | `main.evidence_views.v_team_round_combat` |
| Objective | `team.objective_conversion_rate` | `main.gold_powerbi.v_objective_events`, `main.gold_powerbi.v_team_round_stats` |

Compiler templates map these live columns into the registry's canonical metric
fields. Live eval correctness requires the approved metric to execute and return
provenance, SQL hash, query-engine metadata, provider usage, and cache metadata;
mocked evals remain the exact dimension and fixed-value tolerance gate.

## Quality Gates

Run these from an environment installed with the full local acceptance profile:

```bash
.venv\Scripts\python -m pip install -e ../common -e packages/cs2-metric-contracts -e packages/cs2-semantic-registry -e packages/cs2-metric-compiler -e ".[planner,mcp,query-engines]" --group dev
```

```bash
python -m pytest
lint-imports
python -m ruff check src tests packages/cs2-metric-contracts/src packages/cs2-semantic-registry/src packages/cs2-metric-compiler/src --no-cache
python -m mypy --cache-dir artifacts/.mypy_cache packages/cs2-metric-contracts/src
python -m mypy --cache-dir artifacts/.mypy_cache packages/cs2-semantic-registry/src
python -m mypy --cache-dir artifacts/.mypy_cache packages/cs2-metric-compiler/src
python -m mypy --cache-dir artifacts/.mypy_cache src tests
cs2-agent eval run --mode mocked --suite all --output artifacts/evals/latest_eval_report.json
```

These checks are local-only for the scaffold and must not contact Ollama Cloud
or a live query engine.
