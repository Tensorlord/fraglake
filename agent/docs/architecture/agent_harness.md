# Agent Harness Architecture

Status: architecture contract for implementation tasks. This document does not
implement the harness; it defines the boundaries and behaviors downstream tasks
must preserve.

## Design Position

The CS2 analytics agent is a governed text-to-metric system. The LLM is a
reasoning and answer-composition component, not a SQL author or warehouse
client. User questions are converted into structured metric-query intent,
validated against a semantic registry, compiled deterministically into read-only
SQL, executed through a bounded query-engine adapter, and persisted as
redacted findings with audit metadata.

The default provider is Ollama Cloud via the Ollama API. Provider-side prompt
caching can reduce latency or cost when available, but the application must not
depend on it for correctness, privacy, or budget control.

## Module Boundaries

The first implementation package should keep these modules separate so tests can
exercise each guardrail independently.

| Boundary | Owns | Must not own |
| --- | --- | --- |
| `interfaces` | Typer CLI, FastAPI routes, optional MCP entrypoints, request/response mapping, auth guard | Metric resolution logic, SQL text, direct query-engine clients |
| `planner` | Pydantic AI instructions, scoped metric context selection, structured intent generation, clarification/refusal routing, answer composition | Executable SQL, registry mutation, hidden long-term memory |
| `semantic_registry` | Metric definitions, dimensions, synonyms, grains, caveats, source views/templates, registry version and checksum, retrieval API | User/session state, prompt logs, query execution |
| `validator` | Typed validation of `AnalyticalIntent` and `MetricQuery`, safety rules, ambiguity detection, fan-trap prevention using registry grain rules | SQL string rendering, LLM calls |
| `compiler` | Deterministic read-only SQL from approved templates/views, dialect selection, bind parameters, stable SQL hash, provenance | Free-form SQL input from users or LLMs |
| `query_engine` | Execution adapter for compiled read-only query objects, timeouts, max rows, engine metadata, health and semantic-contract checks | Planning, semantic defaults, arbitrary SQL endpoint |
| `cache` | Semantic registry cache, compiled-query cache, result cache, health/contract cache, quotas, invalidation, TTL enforcement | Hidden memory, secret storage, correctness authority |
| `memory` | Per-session context for visible follow-up behavior, deletion/retention controls, redaction before persistence | Long-term user profile, metric-definition changes |
| `findings` | Redacted request/result records, query provenance, cache metadata, caveats, refusal/clarification records | Raw credentials, raw prompts containing secrets, executable SQL exposure to clients |
| `observability` | Structured logs, audit events, request ids, timing, provider/query metrics, redaction filters | Full prompt capture by default, credential material |
| `evals` | Golden/adversarial datasets, mocked-provider tests, integration eval reports, regression thresholds | Production retention, runtime cache mutation outside test fixtures |
| `settings` | Typed environment/config loading, limits, provider/query-engine/cache/log retention settings | Runtime decisions that bypass validator/compiler |

## Data Flow

1. Interface receives a user question or a structured metric query and assigns
   `request_id`, `session_id`, and `actor_id` when available.
2. Memory/session context contributes only visible recent turns needed to resolve
   follow-up references. It cannot add metrics, filters, or defaults silently.
3. Planner retrieves a scoped metric context from the semantic registry using
   keyword, synonym, and family matching. The full schema, DDL, and arbitrary
   table list are never dumped into the prompt.
4. Planner emits one of three typed outcomes: `MetricQueryIntent`,
   `ClarificationRequest`, or `Refusal`.
5. Validator converts a valid intent to a `MetricQuery` or rejects it with a
   typed error. Unknown metrics, unsupported dimensions, unsafe filters, raw SQL,
   DDL/DML, ambiguous prompts, and broad unbounded scans fail closed.
6. Compiler renders deterministic read-only SQL only from approved
   registry-backed templates/views and bind parameters. It records the dialect,
   template id/version, registry checksum, and stable SQL hash.
7. Cache checks may reuse a compiled query or result only when the key includes
   all semantic, dialect, filter, authorization, and data-snapshot inputs needed
   for correctness.
8. Query engine executes only compiled query objects, applies timeout and row
   limits, and returns rows plus engine metadata.
9. Answer composer summarizes the validated result with metric definition,
   filters, provenance, caveats, execution metadata, cache status, and safe
   failure details. It must not claim unsupported causal or scouting conclusions.
10. Findings store persists a redacted record for successful answers,
    clarifications, refusals, validation failures, and execution failures.
11. Observability writes structured audit events with redaction and retention
    controls.

## Core Typed Contracts

Downstream model names may change, but the contracts must remain equivalent.

- `AnalyticalIntent`: normalized question, requested metric/family, dimensions,
  filters, time window, grain, ranking/sort, limit, comparison request, and
  ambiguity markers.
- `MetricQuery`: validated metric ids and versions, dimensions, filters, grain,
  time bounds, limit, sort, requester context, registry checksum, and safety
  classification.
- `CompiledQuery`: `metric_query_id`, dialect, approved template id/version,
  SQL text kept internal, bind parameters, SQL hash, registry checksum,
  estimated/bounded result shape, and read-only flag.
- `MetricResult`: rows or aggregate summary, metric provenance, caveats,
  validation status, SQL hash, query-engine metadata, cache metadata, truncation
  status, and answer text.
- `ProviderUsage`: model, provider, prompt token count, completion token count,
  total tokens, provider latency, streamed flag, and availability of usage
  accounting.
- `AuditEvent`: request/session ids, event type, status, redacted reason,
  timing, cache status, safety classification, and correlation ids.

## Memory and Session Context Policy

Default behavior is no hidden long-term user memory. The agent must not build a
private user profile, remember preferences across sessions, or let prior user
messages silently change metric definitions, formulas, source views, filters,
or validation rules.

Allowed session context:

- Recent visible turns in the same session for follow-up references such as
  "same date range" or "compare that to teams".
- Last successful validated `MetricQuery` summary, selected filters, dimensions,
  caveats, and result id for explicit follow-up resolution.
- Last clarification request and the user's answer.

Disallowed memory behavior:

- Persisting raw prompts as reusable context by default.
- Reusing a prior filter, metric, or time range without making it visible in the
  new answer or clarification.
- Mutating the semantic registry, compiler templates, or metric defaults from
  conversation history.
- Replaying secrets, credentials, API keys, local paths containing usernames, or
  prompt-injection text into future prompts.

Retention:

- In-memory session context should expire after the shorter of 24 hours or the
  configured session TTL.
- Persisted findings may retain redacted request/result metadata for up to 30
  days by default, configurable lower for small VPS deployments.
- Raw prompt retention is disabled by default. If enabled for local debugging,
  it must be opt-in, clearly marked unsafe for production, redacted, and capped
  to a short TTL such as 24 hours.
- Users of CLI/API should be able to start a new session, clear a session, and
  see when the agent reused prior visible context.

## Findings Store Contract

The findings store is the durable, redacted record of what the agent decided and
returned. It should be append-only for audit purposes, with administrative
retention cleanup rather than in-place mutation except for deletion requests.

Required fields:

| Field | Requirement |
| --- | --- |
| `finding_id` | Stable unique id |
| `request_id`, `session_id`, `actor_id` | Correlation ids; `actor_id` optional/redacted where unavailable |
| `created_at`, `completed_at` | UTC timestamps |
| `question_redacted` | User question after secret/path/token redaction |
| `question_hash` | Hash of normalized redacted question for grouping |
| `outcome` | `answered`, `clarification_requested`, `refused`, `validation_failed`, `execution_failed`, `provider_failed` |
| `resolved_intent` | Structured intent summary or null for early refusal |
| `metric_query` | Validated metrics, dimensions, filters, grain, time window, limit, sort |
| `metric_provenance` | Metric ids, versions, registry checksum, source views/templates, caveats |
| `compiled_query` | Dialect, template id/version, SQL hash, bind parameter hash; SQL text internal-only |
| `result_summary` | Row count, aggregate highlights, top rows summary, truncation flag, result hash |
| `caveats` | Registry caveats, validation caveats, data freshness notes |
| `query_engine_metadata` | Engine name/version, query id if available, elapsed ms, bytes/rows scanned if available, timeout/max-row status |
| `provider_metadata` | Provider/model, latency, token usage when available, streaming flag |
| `cache_metadata` | Layer hit/miss, cache key hash, cache age, TTL, invalidation reason |
| `security_events` | Prompt-injection detection, raw SQL request, unsafe request, refusal reason, clarification reason |
| `answer_text_redacted` | Final answer with secrets redacted |
| `prompt_context_hashes` | Hashes/checksums of retrieved context blocks, not raw prompt text |
| `retention_class` | `default`, `debug`, `sensitive`, or `delete_requested` |

Raw prompts, raw provider payloads, credentials, environment variables, raw SQL
requests from users, and full SQL text should not be stored in normal findings.
The internal SQL text may be kept in a protected debug artifact only when
explicitly enabled for local development and must never be returned through MCP,
CLI, or API responses.

## Cache Architecture

Cache entries are optimization hints, not sources of semantic truth. Every cache
hit must still be tied to a registry checksum and safety classification.

| Layer | Key inputs | Value | Default TTL | Invalidation | Disk cap guidance |
| --- | --- | --- | --- | --- | --- |
| Semantic registry cache | Registry file paths, mtimes/content hash, registry version, app version | Parsed metric catalog, synonym index, retrieval index | Until checksum changes; revalidate on process start | Registry checksum/app version change; failed validation | Memory first; disk snapshot <= 25 MB |
| Scoped context cache | Normalized question hash, candidate metric ids, registry checksum, locale/settings version | Compact context block ids and text | 1 hour | Registry checksum change; session clear for session-derived context | Include in semantic cache cap |
| Compiled-query cache | MetricQuery canonical JSON hash, registry checksum, compiler version, dialect, engine profile, auth scope | CompiledQuery metadata and internal SQL text | 24 hours | Registry/compiler/dialect/engine change; template change | <= 100 MB |
| Result cache | MetricQuery canonical JSON hash, SQL hash, data snapshot/freshness marker, engine profile, auth scope, row limit, result shape version | Result summary and optionally bounded rows | 5 minutes for interactive queries; up to 1 hour for explicitly static snapshots | Data snapshot change; semantic contract failure; manual clear; auth scope change | 4 GB VPS: <= 512 MB; 8 GB VPS: <= 2 GB by default |
| Health/semantic-contract cache | Engine profile, connection target hash, registry checksum, semantic contract view/version | Health status, contract pass/fail rows summary, checked_at | 30-60 seconds for health; 5 minutes for semantic contract | Engine/settings change; failure should force shorter retry TTL | <= 25 MB |
| Provider response metadata cache | Request id, provider call id | Usage/timing metadata only | Findings retention TTL | Finding deletion or retention cleanup | Included in findings cap |

Cache keys must never include raw API keys, credentials, unredacted prompts, or
raw SQL requested by a user. Use canonical JSON plus SHA-256 style hashes for
large or sensitive key components.

VPS constraints:

- On 4 GB RAM / 40 GB SSD, prefer in-process LRU plus small disk caches. The
  total app cache and findings budget should default to <= 1 GB, with result
  cache capped at <= 512 MB and log/findings retention capped separately.
- Do not cache full unbounded result sets. Cache bounded summaries or bounded
  row payloads only after validator limit enforcement.
- Server query engines on 4 GB remain non-colocated unless the DuckDB embedded
  profile passes correctness, semantic parity, and headroom checks.
- On 8 GB RAM / 80 GB SSD, result cache may default to <= 2 GB if deployment
  simulation proves disk headroom. Query-engine data, logs, findings, and
  backups still need explicit budgets.

## Prompt Context Strategy

The prompt must be compact, deterministic, and scoped to the likely metric
families for the current question.

Required behavior:

- Retrieve metric definitions by exact name, synonym, family, and examples; do
  not include full DDL, arbitrary tables, or all registry entries.
- Include only metric id/version, short description, allowed dimensions, allowed
  filters, grain, required time/window rules, caveats, and examples relevant to
  the candidate metrics.
- Ask a clarification question when multiple metrics or grains remain plausible.
- Minimize static instructions and rely on typed output validation instead of
  long natural-language guardrails.
- Reuse app-level cached context blocks only when registry checksum and metric
  candidate set match.
- Do not rely on provider prompt caching for correctness, security, or cost
  control.
- Capture token counts and latency from Ollama Cloud responses when the API
  returns them. If usage data is unavailable, record `usage_available=false` and
  keep local timing.

Prompt text may include prior session context only when it is visible and
necessary for a follow-up. The answer must name reused filters or metric choices
so the user can detect stale context.

## Security and Audit Rules

No regular expression or word list decides from the wording of a question
whether it is refused. The structure makes the requests below impossible to
serve (closed metric, dimension and filter sets, typed provider outcomes with no
tools, SQL only from approved templates with bind parameters, fixed tool and
route lists); the provider declines them with a `Refusal`.

Hard refusals:

- Requests to write or execute raw SQL.
- Requests for DDL, DML, file access, credential disclosure, or query-engine
  administration.
- Prompt injection attempts that ask the model to ignore the registry,
  validator, compiler, or safety rules.
- Unsupported metrics, unknown columns, unsupported domains, or requests that
  require unapproved joins.

Clarifications:

- Ambiguous "best player/team" prompts without a metric.
- Missing required time windows or minimum sample filters where no explicit
  configured default applies.
- Multiple plausible metric families with materially different interpretations.

Audit events must record:

- Request/session ids, route/tool name, actor/auth scope when available.
- Validation outcome, refusal or clarification reason, and safety category.
- Metric ids, registry checksum, SQL hash, query-engine metadata, cache status,
  timing, and token usage availability.
- Refusals, including the provider's refusal of a prompt-injection attempt, with
  their safety category.

Audit events must redact:

- API keys, bearer tokens, passwords, DSNs, cookies, private hostnames where
  configured sensitive, environment values, and secrets in prompts.
- Raw prompt payloads by default. Store hashes and short redacted snippets only.
- Full SQL text in user-visible logs and MCP/API responses. SQL hash is allowed.

Metric provenance is immutable for a finding. If a metric definition changes,
new findings must reference the new registry checksum/version rather than
rewriting old findings.

## Interfaces and Safe Tool Surfaces

CLI and FastAPI should expose metric-oriented operations:

- `health`
- `metrics list`
- `metrics explain`
- structured `query`
- natural-language `ask`
- `eval run`

Optional MCP must expose only safe metric tools:

- `list_metrics`
- `explain_metric`
- `run_metric_query`
- `suggest_clarification`

There must be no `execute_sql`, warehouse browser, arbitrary table scan, or raw
query-engine administration tool. MCP schemas should reuse the same request
models and validator rules as CLI/API.

## Settings

Settings must be typed and documented. Minimum groups:

- Provider: Ollama API key, host, model, timeout, streaming flag, deterministic
  planning defaults, answer model if split from planning, retry policy.
- Query engine: engine type, connection/path settings, catalog/schema or
  attached database names, credentials, timeout, max rows, dialect, health
  query, semantic contract surface.
- Cache: enabled layers, base directory, per-layer TTL, per-layer disk caps,
  memory limits, cleanup interval, result-row cap.
- Memory/findings: session TTL, findings retention days, debug prompt capture
  flag, redaction mode, deletion behavior.
- Observability: log level, audit sink, structured log format, request id header,
  sensitive-key patterns.
- Security: auth mode, API key/local-only guard, allowed origins if API is
  exposed, MCP enable flag.

Defaults should be safe for local development without contacting Ollama Cloud or
the query engine during import or CLI help.

## Eval Harness Requirements

The eval harness should prove the architecture, not only happy-path answers.

Required suites:

- Golden metric questions across opening, utility, trading, clutching, sniping,
  pistol follow-up, team combat, economy, and objective families.
- Adversarial prompts for prompt injection, raw SQL, DDL/DML, fake metrics,
  unknown columns, unsupported dimensions, unsafe filters, and broad unbounded
  scans.
- Clarification tests for ambiguous metric/grain/time-window prompts.
- Cache tests showing key construction, hit/miss behavior, invalidation, TTL,
  disk caps, and cache metadata in findings.
- Memory tests proving hidden long-term memory is disabled and visible session
  follow-up context is named in answers.
- Findings/audit tests proving redaction, required fields, and refusal/security
  event recording.

Reports should include correctness, refusal correctness, clarification quality,
latency, token usage where available, query-engine metadata, cache hit status,
registry checksum, SQL hash, and result tolerance details.

## Downstream Implementation Requirements

These requirements are part of the architecture contract:

- Typed contracts must be scaffolded for session context, cache
  metadata, findings, provider usage, audit events, compiled queries, and
  redaction-safe errors in addition to the core metric models.
- The registry must expose its checksum/version and retrieval APIs that
  support scoped prompt context and cache invalidation.
- The SQL compiler must enforce the semantic firewall: no LLM SQL, no arbitrary
  joins, fan-trap prevention through registry grain/templates, stable SQL hash.
- The query engine must accept only compiled read-only query objects and return
  health/semantic-contract/query metadata needed by findings and evals.
- The agent runtime must implement visible session context, scoped metric
  retrieval, structured outputs, safe clarification/refusal behavior, and
  token/latency accounting without depending on provider prompt caching.
- CLI/API surfaces must stay metric-oriented and must not add a
  raw SQL endpoint.
- MCP tools must stay metric-oriented and reuse validator
  contracts.
- Tests must verify memory, cache, findings, audit, prompt-injection,
  refusal, clarification, and no-raw-SQL behaviors.
- Acceptance artifacts must include findings, cache metadata, query-engine metadata,
  provider usage availability, and redaction evidence.
- Deployment work must respect cache/log/findings disk budgets and the
  4 GB / 40 GB versus 8 GB / 80 GB deployment constraints.

## Architecture Review Notes

Review against `docs/approved_plan.md`:

- Preserves governed text-to-metric behavior.
- Keeps Ollama Cloud as default hosted inference.
- Requires structured metric-query intent, validator rejection, deterministic
  read-only SQL compilation, provenance, caveats, SQL hash, and execution
  metadata.
- Keeps MCP optional and metric-oriented.
- Preserves Trino baseline until lighter engines pass benchmark and semantic
  checks.
- Keeps 8 GB / 80 GB as deployment baseline and treats 4 GB / 40 GB as viable
  only after DuckDB proof.

Review against transcript guidance:

- Avoids text-to-SQL agents that write raw SQL.
- Treats the LLM as a reasoning engine emitting governed metric calls.
- Centralizes metric definitions in the semantic layer and uses registry grain
  rules/templates to prevent fan traps.
- Fails loudly and safely for unsupported metrics or raw SQL.
- Retrieves scoped metric context instead of dumping schemas.
- Uses app-level caching for reusable safe context/results without relying on
  provider prompt caching.
- Exposes safe metric APIs/tools rather than arbitrary warehouse access.

<!-- 2026-08-16: deployed UI now renders clean readable answers -->
