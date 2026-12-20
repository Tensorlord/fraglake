# The analytics agent

The platform turns parsed CS2 demos into bronze, silver and gold tables (see [ingestion](./ingestion.md) and [data lakehouse](./data-lakehouse.md)). [`agent/`](../../agent/README.md) puts a language model on top of that data and answers questions such as "Who had the best opening success rate since March?" The risk it is built around is that a model says something the data does not support. The constraint: the model fills a typed *intent* and never writes SQL. A registry, a validator and a deterministic compiler sit between the model and the warehouse.

The agent is a deployed, tested service.

---

## What it does

It answers analytical questions over gold data in natural language, through a CLI, an HTTP API with a small web chat, and an optional MCP server. Every answer carries the approved metric definition it used, the filters applied, caveats, a SQL hash, the registry checksum, cache status and engine metadata. Other outcomes are first-class and typed: a **clarification request** ("best by which metric?"), a **refusal**, or a validation, execution or provider failure.

It also has a second tool that designs dashboards. It produces a validated specification (KPI, table, bar, line and comparison widgets) made only of approved metric queries, and a preview endpoint that re-validates and runs each widget through the same path.

## Request flow

```mermaid
flowchart TD
    q["Question<br/>(CLI / API / MCP / chat UI)"] --> adm["Admission checks<br/>auth, rate limit, size bounds,<br/>hostile-input detection"]
    adm --> ctx["Scoped context<br/>top-N matching metrics<br/>from the registry"]
    ctx --> llm["Planner LLM<br/>structured output"]
    llm -->|"MetricQueryIntent"| val["Validator"]
    llm -->|"ClarificationRequest / Refusal"| out
    val -->|"rejected: one repair attempt<br/>with the redacted error"| llm
    val --> comp["Compiler<br/>approved template + bind parameters"]
    comp --> exec["Query engine adapter<br/>read-only, timeout, row cap"]
    exec --> compose["Answer composer<br/>template (default) or grounded LLM"]
    compose --> out["Governed response<br/>+ audit event"]
```

Points worth noting in the flow:

- **Scoped context.** The prompt contains only the handful of registry entries that match the question by keyword, synonym and family, never the schema or a table list. The size limits come from configuration.
- **Three typed outcomes.** The planner must return one of `MetricQueryIntent`, `ClarificationRequest` or `Refusal`. Free-form output that does not parse fails validation.
- **Bounded repair.** If the validator, compiler or registry rejects an intent, the planner is called once more with the previous intent and a redacted error. There is no third attempt. This is what makes a smaller, cheaper model workable.
- **Ground-truthed answer text.** The default answer composer is deterministic templating. An optional "grounded LLM" composer rewrites the answer with a second model but must pass a numeric grounding check (every number in the prose must occur in the result payload) or it falls back to the template.
- **Providers.** The planner uses an OpenAI-compatible endpoint through Pydantic AI, with temperature 0, bounded retries with jitter, a wall-clock retry budget and a circuit breaker so a provider outage degrades to a typed error rather than a slow hang. The default hosted provider is Ollama Cloud with the `gpt-oss:120b` model; the dashboard tool has its own provider settings and optionally a separate answer model.

## The semantic registry

The registry is the "approved vocabulary". It is a YAML catalog of 36 metrics (25 accepted, 11 staged) over two semantic models:

- **Serving-view metrics** (opening, entry, trading, clutching, sniping, utility, pistol follow-up, team combat, economy, objective) each point at a curated source view and carry dimensions, filters, grain, default filters such as a minimum-rounds floor, synonyms, caveats and example questions.
- **Composed metrics** (K/D, KAST, ADR, multikill rate, map win rate, and so on) are defined as measures and ratios over two grain-defined semantic models (`player_round` and `team_map`), so the compiler can combine them correctly instead of the catalog hand-writing SQL for each. Two reusable primitives exist: a last-N-periods window (form over the most recent maps) and dispersion (volatility, coefficient of variation).

The catalog lives in code-adjacent data, not in prompts, and is **pinned by a content checksum** (`registry.lock.json`). The agent image embeds the expected checksum and asserts at boot that the installed registry matches, so a stale or mismatched wheel set fails at startup rather than answering with the wrong definitions. Metric acceptance is a lifecycle: a metric is `staged` (hidden from production planning, CLI, API and MCP) until it has a stable source view, passing eval evidence, a registry definition and documentation.

## Package layering

The service ships as five wheels with a strict one-way dependency order:

```mermaid
flowchart BT
    L0["L0 cs-platform-common<br/>lake settings, DuckDB connection builder<br/>(shared with the whole platform)"]
    L1["L1 cs2-metric-contracts<br/>typed contracts"] --> L0
    L2["L2 cs2-semantic-registry<br/>metric catalog + checksum pin"] --> L1
    L3["L3 cs2-metric-compiler<br/>validator + SQL compiler + cache"] --> L2
    L4["L4 cs2-analytics-agent<br/>planner, engines, API, CLI, MCP, evals"] --> L3
```

Why split a single service into five distributions: the contracts and the registry are useful and testable without an LLM or a database, the compiler can be reasoned about as a pure function, and the dependency direction becomes mechanically enforced instead of conventional. Enforcement is two-layered: an `import-linter` layers contract (which also sees function-local imports) and a per-module test that compares the import multiset exactly. A cost of the split is documented honestly too: a push-style `configure_registry` call replaces the registry reading settings directly (that would be an upward import), and there is a written procedure for un-splitting if it ever stops paying off ([HOW_TO_UNSPLIT](../../agent/packages/HOW_TO_UNSPLIT.md)).

## Safety model and tool allow-list

Raw SQL is not accepted and not returned on any surface. The structure that guarantees this:

1. **Typed boundary.** The only executable input is a `MetricQuery`. The LLM's output is parsed into typed outcomes.
2. **Validation.** Unknown metrics or dimensions, unsupported filter operators, SQL fragments inside filter values, missing time windows and over-wide result limits are rejected.
3. **Deterministic compilation.** SQL is rendered only from registry-approved templates with bind parameters; the compiled object records dialect, template version, registry checksum and a stable SQL hash.
4. **Bounded execution.** The executor refuses anything not flagged read-only, wraps the statement in a row-limit subquery (default 1000 rows) and applies a timeout.
5. **Redacted output.** Errors are typed and redacted. Free text that leaves the system (refusals, clarification options, the text of a dashboard specification) goes through a sanitizer that strips hostile Unicode, code fences, markup and marker-punctuation runs, iterated to a fixpoint so removing one thing cannot reassemble another.

On top of the structure there are further layers, which are defense in depth rather than the guarantee:

- **Hostile-input detection** at admission. It works on character classes rather than meaning: non-ASCII, control/format/private-use code points, enclosed-alphanumeric and fullwidth look-alikes, and runs of injection-marker punctuation. A rejection returns a generic, information-free message and a generic HTTP status, so a probing caller learns nothing about why.
- **No wording filter.** No regular expression or word list screens a question, a dashboard's audience and use case, or the model's text for safety: the possible wordings cannot be listed, so such a check misses every phrasing it did not anticipate and refuses legitimate ones. A request the platform must not serve is stopped by structure. The model has no tools and returns only an intent, a clarification or a refusal; metrics, dimensions, filter fields, operators and sort fields come from closed sets; only SQL compiled from approved templates reaches the engine; and no surface has an administrative operation. Declining an off-topic or hostile question is the model's job, under its system prompt, and it is audited as a refusal.
- **Wording heuristics that remain.** Keyword matching and patterns still read the wording to retrieve candidate metrics, to scope a dashboard to player or team metrics, to spot an ambiguous "best" question and to parse dates. They are not a safety control, but they shape what the model is offered, so a phrasing they miss or misread can lead to a clarification, and on a dashboard to an unsupported-metric refusal.
- **Access control and cost control.** `local` or `api_key` authentication (production settings reject unauthenticated modes and weak keys), a per-identity fixed-window rate limiter against unbounded LLM consumption, and a bounded-concurrency semaphore on query execution.
- **No hidden memory.** The server keeps no session store. A caller may send recent visible turns (bounded in count and length), and the agent may not silently inherit a metric, filter or time range from them.

The **MCP surface** is an explicit allow-list: `list_metrics`, `explain_metric`, `run_metric_query` and `suggest_clarification`, plus read-only resources under a `cs2://` scheme. It is disabled unless explicitly enabled. `explain_metric` strips the internal formula template from its output. There is no SQL, schema-browser, DDL or DML tool, and adding one is a stated non-goal.

## How it reads gold data

The agent does not query raw gold tables ad hoc. Metrics point at curated source views (the `evidence_views` serving views, a semantic-contract surface, and two agent-specific views over player-round and team-map grain). In the deployed default profile, DuckDB reads the gold Delta tables directly from object storage (`httpfs` + `delta` extensions), and the views are replayed from a committed bootstrap manifest when a connection opens. A health check runs a "semantic contract" query so a view that has drifted from the registry's assumptions is caught operationally. The engine adapter supports Trino, DuckDB and ClickHouse dialects behind one interface.

**Engine decision.** Trino was the original baseline. A governed benchmark ran eight representative workloads against both engines: the pairing found six of seven paired workloads bit-for-bit identical, one within a documented one-ULP DECIMAL/DOUBLE difference (a `2.0` literal is DECIMAL in Trino and DOUBLE in DuckDB), and one unpaired because of a pre-existing bug in a Trino-side view, not a DuckDB defect ([evidence](../../agent/docs/reports/query_engine_evaluation.md) and the accepted-parity section it links). DuckDB became the Compose default because it removes the Trino and metastore hops and fits a small host; Trino remains as an explicit `--profile trino` rollback. One loose end is deliberate and documented: the Python settings default is still `trino` while the deployment default is DuckDB, and the two stay decoupled until a gated follow-up changes them together.

## Evaluation

- **Mocked eval suite**, a required local gate: 44 deterministic cases (24 golden, 17 adversarial, 3 clarification) run through the real planner, validator and compiler with a scripted provider and a fake executor. The report records per-case status, redacted prompt hash, SQL hash, registry checksum and architecture checks such as "no raw SQL exposed in any response". It needs no API key.
- **Live eval suite** against a real provider and engine, run manually.
- **Independent ground truth.** Golden expected answers were computed with hand-written SQL directly against the raw gold tables, *not* through the compiler, so the eval is not circular; ties at saturated rates mean row membership and values, not order, are the asserted truth (the golden ground-truth report is committed under `agent/docs/reports/`).
- **Contract tests** for things that are easy to break silently: prompt-file hashes, registry checksum pin, audit-event key set across surfaces, auth policy matrix, response sanitization, layer direction, API-surface fingerprints.

## Deployment and release

- **Image.** A multi-stage Dockerfile builds all five wheels from the same commit and installs them in a single `pip` invocation; the runtime stage is non-root. Compose runs the container with a read-only root filesystem, tmpfs scratch, all Linux capabilities dropped, `no-new-privileges`, a memory limit and a loopback-only default bind. Secrets come from an untracked env file; Compose refuses to start if a required variable is missing.
- **Versioning.** `MAJOR.MINOR` is the human-edited public API (for the registry, it is derived mechanically from the schema epoch), and `PATCH` is the commit count over the distribution's source tree. A generator rewrites versions and inter-package pins, and CI fails if the committed state is stale, in the manner of a lockfile check.
- **Gates.** An AST fingerprint of each package's public surface fails a PR that changes the API without a version bump; an in-container assertion checks the registry checksum; the publish script refuses to overwrite an existing wheel and aborts before uploading anything if any key collides.
- **Distribution.** Wheels and a static PEP 503 index are built by a manually triggered workflow and published to an index host by an operator script. Separately, a tagged release builds the image and pushes it to a container registry.

---

## Key design decisions

| Decision | Why |
| --- | --- |
| The LLM emits intent, never SQL | Removes the whole class of generated-SQL risks structurally. Security does not depend on out-of-distribution phrasing being caught by a filter. |
| Metrics defined once in a pinned registry | One definition shared by planner, validator, compiler, docs and evals; checksum pin makes drift a boot failure. |
| Staged vs accepted metrics | A metric is advertised to users only once it has evidence. |
| Typed clarification and refusal as outcomes | Ambiguity ("best player") is a normal result, not an error path. |
| One bounded repair attempt | Cheap self-correction for a smaller model, with a hard worst-case on cost and latency. |
| Five layered wheels, enforced direction | Testable pure layers, no upward imports, release of exactly the code that was tested. |
| DuckDB default, Trino rollback | Parity-tested, cheaper to run; rollback preserved instead of deleted. |
| Opaque rejection of hostile input | A probing caller learns nothing; screening layers sit on top of, not instead of, the typed boundary. |
| No keyword filter on questions | A list cannot enumerate phrasings; it fails open and refuses legitimate analytical questions. |

## Known limits

- The agent covers the accepted metric set only; staged metrics are intentionally unavailable, and one staged metric is flagged as known-broken because its source view does not exist.
- The hostile-input detector screens character classes, not meaning. The guarantee is the typed boundary.
- Every well-formed question reaches the model provider, so its cost is bounded by authentication, the rate limiter and the retry budget, and whatever a user types in a question is sent to the provider.
- The agent's findings-store design (redacted durable records of each request) is specified in the architecture contract, but the code today implements the audit-event stream and the retention settings, not a finished findings store.

## Further reading

- Agent: [README](../../agent/README.md), [harness architecture contract](../../agent/docs/architecture/agent_harness.md), [product overview](../../agent/docs/PRODUCT_OVERVIEW.md), [release pipeline](../../agent/docs/deployment/release_pipeline.md)
- Related components: [ingestion](./ingestion.md), [data lakehouse](./data-lakehouse.md), [machine learning](./machine-learning.md), [data model](../data-model.md), [development](../development.md), [deployment](../deployment.md)
