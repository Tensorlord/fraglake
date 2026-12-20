# Approved Plan: CS2 Gold Analytics Agent

## Epic Brief

Build a governed text-to-metric analytics agent for CS2 demo-derived gold data. The system must answer analytical questions using approved metrics, dimensions, filters, and deterministic SQL compilation. The LLM must not directly execute arbitrary SQL.

## End-State Contract

- A user can ask analytical questions through CLI and API.
- The agent retrieves only relevant metric definitions from a lightweight registry.
- Ollama Cloud is the default hosted LLM provider.
- The LLM emits structured metric-query intent, not SQL.
- A validator rejects unknown metrics, unsupported dimensions, unsafe filters, broad result sets, and ambiguous prompts.
- A deterministic compiler renders read-only SQL against approved query-engine views/templates.
- Results include metric provenance, caveats, validation status, SQL hash, execution metadata, and concise analytical answer text.
- Optional MCP exposes only safe metric-oriented tools: list metrics, explain metric, run metric query, and request clarification.
- The repo includes deployment assets for a gold-only query runtime on a VPS.
- Trino remains the current baseline query engine until a lighter engine is benchmarked and accepted.
- The deployment plan assumes 8 GB RAM / 80 GB SSD for agent + server query engine + required metadata/storage services.
- 4 GB RAM / 40 GB SSD becomes a candidate only if the DuckDB embedded profile passes the same correctness and load checks.

## Demo Script

1. Run `cs2-agent health` and confirm registry, query engine, Ollama Cloud configuration, and semantic contract checks pass.
2. Run `cs2-agent metrics list` and inspect player opening, utility, trading, clutching, sniping, pistol follow-up, team combat, economy, and objective metric families.
3. Ask: `Who had the best opening success rate since 2026-03-01 with at least 100 rounds?`
4. Confirm the answer cites the approved opening metric definition and minimum-rounds filter.
5. Ask an ambiguous prompt such as `Who is the best player?` and confirm the agent asks for a metric or uses only an explicitly configured default.
6. Ask for raw SQL or an unsupported metric and confirm the agent refuses safely.
7. Run the eval suite and confirm golden/adversarial tests pass.
8. Run VPS simulation/load tests and confirm 8 GB / 80 GB is viable while 4 GB / 40 GB is marked agent-only or non-colocated.

## Known Data Context

- `main.gold` contains 13 gold tables over parsed pro CS2 demos.
- Existing curated surfaces include `main.evidence_views` and `main.gold_powerbi`.
- Current observed `main.gold` row count is about 4.19 million rows.
- Current observed `main.gold` date range is `2026-01-24` through `2026-03-16`.
- Current observed gold Delta folders are about 453 MB; the full local lake is about 60 GB.
- A representative role-metric Trino query pushed Trino to about 4.0 GiB RSS locally, which makes lighter query-engine evaluation worthwhile.

## Quality Gates

- Unit tests for registry parsing, query validation, SQL compilation, and answer formatting.
- Integration tests against the selected query engine for each v1 metric family.
- Golden analytical questions with expected SQL/result tolerances.
- Adversarial tests for prompt injection, DDL/DML, raw SQL requests, fake metrics, unknown columns, and broad unbounded scans.
- Semantic contract gate: `main.gold_powerbi.v_semantic_contract_validation_summary` must be all `pass`.
- Load simulation reports for 4 GB / 40 GB and 8 GB / 80 GB VPS profiles.

## Defaults

- Framework: Python 3.12, FastAPI, Typer, Pydantic AI.
- Inference provider: Ollama Cloud via Ollama API credentials.
- LLM serving mode: hosted inference; no local LLM or vLLM on the VPS by default.
- Semantic layer: lightweight registry in YAML/code.
- Data retrieval: query-engine adapter. Trino is the baseline; DuckDB and ClickHouse are explicit lightweight candidates to benchmark.
- MCP: optional safe tool interface, not the primary query engine.

## Query Engine Evaluation

Trino is proven against the current local lake, but it is memory-heavy for a small VPS. Before finalizing the VPS runtime, benchmark these options:

- DuckDB embedded: strongest lightweight candidate for gold-only analytics. It can read Delta tables through its `delta` extension and S3-compatible storage through `httpfs`, removing the need for a Trino daemon and Hive metastore. Its Delta support is still treated as experimental, so it must pass correctness checks before replacing Trino.
- ClickHouse: useful if we ingest or map the gold layer into a server optimized for repeated analytical queries. It has Delta Lake table-function/table-engine support, but remains a separate database service.
- Keep Trino if DuckDB or ClickHouse cannot preserve the current views, SQL semantics, or acceptable latency with the gold layer.

Acceptance rule: replace Trino only if the candidate passes the same metric integration tests, semantic contract checks, and VPS load simulation with lower memory pressure.
