# Query Evidence Guide: Reading Governed Workload Evidence

This guide explains how to enable, read, and interpret the query-runtime evidence
fields produced by the governed analytics agent for metric queries.  Evidence is
the data needed to determine whether a query is efficient enough for production use.

## 1. Enabling Evidence Capture

Evidence capture is **disabled by default** so local and test profiles without a
live query engine are unaffected.  To enable it for a benchmark or production
profile set the environment variable:

```
CS2_AGENT_QUERY_ENGINE__EVIDENCE_CAPTURE_ENABLED=true
```

Optional tuning (defaults shown):

```
CS2_AGENT_QUERY_ENGINE__EXPLAIN_PLAN_MAX_CHARS=4096
```

`EXPLAIN_PLAN_MAX_CHARS` limits the stored EXPLAIN plan text.  Increase it only
when deep plan inspection is needed; the default 4096 chars is enough for
diagnostic purposes on typical Trino plans.

## 2. Evidence Fields in QueryEngineMetadata

After every governed metric query, `QueryEngineMetadata` carries these evidence
fields.  They appear in eval/benchmark artifacts under `query_engine_metadata`.

### Scan statistics

| Field | Type | Meaning |
|---|---|---|
| `rows_scanned` | `int \| null` | Rows read by the engine (Trino: `processedRows`). `null` = unavailable. |
| `bytes_scanned` | `int \| null` | Bytes read (Trino: `processedBytes`). `null` = unavailable. |
| `queued_ms` | `int \| null` | Time the query spent queued before execution (Trino: `elapsedTimeMillis - executionTimeMillis`). `null` = unavailable. |
| `scan_stats_available` | `bool \| null` | `true` = stats populated; `false` = attempted but engine did not provide them; `null` = evidence capture disabled (not attempted). |
| `scan_stats_unavailable_reason` | `str \| null` | Human-readable reason when `scan_stats_available` is `false`, e.g. `"engine does not expose a stats dict"`. Never set when stats are available. |

**Rule:** `null` always means "not measured" — never "zero rows scanned".  Do not
treat a null `rows_scanned` as evidence that a query did no work; it means the
engine did not report the value.

### EXPLAIN plan

| Field | Type | Meaning |
|---|---|---|
| `explain_plan` | `str \| null` | Truncated EXPLAIN plan text from the engine. `null` = unavailable or capture disabled. |
| `explain_available` | `bool \| null` | `true` = plan captured; `false` = unsupported or capture failed; `null` = capture disabled (not attempted). |
| `explain_unavailable_reason` | `str \| null` | Reason when `explain_available` is `false`, e.g. `"engine 'duckdb' does not support EXPLAIN"`. |

### Other timing fields

| Field | Type | Meaning |
|---|---|---|
| `elapsed_ms` | `int \| null` | Wall-clock time measured by the executor (Python-side `time.perf_counter`). Always populated on success. |

## 3. Per-Engine Capability Matrix

| Engine | `rows_scanned` / `bytes_scanned` | `queued_ms` | EXPLAIN |
|---|---|---|---|
| **Trino** | Yes — from `cursor.stats.processedRows` / `processedBytes` | Yes — `elapsedTimeMillis - executionTimeMillis` | Yes — `EXPLAIN <sql>` |
| **DuckDB** | No — `scan_stats_available=false` | No | No — `explain_available=false` |
| **ClickHouse** | No — `scan_stats_available=false` | No | No — `explain_available=false` |

Engines that do not expose a stat always record `scan_stats_unavailable_reason`
or `explain_unavailable_reason` so you can distinguish "engine limitation" from
"capture disabled".

## 4. Finding Evidence in Eval/Benchmark Artifacts

Eval run artifacts are written to `artifacts/evals/` by `write_eval_report`.
Each `EvalCaseReport` includes a `query_engine_metadata` object with all
evidence fields.  To inspect:

```bash
# Show scan stats for all answered cases
python -c "
import json, pathlib
report = json.loads(pathlib.Path('artifacts/evals/latest.json').read_text())
for case in report['cases']:
    md = case.get('query_engine_metadata') or {}
    if md.get('rows_scanned') is not None:
        print(case['case_id'], md)
"
```

## 5. Identifying Slow or Over-Scanning Queries

Use the following signals to flag queries for optimization follow-up:

- **`rows_scanned` >> `rows_returned`**: large scan-to-output ratio.  Candidate
  for filter pushdown, partition pruning, or index-equivalent view restructuring.
- **`bytes_scanned` > threshold**: high I/O cost per result row.  Investigate
  column projection and file format (ORC/Parquet vs row-oriented).
- **`queued_ms` >> `elapsed_ms`**: queries spend most of their time waiting in
  the engine queue rather than executing.  Signals concurrency pressure; consider
  query prioritization or resource-group tuning in Trino.
- **`explain_plan` contains `CrossJoin` or `FullScan`**: missing join condition or
  missing partition filter in the compiled SQL template.

**Important:** Evidence collection is the channel for identifying these issues.
Do NOT modify query templates or engine configuration based on this guide alone —
create a follow-up task scoped to query optimization. This guide covers the
evidence channel only.

## 6. Running an Evidence Probe (No Live Trino)

For local unit-level validation without a live Trino connection, run the evidence
tests directly:

```bash
python -m pytest tests/test_query_engine.py -k "scan_stats or explain" -v
```

This exercises:
- Scan stats populated from a fake Trino cursor with a `stats` dict.
- Scan stats `null` (never zero) for a fake DuckDB cursor with no `stats`.
- EXPLAIN plan captured for a Trino-like client.
- EXPLAIN unsupported marker for a DuckDB-like client.
- EXPLAIN failure does not fail the query (evidence-unavailable path).

For a real Trino EXPLAIN, once a live engine is available:

```
CS2_AGENT_QUERY_ENGINE__EVIDENCE_CAPTURE_ENABLED=true \
CS2_AGENT_QUERY_ENGINE__ENGINE=trino \
CS2_AGENT_QUERY_ENGINE__HOST=<host> \
python -c "
from cs2_analytics_agent.settings import QueryEngineSettings
from cs2_analytics_agent.query_engine import create_query_engine_executor
settings = QueryEngineSettings()
print('evidence_capture_enabled:', settings.evidence_capture_enabled)
"
```

(A full governed-query evidence probe requires a live Trino + gold views and is
documented in the benchmark runbook at `docs/benchmarks/`.)

## 7. Verifying EXPLAIN Against Live Trino (Deferred — Not Run in CI)

**Status: deferred. No live Trino available in the development environment. This section
documents the exact probe to run once a live engine is connected.**

After the fix, `_DbApiQueryClient.explain()` converts `:name` placeholders to `?`
qmarks via `_to_qmark_parameters` and forwards the ordered bind parameters to
`cursor.execute` — mirroring `execute()`. This means EXPLAIN should now produce a real
plan for parameterized governed queries against live Trino. To verify:

### 7.1 Confirm bind-parameter forwarding produces a plan

```bash
CS2_AGENT_QUERY_ENGINE__EVIDENCE_CAPTURE_ENABLED=true \
CS2_AGENT_QUERY_ENGINE__ENGINE=trino \
CS2_AGENT_QUERY_ENGINE__HOST=<trino-host> \
CS2_AGENT_QUERY_ENGINE__PORT=8080 \
CS2_AGENT_QUERY_ENGINE__CATALOG=main \
CS2_AGENT_QUERY_ENGINE__SCHEMA_NAME=gold \
CS2_AGENT_QUERY_ENGINE__USERNAME=cs2_agent_acceptance \
python -c "
from datetime import date
from cs2_metric_contracts.contracts import Dimension, MetricQuery, QueryDialect, TimeWindow
from cs2_metric_compiler.compiler import compile_metric_query
from cs2_analytics_agent.query_engine import create_query_engine_executor
from cs2_analytics_agent.settings import QueryEngineSettings
from cs2_semantic_registry import get_registry

registry = get_registry()
settings = QueryEngineSettings()
executor = create_query_engine_executor(settings)

query = MetricQuery(
    metric_ids=['player.opening_success_rate'],
    metric_versions={'player.opening_success_rate': '1'},
    dimensions=[Dimension(name='player')],
    time_window=TimeWindow(start=date(2026, 3, 1), end=date(2026, 3, 31)),
    grain='player_match',
    limit=10,
    registry_checksum=registry.checksum,
)
compiled = compile_metric_query(query, dialect=QueryDialect.TRINO)
result = executor.execute(compiled)
md = result.query_engine_metadata
print('explain_available:', md.explain_available)
print('explain_unavailable_reason:', md.explain_unavailable_reason)
if md.explain_plan:
    print('explain_plan (first 500 chars):')
    print(md.explain_plan[:500])
"
```

**Expected output (live Trino with gold views present):**

```
explain_available: True
explain_unavailable_reason: None
explain_plan (first 500 chars):
- Output[player, player_opening_success_rate] => [player:varchar, player_opening_success_rate:double]
    - Aggregate(FINAL)[player] => ...
        ...
```

If `explain_available` is `False` and `explain_unavailable_reason` contains an error
about unbound parameters or wrong parameter count, the fix did not take effect —
confirm you are running against the patched `query_engine.py` (check that `explain()`
calls `_to_qmark_parameters` before `cursor.execute`).

### 7.2 Confirm explain_plan is absent from client payloads

After the above probe, serialize the result as a client payload and confirm the plan is
stripped:

```python
client_payload = result.model_dump_client_safe()
assert 'explain_plan' not in client_payload['query_engine_metadata'], \
    'explain_plan must not appear in client payloads'
print('governed boundary OK: explain_plan absent from client payload')
```

### 7.3 What to look for in the plan

A plan containing `CrossJoin` or `FullScan` indicates a missing partition filter or
join condition in the compiled SQL.  Record the plan in the eval artifact and create a
follow-up optimization task.  Do NOT modify query templates or engine config based on
a single plan observation alone.
