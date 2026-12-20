# 4 GB Query Engine Benchmark Plan

## Purpose

This plan defines a reproducible benchmark for deciding whether DuckDB
embedded, Trino single-node, or ClickHouse single-node can serve the governed
CS2 gold analytics agent on a 4 GB RAM / 40 GB SSD VPS.

This is a benchmark specification only. The later execution task must run the
benchmark, record results, and make the recommendation. No query engine is
accepted by this document without measured correctness, latency, memory, and
disk evidence.

## Source Contract

The benchmark is anchored to `docs/approved_plan.md`:

- Trino remains the baseline query engine until a lighter engine is benchmarked
  and accepted.
- The default colocated deployment profile is 8 GB RAM / 80 GB SSD for the
  agent plus a server query engine and required metadata/storage services.
- 4 GB RAM / 40 GB SSD is only a candidate if DuckDB embedded passes the same
  correctness and load checks.
- The benchmark is gold-only. Bronze, silver, Airflow, MLflow, RabbitMQ, local
  LLM serving, and full-lake workloads are out of scope.
- Current known data context: `main.gold` has 13 gold tables, about 4.19
  million rows, date range `2026-01-24` through `2026-03-16`, gold Delta
  folders about 453 MB, and the full local lake about 60 GB. The full lake must
  not be copied to the 40 GB target profile.

## Fixed Hardware Profile

Run every candidate under the same constrained target profile:

| Setting | Required benchmark value |
| --- | --- |
| Memory | 4 GiB total RAM, enforced with a VM size or container cgroup limit |
| CPU | 2 vCPU baseline, x86_64, no burst-only assumption |
| Disk | 40 GB SSD volume, ext4 or the VPS provider default filesystem |
| Swap | 1 GiB swap file enabled for OS safety, but passing candidates must not rely on sustained swap |
| OS reserve | At least 768 MiB RAM reserved for OS, shell, monitoring, and the analytics agent process |
| Agent reserve | At least 384 MiB RAM reserved for the CS2 analytics agent and query orchestration |
| Engine budget | Target steady-state query engine budget is at most 2.75 GiB RSS/container memory |
| Disk reserve | At least 10 GB free after OS, packages, engine data, gold data, logs, caches, and benchmark output |
| Concurrency | Primary viability: 1 interactive query at a time. Stress probe: 2 concurrent read-only metric queries |
| Cold cache | Fresh engine process and filesystem cache dropped where the OS permits; otherwise reboot or document inability |
| Warm cache | Same engine process, same query repeated after one successful warm-up run |
| Network | Local disk first. S3-compatible or object storage access may be tested only as a separate recorded variant |

If the execution host cannot exactly match these values, the report must record
the difference and must not mark 4 GB / 40 GB viable unless memory and disk
limits are still enforced at or below the target profile.

## Candidate Matrix

Every candidate must run the same workload list and produce comparable metrics.

| Candidate | Profile | Required access mode | Notes |
| --- | --- | --- | --- |
| DuckDB embedded | In-process library used by the agent or benchmark runner | Local gold Delta through DuckDB `delta` extension and `httpfs` where needed; materialized local fallback allowed only if recorded | Delta support is treated as experimental. Must pass semantic parity before it can replace Trino. |
| Trino single-node | One coordinator/worker process | Current baseline access to gold views/tables | Baseline for SQL semantics and correctness. Expected to be memory-heavy on 4 GB. |
| ClickHouse single-node | One server process | Evaluate either Delta table-function/table-engine access or native ingestion/mapping of gold tables | Native-ingest profile must include ingestion time and disk footprint. Delta-access profile must include compatibility gaps. |

The report must keep separate rows for ClickHouse native-ingest and ClickHouse
Delta-access if both are tested. Do not mix their measurements into one result.

## Dataset Scope

Use only the approved gold analytical surface:

- `main.gold`
- curated `main.evidence_views`
- curated `main.gold_powerbi`
- semantic contract validation view:
  `main.gold_powerbi.v_semantic_contract_validation_summary`

The benchmark should use the observed gold slice unless the later execution task
documents a newer approved snapshot:

- about 4.19 million gold rows
- date range `2026-01-24` through `2026-03-16`
- about 453 MB of gold Delta folders

Before timing queries, record:

- source snapshot date or git/data version
- row counts per gold table
- min/max match date
- total gold source size
- loaded or materialized target size per candidate

## Benchmark Setup Phases

1. Prepare the host with the fixed 4 GB / 40 GB resource limits.
2. Install one candidate at a time, starting from a clean data directory.
3. Load or map only the gold analytical surface.
4. Run semantic contract validation.
5. Run a small smoke query to confirm connectivity.
6. Run the full benchmark workload in cold and warm modes.
7. Run the 2-concurrent-query stress probe.
8. Export raw metrics and query results.
9. Remove candidate services/data before testing the next candidate, or reset to
   a clean snapshot.

The benchmark order should rotate across repeated runs, or each candidate must
start from a clean host snapshot, so one engine does not benefit from residual
filesystem cache or warmed services.

## Workload

The benchmark uses governed metric intents from the approved semantic layer,
not arbitrary analyst SQL. The later execution task should bind each workload
item to a registry metric id or approved view/template when those files exist.

| ID | Coverage | Representative governed metric intent | Required filters and shape |
| --- | --- | --- | --- |
| W01 | Opening | Player opening success rate leaderboard | Since `2026-03-01`, minimum 100 rounds, group by player/team, top 25 |
| W02 | Utility | Player flash assist or effective utility rate | Date range within known gold span, minimum rounds, group by player/team/map |
| W03 | Trading | Trade kill participation and trade opportunities | Since `2026-03-01`, group by player/team, top 25 |
| W04 | Economy | Team or player economy conversion after buy state | Group by team/economy bucket/map, include round count and conversion rate |
| W05 | Objective | Bomb plant/defuse or objective-round conversion metric | Group by team/map/side with minimum opportunities |
| W06 | Role metric | Approved role-metric query that previously stressed Trino memory | Preserve the same joins, filters, and result grain used by the semantic layer |
| W07 | Broad aggregation | Wide gold aggregation for total rounds, maps, players, teams, and date buckets | Full approved gold date range, bounded result set, no raw unbounded output |
| W08 | Semantic contract | `main.gold_powerbi.v_semantic_contract_validation_summary` | Must return all `pass` before candidate workload results are accepted |

For each workload item, save:

- rendered SQL or engine-specific SQL equivalent
- semantic metric id and version
- result schema
- ordered result set or deterministic result hash
- row count
- caveats or dialect substitutions

Broad aggregation is included to expose scan and grouping behavior, but it must
still be an approved bounded query. Do not benchmark bronze/silver lake scans or
unrestricted exploratory SQL.

## Correctness and Parity Gates

Trino is the baseline for existing semantics unless the approved plan changes.
DuckDB and ClickHouse must match Trino for every workload item that has a
baseline result.

Pass/fail rules:

- `W08` semantic contract validation must be all `pass`.
- Every workload query must compile through the governed metric path or an
  explicitly documented equivalent template.
- Result schemas must match the semantic contract.
- Integer counts must match exactly.
- Floating-point rates must match within absolute tolerance `0.0001` unless the
  metric definition states a stricter tolerance.
- Ordered top-N outputs must contain the same entities in the same order after
  deterministic tie-breaking.
- Missing metrics, changed filters, changed grouping grain, or silent fallback
  to a different metric is a failure.
- Any candidate with a query correctness failure cannot be recommended for 4 GB
  viability, even if resource usage is lower.

If Trino cannot complete a workload on the 4 GB profile, run that workload once
on the established baseline environment to produce the correctness reference,
then record the 4 GB Trino failure separately.

## Measurements

Collect these metrics for every candidate and workload item:

| Metric | Definition |
| --- | --- |
| Startup time | Seconds from process/container start to successful health query |
| Cold latency | End-to-end seconds for first measured execution under cold-cache rules |
| Warm latency | End-to-end seconds for repeated execution after warm-up |
| Peak RSS/container memory | Maximum resident memory or cgroup memory during startup, load, and each query |
| Idle memory | RSS/container memory after startup and before benchmark queries |
| Disk footprint | Engine binaries/config/data, gold materialization, logs, caches, and benchmark artifacts |
| Query failures | Compile errors, runtime errors, timeouts, OOM kills, process restarts, incorrect results |
| Semantic-result parity | Pass/fail plus mismatch details against baseline result hashes/tolerances |
| Operational complexity | Scored setup/runtime burden using the rubric below |
| Ingestion or mapping time | Required for ClickHouse native ingest and any DuckDB/ClickHouse materialized fallback |
| Swap behavior | Peak swap used, major page faults if available, and whether latency spikes correlate with swap |

Suggested collection tools:

- `/usr/bin/time -v` for process elapsed time, maximum RSS, and page faults.
- `docker stats --no-stream` or cgroup files for container memory.
- `ps`, `smem`, or `pidstat` for process-level memory where available.
- `du -sh` for disk footprint.
- Engine query logs for execution time and failures.
- A benchmark runner manifest for environment, SQL hashes, and output paths.

## Operational Complexity Rubric

Score each candidate from 1 to 5, where lower is better:

| Score | Meaning |
| --- | --- |
| 1 | Embedded or single binary, no daemon, no metastore, minimal config, easy backup/restore |
| 2 | One service with simple config and clear local data directory |
| 3 | One service plus ingestion/mapping step or dialect-specific compatibility layer |
| 4 | Multiple moving parts, metadata service, fragile storage integration, or heavy tuning required |
| 5 | Operationally unsuitable for the target VPS profile |

The score is descriptive evidence, not a substitute for correctness or resource
thresholds. A low-complexity candidate still fails if semantic parity fails.

## Pass/Fail Thresholds

A candidate is 4 GB / 40 GB viable only if all required gates pass.

### Correctness thresholds

- Semantic contract validation: 100% pass.
- Workload query success: 100% pass for W01 through W08.
- Result parity: 100% pass within the defined tolerances.
- Error rate: 0 unexpected query failures, OOM kills, or process restarts in
  the primary 1-concurrent-query run.

### Memory thresholds

- Idle engine memory is at most 1.25 GiB.
- Peak total engine memory during primary workload is at most 2.75 GiB.
- Total host memory headroom remains at least 512 MiB during every primary
  workload query after reserving OS and agent memory.
- Stress probe with 2 concurrent queries must either pass with at least 384 MiB
  free memory or fail gracefully by enforcing a documented concurrency limit.
- Sustained swap reliance fails viability: peak swap growth above 128 MiB during
  repeated warm queries, or latency spikes caused by major paging, must be
  treated as a failure for 4 GB colocated operation.

### Disk thresholds

- At least 10 GB free disk remains after OS/packages, engine files, gold data,
  logs, caches, and benchmark artifacts.
- Candidate-specific gold data footprint is at most 12 GB unless a documented
  retention/cache setting keeps the total profile under the free-disk threshold.
- Logs and caches must have a documented cap that keeps 7 days of operation
  within the 40 GB profile.
- Any profile requiring the full local lake, currently about 60 GB, fails the
  40 GB target immediately.

### Latency thresholds

- Startup time to health query is at most 60 seconds.
- Warm latency p95 across W01 through W07 is at most 5 seconds.
- The role-metric workload W06 may have warm latency up to 10 seconds if all
  other gates pass and the result remains interactive.
- Cold latency p95 across W01 through W07 is at most 30 seconds.
- No individual primary workload query may exceed 60 seconds.

### Recommendation thresholds

- Recommend DuckDB for 4 GB / 40 GB only if DuckDB passes all correctness,
  memory, disk, latency, and operational gates.
- Recommend ClickHouse for 4 GB / 40 GB only if its single-node profile passes
  all gates and its operational complexity is justified by measured performance.
- Keep Trino for the selected runtime if alternatives fail semantic parity or
  accepted latency; do not mark Trino as 4 GB colocated viable unless it also
  passes all 4 GB gates.
- Require 8 GB / 80 GB if no candidate passes all 4 GB / 40 GB gates.

## Required Output Artifacts

The later benchmark execution must produce:

- raw environment manifest
- candidate setup notes
- SQL or metric-intent manifest for W01 through W08
- raw query result files or deterministic result hashes
- metrics table per candidate/workload/cache mode
- parity report
- disk footprint report
- operational complexity notes
- final recommendation report using
  `docs/reports/query_engine_evaluation.md`

## Benchmark Report Format

The final report must include these sections:

1. Executive verdict: DuckDB vs Trino vs ClickHouse, and whether 4 GB / 40 GB is
   acceptable or 8 GB / 80 GB is required.
2. Environment and data snapshot.
3. Candidate setup matrix.
4. Workload manifest and semantic metric ids.
5. Correctness and semantic parity results.
6. Performance and resource results.
7. Disk footprint and retention assessment.
8. Operational complexity comparison.
9. Failure analysis and dialect gaps.
10. Final recommendation and required follow-up work.

No recommendation may be based on memory or latency alone. The report must state
whether each candidate preserved governed metric semantics.
