# Benchmark Command Design Notes

This directory is reserved for the later query-engine benchmark runner. The
current task defines the benchmark contract and intentionally does not execute
the full benchmark.

## Intended Commands

Future benchmark scripts should expose commands with this shape:

```bash
# Prepare one candidate in a clean 4 GB / 40 GB profile.
scripts/benchmarks/setup_candidate.sh --engine duckdb --profile 4gb
scripts/benchmarks/setup_candidate.sh --engine trino --profile 4gb
scripts/benchmarks/setup_candidate.sh --engine clickhouse-native --profile 4gb
scripts/benchmarks/setup_candidate.sh --engine clickhouse-delta --profile 4gb

# Run the governed workload manifest without choosing a winner.
scripts/benchmarks/run_workload.sh --engine duckdb --profile 4gb --mode cold
scripts/benchmarks/run_workload.sh --engine duckdb --profile 4gb --mode warm

# Compare result hashes and metric tolerances against the Trino baseline.
scripts/benchmarks/compare_parity.sh --candidate duckdb --baseline trino

# Render the report template from collected JSON/CSV artifacts.
scripts/benchmarks/render_report.sh --input artifacts/benchmarks/4gb --output docs/reports/query_engine_evaluation.md
```

Equivalent Python entry points are fine if the repo later standardizes on a
Python CLI. The runner should keep setup, workload execution, parity comparison,
and report rendering as separate steps so failures are visible and repeatable.

## Current Dry-Run Helper

This repo now includes a bounded manifest/readiness helper. It does not execute
the full benchmark or choose a winner; it records whether the local machine has
the data and engine surfaces needed for the benchmark, emits the W01-W08
workload manifest, and writes raw JSON under `artifacts/benchmarks/<profile>/`.
It also compiles the governed W01-W08 workload through the semantic registry and
SQL compiler for Trino, DuckDB, and ClickHouse, writing
`compiled_workload_manifest.json` with SQL hashes, bind parameters, bounded
result shapes, source views, template IDs, and explicit dialect-gap notes. The
compiler-produced SQL in that artifact is for internal benchmark execution only;
it does not add a raw SQL user-facing surface.
It supports the 4 GB / 40 GB candidate profile and the 8 GB / 80 GB MVP
baseline profile. The helper always records
`resource_limits_enforced=false`; it observes local headroom only. Acceptance
for an externally constrained VM, container, or disk-quota run must document and
enforce those limits outside this helper.

Install the local acceptance extras before running readiness probes that should
recognize installed engine clients:

```bash
python -m pip install -e ".[query-engines]" --group dev
```

If your installer does not support dependency groups, install
`.[query-engines]` and the development tools separately. The extra includes the
Python clients probed by the helper: `duckdb`, `trino`, and
`clickhouse-connect`.

```bash
python scripts/benchmarks/query_engine_benchmark_manifest.py --profile 4gb
python scripts/benchmarks/query_engine_benchmark_manifest.py --profile 8gb

# Optional: point it at a local gold or cached-gold data root.
python scripts/benchmarks/query_engine_benchmark_manifest.py \
  --profile 4gb \
  --data-root /path/to/gold-only-data

# Optional: smoke-load a cached parquet export with DuckDB. This is not
# semantic parity and does not replace a real Delta gold root.
python scripts/benchmarks/query_engine_benchmark_manifest.py \
  --profile 4gb \
  --data-root /path/to/cached-gold-parquet \
  --probe-duckdb-parquet-root
```

When a true Delta root is not available, supply an approved materialized gold
fallback manifest. The fallback must preserve governed metric semantics and
must point at an existing gold-only materialization:

```bash
python scripts/benchmarks/query_engine_benchmark_manifest.py \
  --profile 4gb \
  --data-root /path/to/materialized-gold \
  --materialized-gold-manifest /path/to/materialized_gold_fallback_manifest.json \
  --fail-on-blockers \
  --gate-candidate duckdb_embedded \
  --gate-candidate clickhouse_native_ingest
```

The fallback gate is accepted for DuckDB embedded and ClickHouse native-ingest
only. `clickhouse_delta_access` still requires a true Delta root with
`_delta_log` directories and separate Delta compatibility evidence.

Use `--fail-on-blockers` in automation when missing data or engine endpoints
should fail the command. By default, that gate is conservative and fails when
any candidate has blockers. To enforce only the candidate or profile covered by
the current automation job, pass one or more repeatable candidate gates:

```bash
python scripts/benchmarks/query_engine_benchmark_manifest.py \
  --profile 4gb \
  --data-root /path/to/gold-only-data \
  --fail-on-blockers \
  --gate-candidate duckdb_embedded
```

The helper still prints and writes all candidate readiness, including
ClickHouse Delta access as blocked or not validated when compatibility evidence
is absent. `--gate-candidate` only narrows which blockers drive the
`--fail-on-blockers` exit code.

## ClickHouse Governed Parity Helper

`clickhouse_governed_parity.py` is the conservative W01-W08 evidence helper for
the ClickHouse parity evaluation. It evaluates `clickhouse_native_ingest` and
`clickhouse_delta_access` separately and writes raw artifacts under
`artifacts/benchmarks/clickhouse_w01_w08_parity/` plus the curated
report at `docs/reports/clickhouse_governed_parity.md` (written by the run).

Native-ingest can use an approved materialized gold fallback manifest as source
input, but matching parquet directories alone are not accepted as governed
mapping evidence. Delta-access requires a true Delta root with `_delta_log`
directories and separate `--delta-compatibility-evidence`; a materialized
fallback never satisfies Delta-access.

```bash
python scripts/benchmarks/clickhouse_governed_parity.py \
  --data-root /path/to/gold-or-materialized-root \
  --materialized-gold-manifest /path/to/materialized_gold_fallback_manifest.json \
  --delta-compatibility-evidence /path/to/clickhouse_delta_compatibility.json
```

When ClickHouse is reachable, the helper also records whether
`clickhouse-connect` accepts the compiled `:p001`-style parameter names. If the
package or endpoint is unavailable, it records that as a blocker instead of
assuming parameter compatibility.

Supported candidate gate names are:

- `duckdb_embedded`
- `trino_single_node`
- `clickhouse_native_ingest`
- `clickhouse_delta_access`

The helper probes:

- Governed W01-W08 compiler readiness for Trino, DuckDB, and ClickHouse.
- DuckDB Python package availability and an in-memory smoke query.
- Optional DuckDB `LOAD delta` and `LOAD httpfs` behavior when
  `--probe-duckdb-delta` is supplied.
- Whether the supplied data root is a true Delta root with `_delta_log`
  directories. A parquet-only cached/export root is inventoried but does not
  satisfy the Delta-root gate for DuckDB embedded or ClickHouse Delta access.
- Whether an optional materialized gold fallback manifest is explicitly
  approved, points at an existing fallback root, covers W01-W08, and records
  that governed metric semantics did not change. This satisfies the shared
  `gold_storage_surface` gate for DuckDB embedded, Trino baseline checks, and
  ClickHouse native-ingest checks.
- Optional DuckDB `read_parquet` row-count smoke loading for cached parquet
  roots when `--probe-duckdb-parquet-root` is supplied.
- Trino HTTP readiness at `TRINO_URL` or `http://127.0.0.1:8088/v1/info`.
- ClickHouse HTTP readiness at `CLICKHOUSE_URL` or
  `http://127.0.0.1:8123/ping`.
- Optional local data-root parquet and Delta-log inventory.
- Local disk and Windows host-memory headroom as observational evidence only;
  the helper does not enforce RAM or disk limits.

For the 4 GiB memory and 40 GB disk-evidence prerequisite path, use
`docs/benchmarks/query_engine_benchmark_prerequisites.md`,
`deploy/query-engine-benchmark/compose.4gb.yml`, and
`scripts/benchmarks/query_engine_resource_evidence.py`. The resource evidence
probe accepts either an enforced cgroup memory limit or an observed peak memory
value that stays within the profile. Disk is recorded as footprint/capacity
evidence and is compared with the profile, but a larger developer filesystem is
not a readiness blocker by itself.

## DuckDB W01-W08 Parity Evidence

Use the DuckDB parity helper to produce the DuckDB parity evidence. It consumes the
compiled governed W01-W08 manifest, verifies that every required source surface
has an approved mapping, runs DuckDB only when the surface is complete, and
writes row/hash parity evidence against the Trino baseline.

```bash
python scripts/benchmarks/duckdb_governed_parity.py \
  --output-dir artifacts/benchmarks/duckdb_w01_w08_parity \
  --data-root /path/to/gold-or-materialized-root \
  --materialized-gold-manifest /path/to/materialized_gold_fallback_manifest.json
```

If the true Delta root or materialized fallback is absent or incomplete, the
helper writes exact W01-W08 blockers instead of silently accepting a partial
cached parquet export. The curated report is written to
`docs/reports/duckdb_governed_parity.md`; raw JSON remains under ignored
`artifacts/benchmarks/`.

DuckDB execution registers approved mappings as `schema.table` views. When the
compiler SQL contains the governed Trino catalog prefix
`"main"."schema"."table"`, the helper rewrites only those approved mapped
source references to `"schema"."table"` before execution. It does not rewrite
metric formulas, filters, bind parameters, joins, objective-union semantics, or
result limits.

## Required Inputs

- Resource profile: 4 GiB RAM, 40 GB SSD, 2 vCPU, 1 GiB swap with no sustained
  swap reliance.
- Gold-only data snapshot: `main.gold`, `main.evidence_views`, and
  `main.gold_powerbi`.
- Workload manifest matching
  `docs/benchmarks/4gb_query_engine_benchmark_plan.md`.
- Engine configuration for DuckDB embedded, Trino single-node, and ClickHouse
  single-node native-ingest or Delta-access profiles.

## Required Outputs

Write raw benchmark artifacts outside source-controlled docs by default, for
example under `artifacts/benchmarks/4gb/`:

- `environment.json`
- `data_snapshot.json`
- `workload_manifest.json`
- `compiled_workload_manifest.json`
- `candidate_setup_<engine>.json`
- `metrics_<engine>.csv`
- `results_<engine>.jsonl`
- `parity_<engine>.json`
- `disk_<engine>.txt`
- `failures_<engine>.jsonl`

Only curated report summaries should be copied into `docs/reports/`.

## Guardrails

- Do not benchmark bronze or silver tables.
- Do not accept raw SQL prompts as benchmark workload.
- Do not mark a candidate as passing when semantic contract validation fails.
- Do not collapse ClickHouse native-ingest and Delta-access results into one
  profile.
- Do not choose the final query engine from a partial run.
