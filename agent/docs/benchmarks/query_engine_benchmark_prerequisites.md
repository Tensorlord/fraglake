# Query Engine Benchmark Prerequisites

This document is a handoff contract. It provides the
external prerequisites needed to run the governed W01-W08
query-engine benchmark with real engine execution.

No secret values are recorded here. Use local environment variables or a local
`.env` copied from `deploy/query-engine-benchmark/.env.example`.

## Required Inputs

Use one approved gold source:

1. True gold Delta root:
   - `CS2_GOLD_ROOT` points to a gold-only root that contains `_delta_log`
     directories for the approved `main.gold`, `main.evidence_views`, and
     `main.gold_powerbi` analytical surfaces.
   - This is required for `clickhouse_delta_access`.
2. Approved materialized gold fallback:
   - `CS2_MATERIALIZED_GOLD_MANIFEST` points to a JSON manifest matching
     `deploy/query-engine-benchmark/materialized_gold_fallback_manifest.example.json`.
   - `approval.status` must be `approved`.
   - `surface.kind` must be `materialized_gold_fallback`.
   - `semantics.governed_metric_semantics_changed` must be `false`.
   - `semantics.workload_ids` must include W01-W08.
   - `surface.root` must exist and contain only the approved gold analytical
     surface, not the full bronze/silver lake.

The materialized fallback is allowed for DuckDB embedded and ClickHouse
native-ingest prerequisite checks. It does not satisfy ClickHouse Delta-access,
which must still prove a true Delta root.

## 4 GiB Memory / 40 GB Disk Evidence

The benchmark must prove the 4 GiB memory bottleneck directly. Prefer an
enforced container or VM memory limit; when that is not practical, record the
observed peak memory from the benchmark run and require it to stay at or below
4 GiB.

Disk is evidence, not the bottleneck gate. Record the benchmark data/artifact
footprint and compare it with the 40 GB profile. A quota-bound filesystem,
VHDX, VM disk, or provider volume is useful when available, but a larger
developer disk can still provide accepted disk-footprint evidence as long as the
report labels it as observed rather than enforced.

### Windows VHDX Option

Optionally create and mount a fixed 40 GB VHDX, then set
`BENCHMARK_QUOTA_ROOT` to a directory on the mounted drive:

```powershell
$vhd = "C:\path\to\query-engine-benchmark-40gb.vhdx"
New-VHD -Path $vhd -SizeBytes 40GB -Fixed
Mount-VHD -Path $vhd
Get-Disk | Where-Object PartitionStyle -eq "RAW" | Initialize-Disk -PartitionStyle GPT
New-Partition -DiskNumber <disk-number> -UseMaximumSize -DriveLetter Q |
  Format-Volume -FileSystem NTFS -NewFileSystemLabel "cs2-bench-40gb" -Confirm:$false
New-Item -ItemType Directory -Force Q:\cs2-query-benchmark
```

After mounting:

```powershell
$env:BENCHMARK_QUOTA_ROOT = "Q:\cs2-query-benchmark"
```

### Linux Loopback Option

```bash
sudo fallocate -l 40G /var/lib/cs2-query-benchmark-40gb.img
sudo mkfs.ext4 -F /var/lib/cs2-query-benchmark-40gb.img
sudo mkdir -p /mnt/cs2-query-benchmark
sudo mount -o loop /var/lib/cs2-query-benchmark-40gb.img /mnt/cs2-query-benchmark
sudo chown "$USER":"$USER" /mnt/cs2-query-benchmark
export BENCHMARK_QUOTA_ROOT=/mnt/cs2-query-benchmark
```

The evidence probe must report:

- `memory_limit.status=enforced` with cgroup memory at or below 4 GiB, or
  `memory_limit.status=observed_within_limit` with
  `observed_peak_memory_bytes` at or below 4 GiB.
- `disk_footprint.status=observed` with filesystem capacity, used bytes, free
  bytes, and whether the observed capacity fits the 40 GB profile.
- ClickHouse HTTP health available when the ClickHouse profile is tested.
- Trino HTTP health available when collecting Trino baseline hashes/query IDs.

## Engine Endpoints

Use these local benchmark variables:

| Engine | Variable | Default | Purpose |
| --- | --- | --- | --- |
| Trino | `TRINO_URL` | `http://host.docker.internal:18088/v1/info` | Baseline health and query-id source |
| Trino | `TRINO_USER` | `cs2_agent_benchmark` | Local benchmark username |
| ClickHouse HTTP | `CLICKHOUSE_HTTP_PORT` | `8123` | HTTP health and local client execution |
| ClickHouse native | `CLICKHOUSE_NATIVE_PORT` | `9000` | Native protocol for `clickhouse-connect` |
| ClickHouse DB | `CLICKHOUSE_DB` | `cs2_gold_benchmark` | Native-ingest target database |
| ClickHouse credentials | `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` | placeholders only | Local benchmark credentials |

Do not commit real credential values.

## Commands

Copy the example environment and fill only local paths and local benchmark
credentials:

```powershell
Copy-Item deploy\query-engine-benchmark\.env.example deploy\query-engine-benchmark\.env
```

Start the ClickHouse prerequisite profile:

```powershell
docker compose --env-file deploy\query-engine-benchmark\.env `
  -f deploy\query-engine-benchmark\compose.4gb.yml up -d clickhouse
```

Collect resource-limit and health evidence from inside the constrained
container profile:

```powershell
docker compose --env-file deploy\query-engine-benchmark\.env `
  -f deploy\query-engine-benchmark\compose.4gb.yml --profile evidence run --rm resource-evidence
```

Or, when collecting observed peak memory from an external sampler such as
`docker stats`, pass that peak explicitly:

```powershell
.venv\Scripts\python scripts\benchmarks\query_engine_resource_evidence.py `
  --profile 4gb `
  --quota-root $env:BENCHMARK_QUOTA_ROOT `
  --observed-peak-memory-bytes $env:BENCHMARK_PEAK_MEMORY_BYTES `
  --observed-peak-memory-source docker_stats `
  --output artifacts\benchmarks\prereqs\resource_evidence.json `
  --expect-trino `
  --expect-clickhouse `
  --fail-on-blockers
```

Run the benchmark readiness dry run and gate the intended candidates. With a
true Delta root:

```powershell
.venv\Scripts\python scripts\benchmarks\query_engine_benchmark_manifest.py `
  --profile 4gb `
  --output-dir artifacts\benchmarks\prereqs\manifest_4gb `
  --data-root $env:CS2_GOLD_ROOT `
  --probe-duckdb-delta `
  --probe-duckdb-parquet-root `
  --fail-on-blockers `
  --gate-candidate duckdb_embedded `
  --gate-candidate trino_single_node `
  --gate-candidate clickhouse_native_ingest
```

With an approved materialized fallback:

```powershell
.venv\Scripts\python scripts\benchmarks\query_engine_benchmark_manifest.py `
  --profile 4gb `
  --output-dir artifacts\benchmarks\prereqs\manifest_4gb `
  --data-root $env:CS2_GOLD_ROOT `
  --materialized-gold-manifest $env:CS2_MATERIALIZED_GOLD_MANIFEST `
  --probe-duckdb-delta `
  --probe-duckdb-parquet-root `
  --fail-on-blockers `
  --gate-candidate duckdb_embedded `
  --gate-candidate trino_single_node `
  --gate-candidate clickhouse_native_ingest
```

Gate `clickhouse_delta_access` only when `CS2_GOLD_ROOT` is a true Delta root
and the ClickHouse Delta-access validation has been run:

```powershell
.venv\Scripts\python scripts\benchmarks\query_engine_benchmark_manifest.py `
  --profile 4gb `
  --output-dir artifacts\benchmarks\prereqs\manifest_4gb_delta `
  --data-root $env:CS2_GOLD_ROOT `
  --fail-on-blockers `
  --gate-candidate clickhouse_delta_access
```

## Required Evidence Files

The benchmark run should consume these ignored artifacts:

- `artifacts/benchmarks/prereqs/resource_evidence.json`
- `artifacts/benchmarks/prereqs/manifest_4gb/environment.json`
- `artifacts/benchmarks/prereqs/manifest_4gb/dry_run_summary.json`
- `artifacts/benchmarks/prereqs/manifest_4gb/candidate_readiness.json`
- `artifacts/benchmarks/prereqs/manifest_4gb/compiled_workload_manifest.json`
- Trino W01-W08 baseline result hashes and query IDs from the benchmark runner.
- ClickHouse native-ingest or Delta-access setup evidence, kept in separate
  candidate artifact directories.

Passing prerequisite evidence does not choose a query engine. The final 4 GB /
40 GB verdict still belongs in `docs/reports/query_engine_evaluation.md` after
W01-W08 semantic parity, observed peak memory, disk footprint, cold/warm
latency, and concurrency evidence are collected.
