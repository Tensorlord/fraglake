#!/usr/bin/env python3
"""Paired Trino baseline runner for the DuckDB governed W01-W23 parity gate.

This is the TRINO half of the paired parity. It renders the SAME
governed W01-W23 workloads (same registry/compiler path, same pinned window,
same METRIC_WORKLOAD_SPECS) for the **Trino** dialect, executes them against a
live Trino, and writes a ``paired_baseline.json`` artifact through the *identical*
``_json_safe_value`` / ``_rows_to_safe`` / ``_stable_tokens`` / ``_hash_stable``
code path used by ``duckdb_governed_parity.py`` -- so the two engines' results are
directly comparable and the tie-stable hash is computed the same way on both
sides. ``duckdb_governed_parity.py --trino-paired-baseline <artifact>`` then
closes the full parity gate (PRIMARY row-count + column value parity; SECONDARY
tie-stable hash).

MAINTENANCE-WINDOW DISCIPLINE (run by the orchestrator, NOT the implementer):
  - Trino heap is 2-3 GB; it must NOT be co-scheduled with other Docker work on
    this shared host. Bring Trino up in a cleared window and stop it after.
  - The gold refresh MUST be PAUSED for the duration so DuckDB (already captured)
    and Trino read the same gold snapshot.
  - The window MUST start on/after 2026-03-17 (the event-state completeness
    boundary); an earlier window is refused (mirrors the DuckDB harness).

Run (in the window):
    python scripts\\benchmarks\\trino_governed_parity_baseline.py \
        --window-start 2026-03-17 --window-end 2026-03-31 \
        --output artifacts\\benchmarks\\trino_w01_w08_pilot\\paired_baseline.json
"""
# ruff: noqa: E402,I001

from __future__ import annotations

import argparse
import sys
import time
from datetime import date
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]  # agent/
SRC_ROOT = PROJECT_ROOT / "src"
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))
# Extracted distributions: contracts, registry, and
# compiler all left src/ for packages/*, so a standalone run needs every
# first-party src root on sys.path (L4 imports L2/L3 at module import time).
for _pkg_src in (
    PROJECT_ROOT / "packages" / "cs2-metric-contracts" / "src",
    PROJECT_ROOT / "packages" / "cs2-semantic-registry" / "src",
    PROJECT_ROOT / "packages" / "cs2-metric-compiler" / "src",
):
    if str(_pkg_src) not in sys.path:
        sys.path.insert(0, str(_pkg_src))

from cs2_metric_contracts.contracts import QueryDialect
from cs2_analytics_agent.query_engine import TrinoQueryClient
from cs2_analytics_agent.settings import QueryEngineSettings
from scripts.benchmarks.duckdb_governed_parity import (
    EVENT_STATE_WINDOW_START,
    MAX_BY_IDENTITY_COLUMNS,
    build_pinned_workloads,
    _hash_rows_sorted,
    _hash_stable,
    _rows_to_safe,
    _stable_tokens,
)
from scripts.benchmarks.query_engine_benchmark_manifest import write_json


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the paired Trino W01-W08 baseline for the DuckDB parity gate.",
    )
    parser.add_argument("--window-start", default=EVENT_STATE_WINDOW_START.isoformat())
    parser.add_argument("--window-end", default="2026-03-31")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--catalog", default="main")
    parser.add_argument("--schema", default="gold")
    parser.add_argument("--username", default="benchmark")
    parser.add_argument("--timeout-seconds", type=int, default=180)
    parser.add_argument(
        "--output",
        default="artifacts/benchmarks/trino_w01_w08_pilot/paired_baseline.json",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    window_start = date.fromisoformat(args.window_start)
    window_end = date.fromisoformat(args.window_end)
    if window_start < EVENT_STATE_WINDOW_START:
        print(
            f"REFUSED: window start {window_start.isoformat()} precedes the "
            f"{EVENT_STATE_WINDOW_START.isoformat()} event-state completeness boundary."
        )
        return 2

    workloads = build_pinned_workloads(
        window_start=window_start, window_end=window_end, dialect=QueryDialect.TRINO
    )

    settings = QueryEngineSettings(
        engine="trino",
        dialect=QueryDialect.TRINO,
        host=args.host,
        port=args.port,
        catalog=args.catalog,
        schema_name=args.schema,
        username=args.username,
        timeout_seconds=args.timeout_seconds,
    )
    client = TrinoQueryClient(settings)

    workload_records: dict[str, dict[str, Any]] = {}
    failures: list[dict[str, Any]] = []
    for workload in workloads:
        started = time.perf_counter()
        try:
            response = client.execute(
                workload.sql,
                workload.bind_parameters,
                timeout_seconds=args.timeout_seconds,
                max_rows=max(workload.limit, 1000),
            )
            rows = _rows_to_safe(response.rows)
            _, boundary_meta = _stable_tokens(
                rows,
                sort_key_column=workload.sort_key_column,
                sort_key_direction=workload.sort_key_direction,
                limit=workload.limit,
            )
            columns = list(rows[0].keys()) if rows else []
            workload_records[workload.workload_id] = {
                "workload_id": workload.workload_id,
                "engine": "trino",
                "row_count": len(rows),
                "columns": columns,
                "max_by_columns_present": sorted(set(columns) & MAX_BY_IDENTITY_COLUMNS),
                "sort_key_column": workload.sort_key_column,
                "sort_key_direction": workload.sort_key_direction,
                "float_exact_safe": workload.float_exact_safe,
                "decimal_typed": workload.decimal_typed,
                "limit": workload.limit,
                "result_hash_stable": _hash_stable(
                    rows,
                    sort_key_column=workload.sort_key_column,
                    sort_key_direction=workload.sort_key_direction,
                    limit=workload.limit,
                ),
                "result_hash_sorted": _hash_rows_sorted(rows),
                "boundary_tie": boundary_meta,
                "rows": rows,
                "query_id": response.query_id,
                "engine_version": response.engine_version,
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
                "sql_hash": workload.sql_hash,
            }
        except Exception as exc:  # pragma: no cover - live-Trino diagnostic path
            failures.append(
                {
                    "workload_id": workload.workload_id,
                    "error_class": exc.__class__.__name__,
                    "detail": str(exc)[:500],
                }
            )

    artifact = {
        "engine": "trino",
        "generated_at_epoch": int(time.time()),
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "trino": {"host": args.host, "port": args.port, "catalog": args.catalog},
        "note": (
            "Paired Trino baseline for the DuckDB parity run. Rendered through the same "
            "registry/compiler path + identical hash helpers as the DuckDB harness. "
            "Gold refresh MUST have been paused during capture."
        ),
        "workloads": workload_records,
        "failures": failures,
    }
    output = Path(args.output)
    write_json(output, artifact)
    print(f"wrote {output} ({len(workload_records)} workloads, {len(failures)} failures)")
    return 2 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
