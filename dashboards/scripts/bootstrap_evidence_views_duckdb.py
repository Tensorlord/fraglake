#!/usr/bin/env python3
"""Live replay + verify for the DuckDB evidence_views bootstrap.

Two phases, run sequentially against a memory-capped DuckDB connection with
thread limits for safe concurrent execution (``--memory-limit``):

Phase 0 (baseline-failure control): execute a couple of the UNMODIFIED
Trino-dialect ``dashboards/sql/evidence_views/*.sql`` reference bodies
verbatim against DuckDB and confirm they FAIL (SECURITY DEFINER / main.
catalog / other Trino-isms are not valid DuckDB syntax). This is a real
negative control, not a static assertion -- if DuckDB ever starts accepting
this syntax, this script will start failing loudly instead of silently
passing.

Phase 1 (real bootstrap): read
``dashboards/sql/evidence_views_duckdb/bootstrap_manifest.json``, execute
every gold delta_scan view, then every evidence_views view IN TOPOLOGICAL
ORDER, then run ``count(*)`` against every one of the 21 evidence_views
views and print/record the result.

The lake connection comes from ``cs_platform_common.lake_access`` (the OVH object-storage
contract in docs/development.md#configuration-and-secrets): all five ``OVH_S3_*``
variables are required (the views' ``${OVH_S3_BUCKET}`` token is bound to the bucket),
the connection is https-only, and the environment is read once,
in ``main()``, through ``LakeSettings.from_environment``. Nothing in this module reads the
environment at import time.

Usage (install the shared package first: ``python -m pip install -e "common[duckdb]"``):
    python dashboards/scripts/bootstrap_evidence_views_duckdb.py [--memory-limit 1500MB]
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from cs_platform_common.lake_access import (
    LakeConnectionError,
    LakeSettings,
    LakeSettingsError,
    connect,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DASHBOARDS_DIR = REPO_ROOT / "dashboards"
REFERENCE_DIR = DASHBOARDS_DIR / "sql" / "evidence_views"
PORTED_DIR = DASHBOARDS_DIR / "sql" / "evidence_views_duckdb"
GOLD_DIR = PORTED_DIR / "gold"
MANIFEST_PATH = PORTED_DIR / "bootstrap_manifest.json"
REPORT_PATH = PORTED_DIR / "replay_report.json"
TMP_DUCKDB_DIR = REPO_ROOT / "tmp_duckdb"

# The view DDL under PORTED_DIR names no bucket; this token stands for it.
BUCKET_PLACEHOLDER = "${OVH_S3_BUCKET}"

# Safety caps for a replay that may run next to other work on the same host.
DEFAULT_MEMORY_LIMIT = "1500MB"
THREADS = 2
# The delta extension ignores the httpfs timeouts (about 180 s on a dead endpoint), so the
# connection builder checks reachability first.
PREFLIGHT_TIMEOUT_SECONDS = 10.0

# A couple of representative Trino-dialect reference views to prove as a
# baseline failure: one WITH SECURITY DEFINER + varchar-cast workaround
# (v_clutch_events), one WITH SECURITY DEFINER + a nested view reference
# under the still-unqualified main. catalog (v_team_round_combat).
BASELINE_FAILURE_VIEWS = ["v_clutch_events.sql", "v_team_round_combat.sql"]


def _new_connection(
    settings: LakeSettings, memory_limit: str, duckdb_module: Any | None = None
) -> Any:
    return connect(
        settings,
        extensions=("delta",),
        threads=THREADS,
        memory_limit=memory_limit,
        temp_directory=TMP_DUCKDB_DIR,
        preflight_timeout_seconds=PREFLIGHT_TIMEOUT_SECONDS,
        duckdb_module=duckdb_module,
    )


def run_baseline_failure_phase(
    settings: LakeSettings, memory_limit: str, duckdb_module: Any | None = None
) -> list[dict[str, Any]]:
    """Prove the KNOWN-FAILING Trino-dialect baseline fails to replay on DuckDB."""
    print("=" * 88)
    print("PHASE 0: baseline-failure control (Trino-dialect reference SQL on DuckDB)")
    print("=" * 88)
    results = []
    con = _new_connection(settings, memory_limit, duckdb_module)
    try:
        for filename in BASELINE_FAILURE_VIEWS:
            path = REFERENCE_DIR / filename
            sql = path.read_text(encoding="utf-8")
            outcome: dict[str, Any] = {"file": filename}
            try:
                con.execute(sql)
                outcome["status"] = "UNEXPECTED_PASS"
                print(f"[UNEXPECTED PASS] {filename} executed without error on DuckDB")
            except Exception as exc:  # noqa: BLE001 - we want the raw engine error
                outcome["status"] = "FAILED_AS_EXPECTED"
                outcome["error_class"] = exc.__class__.__name__
                outcome["error"] = str(exc)
                print(f"[FAILED AS EXPECTED] {filename}")
                print(f"    {exc.__class__.__name__}: {exc}")
            results.append(outcome)
    finally:
        con.close()
    return results


def load_manifest() -> dict[str, Any]:
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def read_view_sql(sql_path: Path, bucket: str) -> str:
    """One view definition with the configured lake bucket bound."""
    return sql_path.read_text(encoding="utf-8").replace(BUCKET_PLACEHOLDER, bucket)


def run_bootstrap_phase(
    settings: LakeSettings, memory_limit: str, duckdb_module: Any | None = None
) -> dict[str, Any]:
    print()
    print("=" * 88)
    print("PHASE 1: live bootstrap replay against the OVH lake (gold layer -> evidence_views)")
    print("=" * 88)
    manifest = load_manifest()
    con = _new_connection(settings, memory_limit, duckdb_module)
    created: list[str] = []
    counts: list[dict[str, Any]] = []
    try:
        for entry in manifest["gold"]:
            sql_path = PORTED_DIR / entry["file"]
            con.execute(read_view_sql(sql_path, settings.bucket))
            created.append(f"gold.{entry['name']}")
            print(f"created gold.{entry['name']}")

        for entry in manifest["views"]:
            sql_path = PORTED_DIR / entry["file"]
            con.execute(read_view_sql(sql_path, settings.bucket))
            created.append(f"evidence_views.{entry['name']}")
            print(f"created evidence_views.{entry['name']}  (depends_on={entry['depends_on']})")

        print()
        print("-" * 88)
        print("Per-view count(*) (the 21 evidence_views views)")
        print("-" * 88)
        for entry in manifest["views"]:
            name = entry["name"]
            started = time.perf_counter()
            row = con.execute(f"SELECT count(*) FROM evidence_views.{name}").fetchone()
            elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
            row_count = row[0]
            counts.append({"view": name, "count": row_count, "elapsed_ms": elapsed_ms})
            print(f"  {name:35s} count(*) = {row_count:>10,d}   ({elapsed_ms} ms)")
    finally:
        con.close()
    return {
        "created": created,
        "counts": counts,
    }


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--memory-limit",
        default=DEFAULT_MEMORY_LIMIT,
        help="DuckDB memory_limit for both phases (default: %(default)s)",
    )
    parser.add_argument(
        "--report-path",
        type=Path,
        default=REPORT_PATH,
        help="where the JSON replay report is written (default: %(default)s)",
    )
    return parser.parse_args(argv)


def main(
    argv: Sequence[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    duckdb_module: Any | None = None,
) -> int:
    """Run both phases. ``environ`` and ``duckdb_module`` are injection points for tests."""
    args = _parse_args(argv)
    try:
        settings = LakeSettings.from_environment(environ)
        baseline_results = run_baseline_failure_phase(settings, args.memory_limit, duckdb_module)
        baseline_all_failed = all(r["status"] == "FAILED_AS_EXPECTED" for r in baseline_results)

        bootstrap_results = run_bootstrap_phase(settings, args.memory_limit, duckdb_module)
    except (LakeSettingsError, LakeConnectionError) as exc:
        # Both messages name variables and exception types, never values.
        print(f"bootstrap_evidence_views_duckdb FAILED: {exc}", file=sys.stderr)
        return 2
    all_non_trivial = all(c["count"] > 0 for c in bootstrap_results["counts"])

    summary = {
        "baseline_failure_phase": baseline_results,
        "baseline_all_failed_as_expected": baseline_all_failed,
        "bootstrap_created_objects": bootstrap_results["created"],
        "per_view_counts": bootstrap_results["counts"],
        "all_view_counts_non_trivial": all_non_trivial,
    }
    output_path: Path = args.report_path
    output_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    print()
    print("=" * 88)
    print(f"baseline_all_failed_as_expected = {baseline_all_failed}")
    print(f"all_view_counts_non_trivial     = {all_non_trivial}")
    print(f"report written to {output_path}")
    print("=" * 88)

    return 0 if (baseline_all_failed and all_non_trivial) else 1


if __name__ == "__main__":
    sys.exit(main())
