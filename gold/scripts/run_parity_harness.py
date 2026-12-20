#!/usr/bin/env python3
"""CLI entrypoint for the M4.3a parity harness.

Run the representative KPI slice against pinned gold_v2 tables and compare to
Trino SSOT (fallback to frozen legacy Delta when Trino is unreachable).

Examples::

    python gold/scripts/run_parity_harness.py
    python gold/scripts/run_parity_harness.py --negative-control fact_player_round.kpr
    python gold/scripts/run_parity_harness.py --manifest path/to/manifest.json --as-of 2026-03-24
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

# scripts/ is not a package: make gold/ importable.
_GOLD_ROOT = Path(__file__).resolve().parents[1]
if str(_GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(_GOLD_ROOT))

from gold_pipeline.parity_harness import (  # noqa: E402
    PATHFINDER_METRIC_IDS,
    fingerprint_report_to_dict,
    iter_metric_cases,
    load_catalog,
    render_fingerprint_report,
    render_report,
    report_to_dict,
    run_fingerprint_percentile_check,
    run_pathfinder_harness,
)

_DEFAULT_MANIFEST = _GOLD_ROOT / "models" / "marts" / "gold_v2" / "pins" / "parity_snapshot_manifest.json"
_DEFAULT_CATALOG = _GOLD_ROOT / "catalog"


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--manifest", type=Path, default=_DEFAULT_MANIFEST)
    parser.add_argument("--catalog", type=Path, default=_DEFAULT_CATALOG)
    parser.add_argument("--as-of", dest="as_of", default=None, help="as-of date YYYY-MM-DD")
    parser.add_argument(
        "--metric",
        dest="metrics",
        action="append",
        default=None,
        help="Restrict to this metric id (repeatable); default runs the pathfinder slice.",
    )
    parser.add_argument(
        "--all-metrics",
        dest="all_metrics",
        action="store_true",
        default=False,
        help="Run every metric yielded by the catalog.",
    )
    parser.add_argument(
        "--negative-control",
        dest="negative_control",
        default=None,
        help="Mutate this metric's numerator and prove the harness fails on it.",
    )
    parser.add_argument("--json", type=Path, default=None, help="Write JSON report to this path.")
    parser.add_argument(
        "--fingerprint-check",
        dest="fingerprint_check",
        action="store_true",
        default=False,
        help="Run the PERCENT_RANK fingerprint pool check instead of the metric comparisons.",
    )
    parser.add_argument(
        "--no-legacy-fallback",
        dest="use_legacy_fallback",
        action="store_false",
        default=True,
        help="Disable legacy-gold fallback when Trino is unreachable.",
    )
    parser.add_argument(
        "--no-population-intersection",
        dest="population_intersection",
        action="store_false",
        default=True,
        help="Disable the match_id population intersection (M4.3 protocol default is ON).",
    )
    args = parser.parse_args(argv)

    if args.fingerprint_check:
        fp_report = run_fingerprint_percentile_check(
            manifest_path=args.manifest,
            catalog_dir=args.catalog,
            as_of_date=args.as_of,
        )
        print(render_fingerprint_report(fp_report))
        if args.json:
            args.json.parent.mkdir(parents=True, exist_ok=True)
            args.json.write_text(
                json.dumps(fingerprint_report_to_dict(fp_report), indent=2) + "\n",
                encoding="utf-8",
            )
            print(f"\nwrote JSON report to {args.json}")
        return 0 if fp_report.verdict == "PASS" else 1

    metric_ids = set(args.metrics) if args.metrics else None
    if args.all_metrics:
        # Derive the full metric set from the catalog — never hardcode KPI lists.
        _, _targets = load_catalog(args.catalog)
        catalog_ids = {c.metric_id for c in iter_metric_cases(_targets)}
        metric_ids = catalog_ids if metric_ids is None else (metric_ids | catalog_ids)
    if metric_ids is None and args.negative_control:
        # If only a negative control is given, run the slice including it.
        metric_ids = set(PATHFINDER_METRIC_IDS)

    report = run_pathfinder_harness(
        manifest_path=args.manifest,
        catalog_dir=args.catalog,
        as_of_date=args.as_of,
        metric_ids=metric_ids,
        use_legacy_fallback=args.use_legacy_fallback,
        negative_control_metric_id=args.negative_control,
        population_intersection=args.population_intersection,
    )

    print(render_report(report))

    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(
            json.dumps(report_to_dict(report), indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )
        print(f"\nwrote JSON report to {args.json}")

    # Exit non-zero when any case failed or was blocked, unless this is a
    # negative-control run where failure is the intended outcome.
    if args.negative_control:
        controlled = next(
            (r for r in report.results if r.metric_id == args.negative_control), None
        )
        if controlled is None:
            print(f"ERROR: negative-control metric {args.negative_control!r} was not run")
            return 2
        if controlled.verdict in {"pass", "known_delta"}:
            print(
                f"ERROR: negative-control metric {args.negative_control!r} passed unexpectedly "
                f"(verdict={controlled.verdict}, classification={controlled.classification})"
            )
            return 3
        print(
            f"negative-control succeeded: {args.negative_control!r} failed as intended "
            f"(verdict={controlled.verdict}, classification={controlled.classification})"
        )
        return 0

    return 0 if report.fail_count == 0 and report.blocked_count == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
