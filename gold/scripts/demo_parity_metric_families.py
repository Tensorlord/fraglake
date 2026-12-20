#!/usr/bin/env python3
"""Parity demo: one KPI per metric family, re-derived live on both layers.

Selects one metric per semantic family from the canonical catalog, re-derives
each on BOTH layers at the pinned parity snapshot (same population-intersection
protocol as the M4.3 harness), runs the parity harness over just this slice for
verdicts, and prints a compact demo table: metric_id, family, a sample of
per-grain gold_v2 vs legacy values, and the harness verdict.

Demo slice (all PASS in the full-catalog parity reconciliation):

- ratio:           fact_match_player.kdr
- rate:            fact_player_round.kast_rate
- distribution:    fact_trade.trade_speed_distribution
- percentile/rank: fact_weapon_usage.headshot_leaderboard

Example::

    python gold/scripts/demo_parity_metric_families.py
    python gold/scripts/demo_parity_metric_families.py --json tmp/demo_parity_metric_families_output.json
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

# scripts/ is not a package: make gold/ importable.
_GOLD_ROOT = Path(__file__).resolve().parents[1]
if str(_GOLD_ROOT) not in sys.path:
    sys.path.insert(0, str(_GOLD_ROOT))

from gold_pipeline.parity_harness import (  # noqa: E402
    GOLD_V2_LAYER,
    KNOWN_LAYERS,
    LEGACY_GOLD_LAYER,
    build_gold_v2_sql,
    build_legacy_sql,
    iter_metric_cases,
    load_catalog,
    policy_sql_constants,
    run_pathfinder_harness,
)
from gold_pipeline.pinned_reads import load_manifest  # noqa: E402

_DEFAULT_MANIFEST = _GOLD_ROOT / "models" / "marts" / "gold_v2" / "pins" / "parity_snapshot_manifest.json"
_DEFAULT_CATALOG = _GOLD_ROOT / "catalog"

# One KPI per semantic family; every pick is catalog-derived at runtime (the
# metric must exist in the catalog or the demo aborts) — nothing here hardcodes
# formulas, thresholds, or expected values.
DEMO_METRIC_IDS: dict[str, str] = {
    "ratio": "fact_match_player.kdr",
    "rate": "fact_player_round.kast_rate",
    "distribution": "fact_trade.trade_speed_distribution",
    "percentile/rank": "fact_weapon_usage.headshot_leaderboard",
}

_SAMPLE_ROWS = 3  # per-grain sample rows shown per metric in the demo output


def _resolve_as_of(manifest: dict[str, Any]) -> str:
    """Mirror the harness as-of resolution: min of per-layer coverage ceilings,
    excluding the pipeline smoke-probe table (never a KPI source)."""
    from gold_pipeline.parity_harness import _SMOKE_PROBE_TABLE

    ceilings: list[str] = []
    for layer in KNOWN_LAYERS:
        dates = [
            entry["max_match_date"]
            for table_name, entry in manifest["layers"][layer]["tables"].items()
            if entry.get("max_match_date") and table_name != _SMOKE_PROBE_TABLE
        ]
        if not dates:
            raise RuntimeError(f"manifest layer {layer!r} contains no max_match_date")
        ceilings.append(max(dates))
    return min(ceilings)


def _sample_values(
    con: Any,
    target: Any,
    metric: Any,
    manifest: dict[str, Any],
    *,
    as_of_date: str,
    constants: dict[str, str],
) -> list[dict[str, Any]]:
    """Re-derive one metric on both layers and join per-grain sample values.

    Uses the same population-intersection protocol as the M4.3 harness so the
    demoed values are exactly what the parity comparison saw.
    """
    from gold_pipeline.parity_harness import _LEGACY_TABLE_MAP, _register_layer_table

    gold_v2_table = target.relation.split("/")[-1]
    legacy_table = _LEGACY_TABLE_MAP.get(target.name)
    _register_layer_table(con, gold_v2_table, GOLD_V2_LAYER, manifest, "gold_v2_src")
    try:
        left_where = None
        right_where = None
        if legacy_table is not None:
            _register_layer_table(con, legacy_table, LEGACY_GOLD_LAYER, manifest, "legacy_src")
            left_where = "match_id IN (SELECT match_id FROM legacy_src)"
            right_where = "match_id IN (SELECT match_id FROM gold_v2_src)"
        try:
            v2_sql = build_gold_v2_sql(
                target, metric, as_of_date=as_of_date, constants=constants,
                extra_where=left_where,
            )
            legacy_sql = build_legacy_sql(
                target, metric, as_of_date=as_of_date, constants=constants,
                extra_where=right_where,
            )
            left = con.execute(v2_sql).fetchdf().to_dict("records")
            right = con.execute(legacy_sql).fetchdf().to_dict("records") if legacy_sql else []
        finally:
            if legacy_table is not None:
                con.execute("DROP VIEW IF EXISTS legacy_src")
    finally:
        con.execute("DROP VIEW IF EXISTS gold_v2_src")

    right_by_key = {r.get("grain_key"): r.get("metric_value") for r in right}
    # Deterministic sample: highest-valued grain rows, ties broken by key.
    left_sorted = sorted(
        left,
        key=lambda r: (
            -(r.get("metric_value") if r.get("metric_value") is not None else float("-inf")),
            str(r.get("grain_key")),
        ),
    )
    sample = []
    for row in left_sorted[:_SAMPLE_ROWS]:
        sample.append(
            {
                "grain_key": row.get("grain_key"),
                "gold_v2_value": row.get("metric_value"),
                "legacy_value": right_by_key.get(row.get("grain_key")),
            }
        )
    return sample


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--manifest", type=Path, default=_DEFAULT_MANIFEST)
    parser.add_argument("--catalog", type=Path, default=_DEFAULT_CATALOG)
    parser.add_argument("--json", type=Path, default=None, help="Write demo output as JSON.")
    args = parser.parse_args(argv)

    import duckdb  # lazy: module import must stay CI-safe (test_scripts_importable)

    manifest = load_manifest(args.manifest)
    policies, targets = load_catalog(args.catalog)
    constants = policy_sql_constants(policies)
    as_of_date = _resolve_as_of(manifest)

    metric_ids = set(DEMO_METRIC_IDS.values())
    cases = {c.metric_id: c for c in iter_metric_cases(targets) if c.metric_id in metric_ids}
    missing = metric_ids - set(cases)
    if missing:
        print(f"ERROR: demo metrics missing from catalog: {sorted(missing)}")
        return 2

    # Verdicts come from the harness itself over exactly this slice.
    report = run_pathfinder_harness(
        manifest_path=args.manifest,
        catalog_dir=args.catalog,
        metric_ids=metric_ids,
    )
    verdicts = {r.metric_id: r for r in report.results}

    con = duckdb.connect()
    demo_metrics: list[dict[str, Any]] = []
    try:
        for family, metric_id in DEMO_METRIC_IDS.items():
            case = cases[metric_id]
            target = next(t for t in targets if t.name == case.target_name)
            metric = next(
                m for m in target.metrics
                if f"{target.name}.{m['name']}" == metric_id
            )
            sample = _sample_values(
                con, target, metric, manifest, as_of_date=as_of_date, constants=constants,
            )
            r = verdicts[metric_id]
            demo_metrics.append(
                {
                    "family": family,
                    "metric_id": metric_id,
                    "verdict": r.verdict,
                    "matched_rows": r.matched_rows,
                    "mismatched_rows": r.mismatched_rows,
                    "sample": sample,
                }
            )
    finally:
        con.close()

    # Compact human-readable demo output.
    lines = [
        "=" * 72,
        f"Parity demo: {len(DEMO_METRIC_IDS)} KPIs across families, re-derived live",
        "=" * 72,
        f"as_of snapshot: {as_of_date} (pinned parity manifest)",
        f"manifest:       {args.manifest}",
        "",
    ]
    for m in demo_metrics:
        lines.append(f"[{m['family']:16}] {m['metric_id']}")
        lines.append(
            f"  verdict={m['verdict']} matched={m['matched_rows']} "
            f"mismatched={m['mismatched_rows']}"
        )
        for s in m["sample"]:
            lines.append(
                f"  grain={s['grain_key']!s:>12}  gold_v2={s['gold_v2_value']}  "
                f"legacy={s['legacy_value']}"
            )
        lines.append("")
    overall = "PASS" if all(m["verdict"] == "pass" for m in demo_metrics) else "MIXED"
    lines.append(f"OVERALL: {overall} ({report.pass_count}/{report.cases_run} pass)")
    print("\n".join(lines))

    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "as_of_date": as_of_date,
            "metrics": demo_metrics,
            "overall": overall,
        }
        args.json.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
        print(f"\nwrote JSON demo output to {args.json}")

    return 0 if overall == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
