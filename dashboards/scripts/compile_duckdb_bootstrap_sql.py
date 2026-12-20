#!/usr/bin/env python3
"""Compile the evidence_views_duckdb bootstrap_manifest.json into a single replay .sql.

The agent's ``DuckDbQueryClient`` replays ONE SQL file path
(``QueryEngineSettings.duckdb_bootstrap_manifest``): it reads the file and splits
on top-level ``;``. The manifest, however, is a JSON index of ordered per-view
``.sql`` files. This script resolves the manifest into that single replay file, in
dependency-safe order, so a deployment (or the health check) can point the
client at real bootstrap DDL. The output keeps the ``${OVH_S3_BUCKET}`` token of the view
files: the client binds its configured lake bucket when it replays the file.

Default layer order (the contract-critical closure for the semantic-contract health
check):

    gold  ->  gold_powerbi_base  ->  gold_powerbi_views  ->  contract_views

``--include-evidence-views`` also emits the ``views`` layer (for a full W08
serving bootstrap). ``--include-gold-ml`` appends the gold_ml-gated
``gold_ml_base`` + ``gold_powerbi_sniper`` layers -- ONLY valid once the
``warehouse/gold_ml/*`` sniper marts are materialized (they are NOT locally, so the
default excludes them; including them otherwise makes the replay fail at CREATE VIEW).

Usage:
    python dashboards/scripts/compile_duckdb_bootstrap_sql.py --out <path.sql>
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PORTED_ROOT = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb"
MANIFEST_PATH = PORTED_ROOT / "bootstrap_manifest.json"

DEFAULT_LAYERS = ["gold", "gold_powerbi_base", "gold_powerbi_views", "contract_views"]
EVIDENCE_LAYER = "views"
# Agent-marts thin-alias layer over EVIDENCE_LAYER; only meaningful
# alongside it (its two entries select from evidence_views.v_*), so it is only
# ever included together with EVIDENCE_LAYER below, never standalone.
AGENT_LAYER = "agent_views"
GOLD_ML_LAYERS = ["gold_ml_base", "gold_powerbi_sniper"]


def compile_sql(layers: list[str]) -> str:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    parts: list[str] = []
    for layer in layers:
        entries = manifest.get(layer)
        if not entries:
            continue
        parts.append(f"-- ================ layer: {layer} ================")
        for entry in entries:
            sql_path = PORTED_ROOT / entry["file"]
            body = sql_path.read_text(encoding="utf-8").rstrip()
            # Guard the DuckDbQueryClient split-on-';' replay footgun: a ';' inside a
            # '--' comment splits mid-comment and the tail parses as broken SQL. Fail
            # loudly here rather than cryptically at replay time.
            for lineno, line in enumerate(body.splitlines(), start=1):
                stripped = line.lstrip()
                if stripped.startswith("--") and ";" in stripped:
                    raise RuntimeError(
                        f"{entry['file']}:{lineno}: comment line contains ';' which breaks "
                        f"the DuckDbQueryClient split-on-';' bootstrap replay: {line!r}"
                    )
            if not body.endswith(";"):
                body += ";"
            parts.append(f"-- {entry['schema']}.{entry['name']}  <- {entry['file']}")
            parts.append(body)
            parts.append("")
    return "\n".join(parts) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--include-evidence-views", action="store_true")
    ap.add_argument("--include-gold-ml", action="store_true")
    args = ap.parse_args()

    layers = list(DEFAULT_LAYERS)
    if args.include_evidence_views:
        # evidence_views (+ the agent_views alias layer over it) come
        # after the shared gold layer, before gold_powerbi.
        layers = [
            "gold",
            EVIDENCE_LAYER,
            AGENT_LAYER,
            "gold_powerbi_base",
            "gold_powerbi_views",
            "contract_views",
        ]
    if args.include_gold_ml:
        layers = layers + GOLD_ML_LAYERS

    sql = compile_sql(layers)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(sql, encoding="utf-8")
    n_stmts = sql.count("CREATE OR REPLACE VIEW")
    print(f"wrote {args.out} ({len(sql):,} bytes, {n_stmts} CREATE OR REPLACE VIEW, layers={layers})")


if __name__ == "__main__":
    main()
