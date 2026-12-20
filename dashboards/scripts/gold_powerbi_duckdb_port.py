#!/usr/bin/env python3
"""Port the Trino-dialect gold_powerbi serving family + semantic-contract views to DuckDB.

SSOT port, later extended to validate the gold_v2 mart
surface. Mirrors the evidence_views port pattern but for the ``gold_powerbi``
serving schema and its semantic-contract validation views. The generated files live
under ``dashboards/sql/evidence_views_duckdb/gold_powerbi/`` (a SEPARATE subdirectory so
the sync-guard globs -- ``PORTED_DIR/v_*.sql`` and ``PORTED_DIR/gold/`` --
never pick them up and their pinned counts stay valid).

Transforms applied (and NOTHING else -- explicit CASTs are contract-bearing and
are preserved verbatim):

  gold_powerbi views (gold/gold_powerbi_views.sql + gold/gold_powerbi_sniper_views.sql)
    * ``CREATE SCHEMA IF NOT EXISTS main.gold_powerbi`` -> per-file
      ``create schema if not exists gold_powerbi;`` header
    * ``main.gold_powerbi.`` -> ``gold_powerbi.``
    * ``main.gold_ml.``      -> ``gold_ml.``
    * ``main.gold.``         -> ``gold.``

  semantic-contract views (gold/pipeline/sql/powerbi_semantic_contract_validation.sql)
    * ``main.gold_powerbi.``            -> ``gold_powerbi.``
    * ``main.gold_v2.``                 -> ``gold_v2.``
    * ``main.gold.``                    -> ``gold.``
    * ``main.information_schema.``      -> ``information_schema.``  (DuckDB per-catalog system schema)
    * ``main.logs.gold_rejected_maps``  -> ``delta_scan('s3://${OVH_S3_BUCKET}/silver/dq_rejected_maps')``
    * ``v_semantic_contract_column_drift`` expected_columns VALUES block is REGENERATED
      from the Trino SSOT contract with Trino-to-DuckDB type vocabulary mapping
      (``timestamp(3) with time zone`` -> ``timestamp``, etc.). The (view, column)
      pair set is preserved exactly from the SSOT.

Usage:
    <venv>/Scripts/python.exe dashboards/scripts/gold_powerbi_duckdb_port.py
"""

from __future__ import annotations

import json
import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
GOLD_DIR = REPO_ROOT / "gold"
SRC_CORE = GOLD_DIR / "gold_powerbi_views.sql"
SRC_SNIPER = GOLD_DIR / "gold_powerbi_sniper_views.sql"
SRC_CONTRACT = GOLD_DIR / "pipeline" / "sql" / "powerbi_semantic_contract_validation.sql"

PORTED_ROOT = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb"
OUT_DIR = PORTED_ROOT / "gold_powerbi"
MANIFEST_PATH = PORTED_ROOT / "bootstrap_manifest.json"

# ${OVH_S3_BUCKET} stays in the generated SQL; whoever replays it binds the lake bucket.
REJECTED_MAPS_DELTA_PATH = "s3://${OVH_S3_BUCKET}/silver/dq_rejected_maps"

# Canonical column-drift view order (matches the Trino contract's VALUES block order).
CORE_VIEW_ORDER = [
    "v_dim_match",
    "v_match_team_summary",
    "v_match_player_summary",
    "v_team_round_stats",
    "v_player_round_stats",
    "v_player_position_samples",
    "v_player_position_samples_wide",
    "v_player_position_tendencies",
    "v_opening_duels",
    "v_objective_events",
    "v_economy_round",
    "v_utility_impact",
]
SNIPER_VIEWS = ["v_sniper_player_map_features", "v_sniper_feature_freshness"]
CONTRACT_VIEWS = [
    "v_semantic_contract_column_drift",
    "v_semantic_rejected_map_leakage",
    "v_semantic_position_sample_quality",
    "v_identity_coverage_report",
    "v_semantic_contract_validation_summary",
]

# view -> intra-gold_powerbi view dependencies (for manifest topo-order).
GP_DEPENDS = {
    "v_player_position_samples_wide": ["v_player_position_samples"],
}
CONTRACT_DEPENDS = {
    "v_semantic_contract_validation_summary": [
        "v_semantic_contract_column_drift",
        "v_semantic_rejected_map_leakage",
        "v_semantic_position_sample_quality",
    ],
}

_CREATE_RE = re.compile(r"CREATE OR REPLACE VIEW\s+main\.gold_powerbi\.(\w+)", re.IGNORECASE)

# ---------------------------------------------------------------------------
# Physical-schema adaptations (documented deviations from a pure catalog-strip).
#
# The Trino gold_powerbi source view v_economy_round reads `team_side` and
# `team_clan_name` from main.gold.gold_economy_round, but the ACTUAL gold mart
# (gold/models/marts/gold/gold_economy_round.py final SELECT, and the disabled
# Trino variant) produces `team` and `clan_name` -- NOT team_side/team_clan_name.
# The physical Delta table in the lake confirms this (columns: team, clan_name).
# The Trino source is therefore latently broken for this one view; a faithful
# catalog-strip port would fail to CREATE against real gold.
#
# The fix reads the columns that actually exist (`team`, `clan_name`) while
# emitting the EXACT contract-required OUTPUT columns/types (`team`, `clan_name`
# as varchar). Output contract is unchanged -> the semantic contract is NOT
# weakened; drift detection is preserved (if gold_economy_round.team is later
# renamed, the CREATE fails and missing_expected_column fires).
# ---------------------------------------------------------------------------
PHYSICAL_SCHEMA_FIXES: dict[str, list[tuple[str, str]]] = {
    "v_economy_round": [
        ("CAST(team_side AS varchar) AS team", "CAST(team AS varchar) AS team"),
        ("CAST(team_clan_name AS varchar) AS clan_name", "CAST(clan_name AS varchar) AS clan_name"),
    ],
}

# Trino type vocabulary in the SSOT -> DuckDB type vocabulary in the ported VALUES block.
TRINO_TO_DUCKDB_TYPE: dict[str, str] = {
    "varchar": "varchar",
    "integer": "integer",
    "bigint": "bigint",
    "double": "double",
    "date": "date",
    "boolean": "boolean",
    "timestamp(3)": "timestamp",
    "timestamp(3) with time zone": "timestamp with time zone",
}


def apply_physical_schema_fixes(name: str, body: str) -> str:
    for old, new in PHYSICAL_SCHEMA_FIXES.get(name, []):
        if body.count(old) != 1:
            raise RuntimeError(
                f"physical-schema fix for {name}: expected exactly one occurrence of "
                f"{old!r}, found {body.count(old)}"
            )
        body = body.replace(old, new)
    return body


def split_views(text: str) -> dict[str, str]:
    """Split a source file into {view_name: single-statement chunk} (up to first ';')."""
    chunks = re.split(r"(?=^CREATE OR REPLACE VIEW )", text, flags=re.MULTILINE)
    out: dict[str, str] = {}
    for chunk in chunks:
        m = _CREATE_RE.search(chunk)
        if not m:
            continue
        name = m.group(1)
        body = chunk[: chunk.index(";") + 1]  # single statement, first ';' terminates
        out[name] = body.rstrip() + "\n"
    return out


def port_gp_body(body: str) -> str:
    body = re.sub(r"\bmain\.gold_powerbi\.", "gold_powerbi.", body, flags=re.IGNORECASE)
    body = re.sub(r"\bmain\.gold_ml\.", "gold_ml.", body, flags=re.IGNORECASE)
    body = re.sub(r"\bmain\.gold\.", "gold.", body, flags=re.IGNORECASE)
    return body


def port_contract_body(body: str) -> str:
    body = re.sub(r"\bmain\.gold_powerbi\.", "gold_powerbi.", body, flags=re.IGNORECASE)
    body = re.sub(r"\bmain\.gold_v2\.", "gold_v2.", body, flags=re.IGNORECASE)
    body = re.sub(r"\bmain\.information_schema\.", "information_schema.", body, flags=re.IGNORECASE)
    body = re.sub(
        r"\bmain\.logs\.gold_rejected_maps\b",
        f"delta_scan('{REJECTED_MAPS_DELTA_PATH}')",
        body,
        flags=re.IGNORECASE,
    )
    body = re.sub(r"\bmain\.gold\.", "gold.", body, flags=re.IGNORECASE)
    return body


def parse_trino_expected_typed_pairs(contract_body: str) -> list[tuple[str, str, str]]:
    """Parse the Trino contract's VALUES rows -> [(view, column, trino_type)]."""
    rows: list[tuple[str, str, str]] = []
    for m in re.finditer(r"\('(\w+)',\s*'(\w+)',\s*'([^']+)'\)", contract_body):
        rows.append((m.group(1), m.group(2), m.group(3)))
    return rows


def duckdb_type(trino_type: str) -> str:
    key = trino_type.strip().lower()
    if key not in TRINO_TO_DUCKDB_TYPE:
        raise RuntimeError(f"No DuckDB type mapping for Trino type {trino_type!r}")
    return TRINO_TO_DUCKDB_TYPE[key]


def build_values_block(expected_rows: list[tuple[str, str, str]]) -> str:
    """Rebuild the VALUES block using DuckDB type vocabulary."""
    lines: list[str] = []
    prev_view: str | None = None
    for i, (view, col, trino_type_str) in enumerate(expected_rows):
        comma = "," if i < len(expected_rows) - 1 else ""
        dtype = duckdb_type(trino_type_str)
        if prev_view is not None and view != prev_view:
            lines.append("")
        lines.append(f"    ('{view}', '{col}', '{dtype}'){comma}")
        prev_view = view
    return "\n".join(lines)


def inject_expected_columns(column_drift_body: str, values_block: str) -> str:
    pattern = re.compile(
        r"(VALUES\n).*?(\n\s*\) AS expected\(view_name, column_name, expected_data_type\))",
        re.DOTALL,
    )
    new, n = pattern.subn(rf"\g<1>{values_block}\g<2>", column_drift_body)
    if n != 1:
        raise RuntimeError(f"expected exactly one VALUES block to replace, found {n}")
    return new


HEADER = (
    "-- ===========================================================================\n"
    "-- DuckDB port of gold_powerbi.{name}\n"
    "-- SSOT: generated by dashboards/scripts/gold_powerbi_duckdb_port.py from\n"
    "--   {src}\n"
    "-- Transforms: strip 'main.' catalog (explicit CASTs preserved verbatim).\n"
    "-- ===========================================================================\n"
    "create schema if not exists gold_powerbi;\n\n"
)


def write_view(name: str, body: str, src: str) -> None:
    (OUT_DIR / f"{name}.sql").write_text(
        HEADER.format(name=name, src=src) + body, encoding="utf-8"
    )


def build_manifest_sections() -> dict:
    gp_base = [
        {"schema": "gold", "name": "gold_player_position_samples",
         "file": "gold_powerbi/base/gold_player_position_samples.sql", "depends_on": []},
        {"schema": "gold", "name": "gold_objective_events",
         "file": "gold_powerbi/base/gold_objective_events.sql", "depends_on": []},
    ]
    gp_views = [
        {"schema": "gold_powerbi", "name": n,
         "file": f"gold_powerbi/{n}.sql", "depends_on": GP_DEPENDS.get(n, [])}
        for n in CORE_VIEW_ORDER
    ]
    contract = [
        {"schema": "gold_powerbi", "name": n,
         "file": f"gold_powerbi/{n}.sql", "depends_on": CONTRACT_DEPENDS.get(n, [])}
        for n in CONTRACT_VIEWS
    ]
    gold_ml_base = [
        {"schema": "gold_ml", "name": t,
         "file": f"gold_powerbi/base/gold_ml/{t}.sql", "depends_on": [], "gold_ml_gated": True}
        for t in [
            "gold_sniper_recent_form_l5_maps",
            "gold_sniper_map_specific_form_prev_maps",
            "gold_sniper_role_share_prev_maps",
            "gold_sniper_team_economy_prev_maps",
        ]
    ]
    sniper = [
        {"schema": "gold_powerbi", "name": n,
         "file": f"gold_powerbi/{n}.sql", "depends_on": [], "gold_ml_gated": True}
        for n in SNIPER_VIEWS
    ]
    return {
        "gold_powerbi_base": gp_base,
        "gold_powerbi_views": gp_views,
        "contract_views": contract,
        "gold_ml_base": gold_ml_base,
        "gold_powerbi_sniper": sniper,
    }


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    core_src = split_views(SRC_CORE.read_text(encoding="utf-8"))
    sniper_src = split_views(SRC_SNIPER.read_text(encoding="utf-8"))
    contract_src = split_views(SRC_CONTRACT.read_text(encoding="utf-8"))

    assert set(core_src) == set(CORE_VIEW_ORDER), f"core view set drift: {set(core_src)}"
    assert set(sniper_src) == set(SNIPER_VIEWS), f"sniper view set drift: {set(sniper_src)}"
    assert set(contract_src) == set(CONTRACT_VIEWS), f"contract view set drift: {set(contract_src)}"

    ported_core = {
        n: apply_physical_schema_fixes(n, port_gp_body(b)) for n, b in core_src.items()
    }
    ported_sniper = {n: port_gp_body(b) for n, b in sniper_src.items()}

    # --- AC3: SSOT-driven expected-type map, mapped to DuckDB vocabulary ----------
    trino_expected_rows = parse_trino_expected_typed_pairs(
        contract_src["v_semantic_contract_column_drift"]
    )
    values_block = build_values_block(trino_expected_rows)
    print(f"[ssot] {len(trino_expected_rows)} expected (view, column) pairs -> DuckDB type map")

    # --- write ported view files -------------------------------------------------
    for n, b in ported_core.items():
        write_view(n, b, "gold/gold_powerbi_views.sql")
    for n, b in ported_sniper.items():
        write_view(n, b, "gold/gold_powerbi_sniper_views.sql")

    column_drift = inject_expected_columns(
        port_contract_body(contract_src["v_semantic_contract_column_drift"]), values_block
    )
    write_view("v_semantic_contract_column_drift", column_drift,
               "gold/pipeline/sql/powerbi_semantic_contract_validation.sql")
    for n in CONTRACT_VIEWS[1:]:
        write_view(n, port_contract_body(contract_src[n]),
                   "gold/pipeline/sql/powerbi_semantic_contract_validation.sql")

    # --- extend the bootstrap manifest -------------------------------------------
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    sections = build_manifest_sections()
    manifest.update(sections)
    manifest["$gold_powerbi_note"] = (
        "gold_powerbi (T4/C2) + semantic-contract layer. Health-check replay "
        "order: gold -> gold_powerbi_base -> gold_powerbi_views -> contract_views. The "
        "gold_ml_base + gold_powerbi_sniper sections are gold_ml-GATED (the warehouse/gold_ml/* "
        "sniper marts are not materialized locally) and are EXCLUDED from the default "
        "health bootstrap; include them only once gold_ml is published."
    )
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    n_files = len(CORE_VIEW_ORDER) + len(SNIPER_VIEWS) + len(CONTRACT_VIEWS)
    print(f"[write] {n_files} ported view files -> {OUT_DIR}")
    print(f"[manifest] extended {MANIFEST_PATH} with 5 sections")


if __name__ == "__main__":
    main()
