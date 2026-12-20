"""Offline structural guard for the gold_powerbi + semantic-contract port.

Fast, MinIO-free checks that guard the DuckDB port under
``dashboards/sql/evidence_views_duckdb/gold_powerbi/`` and the extended
``bootstrap_manifest.json`` against regression. Live behaviour (contract ALL-PASS,
check_health, forced-drift, 4.79M-row latency/memory) is proven separately by
``agent/scripts/benchmarks/gold_powerbi_contract_health_acceptance.py``.

Invariants asserted here:
  * file scope: 12 core + 2 sniper + 4 contract view files, 2 gold base + 4 gold_ml base.
  * no ``main.`` catalog prefix survives in any ported file.
  * no ``;`` inside a ``--`` comment (breaks the DuckDbQueryClient split-on-';' replay).
  * explicit CASTs preserved verbatim: per-view CAST count == the Trino source's.
  * contract expected-type map uses DuckDB type vocabulary (no ``timestamp(3)`` literal).
  * manifest sections have the right counts, ordering, and gold_ml gating.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
GOLD_DIR = REPO_ROOT / "gold"
PORTED_ROOT = REPO_ROOT / "dashboards" / "sql" / "evidence_views_duckdb"
GP_DIR = PORTED_ROOT / "gold_powerbi"
MANIFEST_PATH = PORTED_ROOT / "bootstrap_manifest.json"
SCRIPTS_DIR = REPO_ROOT / "dashboards" / "scripts"

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from gold_powerbi_duckdb_port import (  # noqa: E402
    CONTRACT_VIEWS,
    CORE_VIEW_ORDER,
    SNIPER_VIEWS,
    apply_physical_schema_fixes,
    port_gp_body,
    split_views,
)

DUCKDB_TYPES = {"varchar", "integer", "date", "timestamp", "timestamp with time zone", "double", "bigint", "boolean"}


def _core_sniper_sources() -> dict[str, str]:
    src = split_views((GOLD_DIR / "gold_powerbi_views.sql").read_text(encoding="utf-8"))
    src.update(split_views((GOLD_DIR / "gold_powerbi_sniper_views.sql").read_text(encoding="utf-8")))
    return src


def test_view_file_scope() -> None:
    view_files = {p.stem for p in GP_DIR.glob("v_*.sql")}
    assert view_files == set(CORE_VIEW_ORDER) | set(SNIPER_VIEWS) | set(CONTRACT_VIEWS)
    assert len(view_files) == 19
    assert {p.stem for p in (GP_DIR / "base").glob("gold_*.sql")} == {
        "gold_player_position_samples",
        "gold_objective_events",
    }
    assert len({p.stem for p in (GP_DIR / "base" / "gold_ml").glob("gold_*.sql")}) == 4


def test_no_main_catalog_prefix() -> None:
    # Only executable SQL matters -- the provenance header comment legitimately
    # mentions "strip 'main.' catalog".
    for path in GP_DIR.rglob("*.sql"):
        sql_lines = [
            ln for ln in path.read_text(encoding="utf-8").splitlines()
            if not ln.lstrip().startswith("--")
        ]
        body = "\n".join(sql_lines)
        assert not re.search(r"\bmain\.", body, re.IGNORECASE), f"{path} still has a main. prefix"


def test_no_semicolon_in_comments() -> None:
    # A ';' inside a '--' comment splits mid-comment in the DuckDbQueryClient replay.
    for path in GP_DIR.rglob("*.sql"):
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            stripped = line.lstrip()
            if stripped.startswith("--"):
                assert ";" not in stripped, f"{path}:{lineno} comment contains ';'"


def test_explicit_casts_preserved_verbatim() -> None:
    sources = _core_sniper_sources()
    for name in CORE_VIEW_ORDER + SNIPER_VIEWS:
        src_casts = len(re.findall(r"CAST\(", sources[name], re.IGNORECASE))
        ported = (GP_DIR / f"{name}.sql").read_text(encoding="utf-8")
        ported_casts = len(re.findall(r"CAST\(", ported, re.IGNORECASE))
        assert ported_casts == src_casts, (
            f"{name}: CAST count drift (source={src_casts}, ported={ported_casts})"
        )


def test_ported_bodies_are_catalog_strip_of_source() -> None:
    # Every core/sniper ported body must equal the pure transform of its source
    # (physical-schema fix included) -- the strongest re-derive guard.
    sources = _core_sniper_sources()
    for name in CORE_VIEW_ORDER + SNIPER_VIEWS:
        expected = apply_physical_schema_fixes(name, port_gp_body(sources[name]))
        ported = (GP_DIR / f"{name}.sql").read_text(encoding="utf-8")
        assert expected.strip() in ported, f"{name} body drifted from pure transform of source"


def test_contract_expected_types_are_duckdb_vocabulary() -> None:
    text = (GP_DIR / "v_semantic_contract_column_drift.sql").read_text(encoding="utf-8")
    assert "timestamp(3)" not in text.lower(), "Trino timestamp(3) literal leaked into the port"
    types = set(re.findall(r"\('[\w_]+',\s*'\w+',\s*'(\w+)'\)", text))
    assert types <= DUCKDB_TYPES, f"non-DuckDB type literal(s): {types - DUCKDB_TYPES}"


def test_contract_uses_duckdb_source_ports() -> None:
    leakage = (GP_DIR / "v_semantic_rejected_map_leakage.sql").read_text(encoding="utf-8")
    assert "delta_scan('s3://${OVH_S3_BUCKET}/silver/dq_rejected_maps')" in leakage
    assert "logs.gold_rejected_maps" not in leakage
    drift = (GP_DIR / "v_semantic_contract_column_drift.sql").read_text(encoding="utf-8")
    assert "information_schema.columns" in drift


def test_contract_ports_omit_catalog_owned_tables() -> None:
    # Schema SSOT for these is the catalog manifests, not the semantic contract.
    for view in (
        "v_semantic_contract_column_drift",
        "v_semantic_rejected_map_leakage",
        "v_identity_coverage_report",
    ):
        text = (GP_DIR / f"{view}.sql").read_text(encoding="utf-8")
        for table in ("fact_weapon_usage", "fact_team_round", "fact_player_round"):
            assert table not in text, f"{view} still references {table}"


def test_manifest_sections() -> None:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    # The original invariants are untouched, +1 for the agent_team_rank_asof
    # delta_scan wrapper (a legitimate new physical gold entry, not
    # gold_*-prefixed since it backs the agent_views opponent-tier bridge
    # rather than one of the ten evidence_views-referenced match_date marts).
    assert len(manifest["gold"]) == 11
    assert len(manifest["views"]) == 22
    # gold_powerbi port sections.
    assert [e["name"] for e in manifest["gold_powerbi_views"]] == CORE_VIEW_ORDER
    assert [e["name"] for e in manifest["contract_views"]] == CONTRACT_VIEWS
    assert len(manifest["gold_powerbi_base"]) == 2
    assert len(manifest["gold_ml_base"]) == 4
    assert [e["name"] for e in manifest["gold_powerbi_sniper"]] == SNIPER_VIEWS
    for e in manifest["gold_ml_base"] + manifest["gold_powerbi_sniper"]:
        assert e.get("gold_ml_gated") is True


def test_manifest_gold_powerbi_layer_topologically_ordered() -> None:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    seen: set[str] = set()
    # Replay closure order for the contract-critical health bootstrap.
    for layer in ("gold_powerbi_base", "gold_powerbi_views", "contract_views"):
        for entry in manifest[layer]:
            for dep in entry["depends_on"]:
                assert dep in seen, f"{entry['name']} depends on {dep} not yet created"
            seen.add(entry["name"])
    assert set(CORE_VIEW_ORDER) | set(CONTRACT_VIEWS) <= seen


def test_manifest_files_exist() -> None:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    for layer in (
        "gold_powerbi_base", "gold_powerbi_views", "contract_views",
        "gold_ml_base", "gold_powerbi_sniper",
    ):
        for entry in manifest[layer]:
            assert (PORTED_ROOT / entry["file"]).is_file(), f"missing {entry['file']}"
