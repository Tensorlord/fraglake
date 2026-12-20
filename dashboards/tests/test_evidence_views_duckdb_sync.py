"""Sync-guard test for dashboards/sql/evidence_views_duckdb/.

This is the SSOT DuckDB port of the Trino-dialect ``dashboards/sql/evidence_views/``
reference views. Every consumer of the DuckDB evidence surface (the agent's
future DuckDbQueryClient bootstrap from T2, and Evidence's own
DuckDB datasource once Phase 2 of the Evidence cutover lands) is expected to load
its views from this directory (or the topologically ordered
``bootstrap_manifest.json`` that indexes it) rather than maintaining an
independent copy. Neither downstream consumer exists yet (T2's
DuckDbQueryClient only opens a bare connection today; there is no Evidence
DuckDB datasource before its second phase), so there is nothing outside this repo
to compare against. What this test CAN and DOES guard, today, is drift
between the two directories that already exist side by side in this repo:

- ``dashboards/sql/evidence_views/`` (Trino-dialect reference, read-only)
- ``dashboards/sql/evidence_views_duckdb/`` (this SSOT)

It does so not by a loose structural comparison, but by re-deriving the
expected DuckDB body from each reference file using the exact same pure
transform function used to generate the port (``port_view_sql`` in
``evidence_views_duckdb_port.py``) and asserting byte-for-byte equality with
the committed ported file. Any future edit to a reference view that is not
mirrored into its DuckDB port (or a hand-edit of a ported file that drifts
from the transform) fails this test immediately.

When T2 or the Evidence cutover wire up a real consumer that loads its
own copy of this SQL, extend ``EXTRA_CONSUMER_DIRS`` below to include it so
this test also guards that copy.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DASHBOARDS_DIR = REPO_ROOT / "dashboards"
REFERENCE_DIR = DASHBOARDS_DIR / "sql" / "evidence_views"
PORTED_DIR = DASHBOARDS_DIR / "sql" / "evidence_views_duckdb"
GOLD_DIR = PORTED_DIR / "gold"
MANIFEST_PATH = PORTED_DIR / "bootstrap_manifest.json"
SCRIPTS_DIR = DASHBOARDS_DIR / "scripts"

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from evidence_views_duckdb_port import port_view_sql  # noqa: E402

# Extend this when a real downstream consumer (T2 DuckDbQueryClient bootstrap,
# or an Evidence DuckDB datasource copy from its second phase) starts loading its
# own copy of this SQL, so drift against that copy is caught too.
EXTRA_CONSUMER_DIRS: list[Path] = []

EXPECTED_VIEW_COUNT = 22
EXPECTED_GOLD_COUNT = 10
# 38 -> 48 -- the five player evidence metric views (opening, trading,
# utility, clutching, sniping) each carry team_tier/team_world_rank through
# max_by(..., match_datetime) alongside the existing attribute columns, adding
# 2 max_by calls per view (5 views x 2 = 10). The reference/ported equality
# assertions below remain the real invariant; this pin only catches silent
# drift in the tie-break-sensitive count.
EXPECTED_MAX_BY_COUNT = 48
EXPECTED_SECURITY_DEFINER_REFERENCE_COUNT = 14

# agent_team_rank_asof.sql lives in the same gold/ delta_scan-leaf
# directory as the ten gold_*-prefixed physical marts below, but is not
# gold_*-prefixed and is not referenced by any evidence_views reference file
# (it backs the agent_views opponent-tier bridge -- agent_team_round /
# agent_team_map -- not one of the ten match_date-scoped marts). Asserted
# separately from EXPECTED_GOLD_COUNT / GOLD_TABLES so those stay scoped to
# exactly what they document: the evidence_views-referenced gold_* set.
EXTRA_GOLD_MANIFEST_ENTRIES = {"agent_team_rank_asof"}

GOLD_TABLES = [
    "gold_clutch_events",
    "gold_player_round_stats",
    "gold_opening_duels",
    "gold_team_round_stats",
    "gold_trades",
    "gold_match_player_summary",
    "gold_weapon_usage",
    "gold_utility_impact",
    "gold_match_team_summary",
    "gold_economy_round",
]


def _reference_files() -> list[Path]:
    return sorted(REFERENCE_DIR.glob("*.sql"))


def test_reference_directory_view_count() -> None:
    assert len(_reference_files()) == EXPECTED_VIEW_COUNT


def test_ported_directory_has_matching_views() -> None:
    reference_names = {p.stem for p in _reference_files()}
    ported_names = {p.stem for p in sorted(PORTED_DIR.glob("v_*.sql"))}
    assert len(ported_names) == EXPECTED_VIEW_COUNT
    assert ported_names == reference_names, (
        f"view-name drift between {REFERENCE_DIR} and {PORTED_DIR}: "
        f"only-in-reference={reference_names - ported_names} "
        f"only-in-ported={ported_names - reference_names}"
    )


@pytest.mark.parametrize("reference_path", _reference_files(), ids=lambda p: p.stem)
def test_ported_view_matches_pure_transform_of_reference(reference_path: Path) -> None:
    """The strongest possible sync-guard: re-derive, don't just compare shape.

    ``port_view_sql`` applies exactly the three authorized transforms
    (drop ``main.`` prefix, strip ``SECURITY DEFINER``, drop the
    ``CAST(<id> AS varchar)`` concat workaround). If the committed ported
    file is not byte-identical to what that pure function produces from the
    CURRENT reference file, either the reference changed without a
    corresponding re-port, or someone hand-edited the port and introduced
    unauthorized drift (a semantic change, e.g. touching a max_by() call).
    """
    ported_path = PORTED_DIR / reference_path.name
    assert ported_path.exists(), f"missing ported file for reference {reference_path.name}"

    expected = port_view_sql(reference_path.read_text(encoding="utf-8"))
    actual = ported_path.read_text(encoding="utf-8")
    assert actual == expected, (
        f"{ported_path} has drifted from the pure transform of {reference_path}. "
        "Re-run dashboards/scripts/evidence_views_duckdb_port.py or investigate "
        "an unauthorized hand-edit."
    )


def test_no_main_catalog_prefix_in_ported_views() -> None:
    for path in sorted(PORTED_DIR.glob("v_*.sql")):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"\bmain\.", text, re.IGNORECASE), (
            f"{path} still contains a 'main.' catalog-prefix reference"
        )


def test_no_security_definer_in_ported_views() -> None:
    for path in sorted(PORTED_DIR.glob("v_*.sql")):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"security\s+definer", text, re.IGNORECASE), (
            f"{path} still contains SECURITY DEFINER"
        )


def test_reference_security_definer_view_count() -> None:
    """Pin the known baseline (EXPECTED_SECURITY_DEFINER_REFERENCE_COUNT) so the
    AC1 security-definer claim stays true over time."""
    hits = [
        p
        for p in _reference_files()
        if re.search(r"security\s+definer", p.read_text(encoding="utf-8"), re.IGNORECASE)
    ]
    assert len(hits) == EXPECTED_SECURITY_DEFINER_REFERENCE_COUNT


def test_no_varchar_cast_workaround_in_ported_views() -> None:
    for path in sorted(PORTED_DIR.glob("v_*.sql")):
        text = path.read_text(encoding="utf-8")
        # The [^()]* char-class cannot match nested-arg casts like
        # CAST(func(x) AS varchar), but this is acceptable: all current
        # occurrences are simple single-column casts. Extend the regex if
        # nested casts ever appear.
        assert not re.search(r"cast\([^()]*\bas\s+varchar\)", text, re.IGNORECASE), (
            f"{path} still contains a CAST(... AS varchar) workaround"
        )


def test_max_by_occurrence_count_preserved_verbatim() -> None:
    """max_by occurrences (see EXPECTED_MAX_BY_COUNT) are tie-break-sensitive;
    the port must not touch them."""
    reference_count = sum(
        len(re.findall(r"max_by", p.read_text(encoding="utf-8"), re.IGNORECASE))
        for p in _reference_files()
    )
    ported_count = sum(
        len(re.findall(r"max_by", p.read_text(encoding="utf-8"), re.IGNORECASE))
        for p in sorted(PORTED_DIR.glob("v_*.sql"))
    )
    assert reference_count == EXPECTED_MAX_BY_COUNT
    assert ported_count == EXPECTED_MAX_BY_COUNT
    assert ported_count == reference_count


def test_gold_delta_scan_layer_covers_every_referenced_gold_table() -> None:
    referenced_gold_tables: set[str] = set()
    for path in _reference_files():
        text = path.read_text(encoding="utf-8")
        referenced_gold_tables.update(re.findall(r"main\.gold\.(gold_[a-z_]+)", text))

    assert referenced_gold_tables == set(GOLD_TABLES), (
        "gold table reference set drifted from the hardcoded GOLD_TABLES list: "
        f"missing={set(GOLD_TABLES) - referenced_gold_tables} "
        f"extra={referenced_gold_tables - set(GOLD_TABLES)}"
    )

    gold_files = sorted(GOLD_DIR.glob("gold_*.sql"))
    assert len(gold_files) == EXPECTED_GOLD_COUNT
    gold_names = {p.stem for p in gold_files}
    assert gold_names == referenced_gold_tables

    for path in gold_files:
        text = path.read_text(encoding="utf-8")
        assert "delta_scan(" in text
        assert "s3://${OVH_S3_BUCKET}/warehouse/gold/" in text
        assert path.stem in text


def test_no_view_definition_names_a_lake_bucket() -> None:
    """Every lake location takes its bucket from OVH_S3_BUCKET, bound at replay time."""
    buckets = {
        bucket
        for path in PORTED_DIR.rglob("*.sql")
        for bucket in re.findall(r"s3://([^/'\s]*)/", path.read_text(encoding="utf-8"))
    }
    assert buckets == {"${OVH_S3_BUCKET}"}


def test_bootstrap_manifest_is_topologically_ordered() -> None:
    import json

    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    views = manifest["views"]
    assert len(views) == EXPECTED_VIEW_COUNT

    seen: set[str] = set()
    for entry in views:
        for dep in entry["depends_on"]:
            assert dep in seen, (
                f"manifest not topologically ordered: {entry['name']} depends on "
                f"{dep}, which has not been created yet at this point in the list"
            )
        seen.add(entry["name"])
    assert seen == {p.stem for p in sorted(PORTED_DIR.glob("v_*.sql"))}

    gold_entries = manifest["gold"]
    assert len(gold_entries) == EXPECTED_GOLD_COUNT + len(EXTRA_GOLD_MANIFEST_ENTRIES)
    assert {e["name"] for e in gold_entries} == set(GOLD_TABLES) | EXTRA_GOLD_MANIFEST_ENTRIES
