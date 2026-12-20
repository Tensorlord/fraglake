"""Substring-contract tests for the fragile SQL porting transforms.

The porting functions in ``scripts/run_duckdb_fullhistory.py``
(``port_observations_sql`` and its helpers ``_inject_match_date_pushdown``,
``_eliminate_double_utility_scan``, plus ``_inject_rejected_maps_cte`` /
``_strip_view_wrapper`` from ``player_strength_rating.duckdb_access``) all match
EXACT whitespace in the canonical observation SQL. If that SQL is reformatted,
the ``if old in sql: sql = sql.replace(...)`` guards silently NO-OP — the
pipeline still "works" but degrades (double Delta scans, no partition pushdown,
catalog-qualified names that no longer resolve). These tests lock the substring
contract so a future reformat fails LOUDLY here instead of silently degrading.

The expected counts were discovered by running ``port_observations_sql`` on the
real observation SQL today and locking them in.
"""
from __future__ import annotations

from pathlib import Path
import json
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "map_prediction_model"))

from player_strength_rating.duckdb_access import PLATFORM_PG_ALIAS, DuckDBAccessConfig  # noqa: E402
from cs_platform_common.lake_access import LakeSettings  # noqa: E402
from player_strength_rating.publish import _split_sql_statements  # noqa: E402
from scripts.run_duckdb_fullhistory import (  # noqa: E402
    OBSERVATIONS_SQL_PATH,
    port_observations_sql,
)

WINDOW_START = "2026-01-24"
WINDOW_END = "2026-06-02"

VIEWS_SQL_PATH = ROOT / "player_strength_rating" / "player_strength_views_platform_pg.sql"


def test_views_sql_splits_into_exactly_four_create_or_replace_view() -> None:
    """M-B contract: the real views SQL splits into exactly 4 statements, each
    a CREATE OR REPLACE VIEW.

    Guards two things at once:
      1. _split_sql_statements does not mis-split the real views file (e.g. on a
         stray `--` or a `;` inside a literal).
      2. The view-list drift that M-A's swap depends on: exactly 4 views
         (v_player_strength_ratings_history, _current, _current_ranked, _ml_asof).
         An earlier change added v_player_strength_ratings_current_ranked, which SELECTs
         FROM _current and is dropped via CASCADE (not its own entry in
         _drop_dependent_views_sql's hardcoded 3-name drop list) but IS recreated
         as its own statement here.  See publish._drop_dependent_views_sql.
    """
    views_sql = VIEWS_SQL_PATH.read_text(encoding="utf-8")
    statements = _split_sql_statements(views_sql)

    assert len(statements) == 4, (
        f"Expected exactly 4 view statements, got {len(statements)}. "
        "Either the views SQL gained/lost a view or _split_sql_statements "
        "mis-split it."
    )
    for stmt in statements:
        assert stmt.strip().upper().startswith("CREATE OR REPLACE VIEW"), (
            "Each split statement must be a CREATE OR REPLACE VIEW; got: "
            f"{stmt.strip()[:60]!r}"
        )


def test_history_base_view_is_created_first() -> None:
    """LOW-1: the base view must be the FIRST split statement.

    v_player_strength_ratings_current and v_player_strength_ratings_ml_asof both
    SELECT FROM v_player_strength_ratings_history, so the base view must be
    created before its dependents.  The in-transaction view recreate executes the
    split statements in order; if someone reorders the .sql so a dependent view
    precedes history, the recreate would fail (rolling back the swap and silently
    blocking all future publishes).  This locks the file order.  (The runtime
    also stable-sorts the statements base-view-first as belt-and-suspenders — see
    publish._order_views_base_first.)
    """
    views_sql = VIEWS_SQL_PATH.read_text(encoding="utf-8")
    statements = _split_sql_statements(views_sql)

    assert statements, "views SQL produced no statements"
    first = statements[0].strip()
    assert "v_player_strength_ratings_history" in first, (
        "The FIRST view statement must create v_player_strength_ratings_history "
        "(the base view its dependents SELECT FROM); got first statement: "
        f"{first[:80]!r}"
    )
    # The dependents must NOT come before the base view.
    for dependent in (
        "v_player_strength_ratings_current",
        "v_player_strength_ratings_current_ranked",
        "v_player_strength_ratings_ml_asof",
    ):
        assert dependent not in first, (
            f"Dependent view {dependent} precedes the history base view in the "
            ".sql file order — this would break the in-transaction recreate."
        )


# Realistic dependent-view bodies that SELECT FROM the base history view — this
# is what makes the reorder test exercise the real _is_base_view condition (a
# substring check would wrongly mark these as the base view).
_DEP_CURRENT_STMT = (
    'CREATE OR REPLACE VIEW "s"."v_player_strength_ratings_current" AS\n'
    "SELECT * FROM \"s\".\"v_player_strength_ratings_history\"\n"
    "WHERE rn = 1"
)
_DEP_ML_ASOF_STMT = (
    'CREATE OR REPLACE VIEW "s"."v_player_strength_ratings_ml_asof" AS\n'
    "SELECT * FROM \"s\".\"v_player_strength_ratings_history\" h\n"
    "JOIN asof_keys k ON k.player_id = h.player_id"
)
_BASE_HISTORY_STMT = (
    'CREATE OR REPLACE VIEW "s"."v_player_strength_ratings_history" AS\n'
    "SELECT * FROM \"s\".\"player_strength_rating_history\""
)


def test_is_base_view_distinguishes_create_from_reference() -> None:
    """LOW-1: _is_base_view must detect the statement that CREATES the base view,
    not one that merely references it in a FROM clause.

    Both dependents reference v_player_strength_ratings_history in their body, so
    a naive substring check marks all three as the base view (the round-4 bug).
    """
    from player_strength_rating.publish import _is_base_view

    assert _is_base_view(_BASE_HISTORY_STMT) is True, (
        "the CREATE ... VIEW ..._history statement must be recognized as base"
    )
    # Referencing history in the SELECT body must NOT mark a dependent as base.
    assert _is_base_view(_DEP_CURRENT_STMT) is False, (
        "v_..._current references history in its FROM but does not CREATE it"
    )
    assert _is_base_view(_DEP_ML_ASOF_STMT) is False, (
        "v_..._ml_asof references history in its FROM but does not CREATE it"
    )
    # Tolerant of schema-qualification / quoting variants of the base CREATE.
    assert _is_base_view(
        "CREATE OR REPLACE VIEW hltv_ml.v_player_strength_ratings_history AS SELECT 1"
    ) is True
    assert _is_base_view(
        "CREATE OR REPLACE VIEW "
        '"hltv_ml"."v_player_strength_ratings_history" AS SELECT 1'
    ) is True


def test_order_views_base_first_stable_sorts_history_first() -> None:
    """LOW-1: the runtime sort puts the base view first without mutating text.

    Even if the .sql is reordered so a dependent view precedes history, the swap
    must still recreate the base view first.  _order_views_base_first must be a
    STABLE sort that only reorders (never edits) statements.  The base view is
    placed LAST in the input and the dependents carry realistic
    ``FROM ...v_player_strength_ratings_history`` bodies, so this genuinely
    exercises the reorder (the previously-demonstrated
    [ml_asof, current, history] -> history-first failure).
    """
    from player_strength_rating.publish import _order_views_base_first

    # Deliberately mis-ordered: both dependents before the base view, base LAST.
    stmts = [_DEP_ML_ASOF_STMT, _DEP_CURRENT_STMT, _BASE_HISTORY_STMT]
    ordered = _order_views_base_first(stmts)

    # Base view CREATE must now be first.
    assert ordered[0] == _BASE_HISTORY_STMT, (
        "base view CREATE must be sorted first regardless of input order"
    )
    # Stable: the two dependents keep their original relative order (ml_asof
    # preceded current in the input, so it must still precede it after sorting).
    assert ordered[1] == _DEP_ML_ASOF_STMT
    assert ordered[2] == _DEP_CURRENT_STMT
    # Text must be byte-identical (only ordering changed) and count preserved.
    assert sorted(ordered) == sorted(stmts)
    assert len(ordered) == len(stmts)


@pytest.fixture(scope="module")
def ported_sql() -> str:
    raw = OBSERVATIONS_SQL_PATH.read_text(encoding="utf-8")
    return port_observations_sql(
        raw, WINDOW_START, WINDOW_END, DuckDBAccessConfig(
            lake_settings=LakeSettings.from_environment(json.loads(
                (ROOT / "tests/fixtures/lake_environment.json").read_text(encoding="utf-8")
            ))
        )
    )


def test_no_leftover_catalog_qualified_gold_names(ported_sql: str) -> None:
    # All main.gold.<table> references must be rewritten to bare view names.
    assert ported_sql.count("main.gold.") == 0, (
        "Leftover catalog-qualified gold references — the gold-table rename "
        "replace() in port_observations_sql NO-OPPED (SQL likely reformatted)."
    )


def test_ranking_references_name_the_platform_pg_attach_alias(ported_sql: str) -> None:
    # Every hltv_metadata_bronze.* reference must be qualified by the alias connect()
    # ATTACHes the platform database under; any other catalog would not resolve.
    references = ported_sql.count("hltv_metadata_bronze.")
    assert references > 0, "No hltv_metadata_bronze reference in the ported SQL."
    assert ported_sql.count(f"{PLATFORM_PG_ALIAS}.hltv_metadata_bronze.") == references, (
        f"hltv_metadata_bronze referenced under a catalog other than {PLATFORM_PG_ALIAS!r}."
    )


def test_only_injected_empty_rejected_maps_cte_remains(ported_sql: str) -> None:
    # The canonical anti-join references (FROM/JOIN rejected_maps) must all be
    # gone, replaced by EXISTS semijoins. The only surviving rejected_maps token
    # is the single injected empty CTE definition (`rejected_maps AS (...)`).
    assert ported_sql.count("FROM rejected_maps") == 0, (
        "Leftover `FROM rejected_maps` — an anti-join rewrite NO-OPPED."
    )
    assert ported_sql.count("JOIN rejected_maps") == 0, (
        "Leftover `JOIN rejected_maps` — an anti-join rewrite NO-OPPED."
    )
    assert ported_sql.count("rejected_maps AS") == 1, (
        "Expected exactly ONE injected `rejected_maps AS (...)` CTE."
    )


def test_empty_rejected_maps_cte_is_present_and_empty(ported_sql: str) -> None:
    # The injected CTE must be the empty (WHERE 1=0) sentinel.
    assert ported_sql.count("WHERE 1=0") == 1, (
        "Injected empty rejected_maps CTE (WHERE 1=0) missing — "
        "_inject_rejected_maps_cte NO-OPPED."
    )
    assert "rejected_maps AS (SELECT CAST(NULL AS VARCHAR)" in ported_sql, (
        "Injected empty rejected_maps CTE body changed/missing."
    )


def test_expected_count_of_exists_semijoin_rewrites(ported_sql: str) -> None:
    # The 5 NOT EXISTS anti-joins over rejected_maps are rewritten to EXISTS
    # semijoins against match_player_summary (one per gold-reading CTE that the
    # double-utility-scan collapse leaves standing).
    assert ported_sql.count("NOT EXISTS") == 0, (
        "Leftover `NOT EXISTS` — an anti-join was not rewritten to a semijoin."
    )
    assert ported_sql.count("EXISTS (") == 5, (
        "Expected exactly 5 EXISTS semijoin rewrites; a pushdown replace() "
        "NO-OPPED or the SQL gained/lost a gold-reading CTE."
    )
    assert ported_sql.count("SELECT 1 FROM match_player_summary AS _mps") == 5, (
        "Expected 5 match_player_summary semijoin bodies."
    )


def test_double_utility_scan_collapsed_to_single(ported_sql: str) -> None:
    # The two gold_utility_impact scans (utility_by_player +
    # utility_source_coverage) must collapse to exactly one.
    assert ported_sql.count("gold_utility_impact") == 1, (
        "Expected exactly ONE gold_utility_impact scan; "
        "_eliminate_double_utility_scan NO-OPPED."
    )


def test_view_wrapper_stripped(ported_sql: str) -> None:
    # The CREATE OR REPLACE VIEW prefix must be gone; the body starts with WITH.
    assert "CREATE OR REPLACE VIEW" not in ported_sql, (
        "CREATE OR REPLACE VIEW wrapper not stripped — _strip_view_wrapper "
        "NO-OPPED."
    )
    assert ported_sql.lstrip().upper().startswith("WITH"), (
        "Ported SQL should begin with the WITH clause after wrapper stripping."
    )


def test_match_date_pushdown_injected(ported_sql: str) -> None:
    # The window predicate must be pushed into the gold-reading CTEs for Delta
    # partition pruning.
    assert f"mps.match_date BETWEEN DATE '{WINDOW_START}'" in ported_sql, (
        "match_date pushdown predicate missing — _inject_match_date_pushdown "
        "NO-OPPED (the match_player_summary WHERE block likely reformatted)."
    )
