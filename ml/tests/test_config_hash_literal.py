"""config_hash LIKE clause now renders from CONFIG_HASH, not a literal.

Regression guard: the two f-string-rendered WHERE clauses in
experiments/eval/validate_ordering_hltv3.py (load_current_nonprovisional_mu) and
experiments/eval/conservative_sort_revalidation.py (load_ranked) must render
BYTE-IDENTICAL SQL to the previous hard-coded literal ``WHERE config_hash LIKE
'550312aa%%'`` at today's live config_hash (550312aa...). This proves the switch
from a literal to the in-scope CONFIG_HASH constant is a zero-behavior-change
refactor at the current hash, while removing the silent stale-hash match risk on
the next config rotation.

Both call sites are exercised for real (not just statically read): pd.read_sql_query
and (for site 1) platform_pg_conn are monkeypatched so the actual module code runs and the
actual rendered SQL string is captured, without touching a live database.
"""
from __future__ import annotations

import importlib
import pathlib
import sys
from unittest import mock

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from experiments.eval import validate_ordering_hltv3 as site1  # noqa: E402

# The module is loaded by name with importlib.import_module.
site2 = importlib.import_module("experiments.eval.conservative_sort_revalidation")

# The exact literal that was previously hard-coded verbatim at both call sites.
EXPECTED_WHERE_LITERAL = "WHERE config_hash LIKE '550312aa%%'"

# Full rendered query golden baselines (captured from actual module execution).
# These assert BYTE-IDENTITY of the entire query, which catches any stray in-scope
# f-string braces that might corrupt the SQL on future edits.
EXPECTED_FULL_QUERY_SITE1 = (
    "\n    SELECT\n"
    "        player_steam_id,\n"
    "        player_hltv_id,\n"
    "        player_canonical_name,\n"
    "        overall_rating          AS mu,\n"
    "        overall_conservative_rating AS conservative_rating,\n"
    "        overall_uncertainty     AS sigma,\n"
    "        overall_history_depth   AS history_depth,\n"
    "        latest_match_date\n"
    "    FROM hltv_ml.v_player_strength_ratings_current_ranked\n"
    "    WHERE config_hash LIKE '550312aa%%'\n"
    "      AND overall_is_provisional = false\n"
    "      AND player_hltv_id IS NOT NULL\n"
    "    ORDER BY overall_rating DESC\n"
    "    "
)

EXPECTED_FULL_QUERY_SITE2 = (
    "\n    SELECT player_steam_id, player_hltv_id,\n"
    "           overall_rating AS mu,\n"
    "           overall_conservative_rating AS conservative_rating,\n"
    "           overall_uncertainty AS sigma\n"
    "    FROM hltv_ml.v_player_strength_ratings_current_ranked\n"
    "    WHERE config_hash LIKE '550312aa%%'\n"
    "      AND player_hltv_id IS NOT NULL\n"
    "    "
)


def _extract_config_hash_where_line(rendered_sql: str) -> str:
    """Pull the single line containing the config_hash LIKE clause, stripped."""
    matches = [
        line.strip()
        for line in rendered_sql.splitlines()
        if "config_hash LIKE" in line
    ]
    assert len(matches) == 1, (
        f"expected exactly one 'config_hash LIKE' line, found {len(matches)}: {matches}"
    )
    return matches[0]


def test_config_hash_short_matches_expected_prefix() -> None:
    """Sanity: the in-scope constant this task renders from is still 550312aa."""
    assert site1.CONFIG_HASH_SHORT == "550312aa"
    assert site1.CONFIG_HASH[:8] == "550312aa"


def test_validate_ordering_hltv3_where_clause_byte_identical(monkeypatch) -> None:
    """load_current_nonprovisional_mu() renders the exact prior WHERE literal."""
    captured: dict[str, str] = {}

    def fake_read_sql_query(query, conn):
        captured["query"] = query
        return pd.DataFrame(
            {
                "player_steam_id": pd.array([], dtype="object"),
                "player_hltv_id": pd.array([], dtype="float64"),
                "player_canonical_name": pd.array([], dtype="object"),
                "mu": pd.array([], dtype="float64"),
                "conservative_rating": pd.array([], dtype="float64"),
                "sigma": pd.array([], dtype="float64"),
                "history_depth": pd.array([], dtype="float64"),
                "latest_match_date": pd.array([], dtype="object"),
            }
        )

    fake_conn = mock.Mock()
    fake_conn.close = mock.Mock()

    monkeypatch.setattr(site1.pd, "read_sql_query", fake_read_sql_query)
    monkeypatch.setattr(site1, "platform_pg_conn", lambda: fake_conn)

    df = site1.load_current_nonprovisional_mu()

    assert "query" in captured, "pd.read_sql_query was never called"
    fake_conn.close.assert_called_once()
    assert df.empty

    rendered_query = captured["query"]

    rendered_line = _extract_config_hash_where_line(rendered_query)
    assert rendered_line == EXPECTED_WHERE_LITERAL, (
        f"rendered WHERE clause changed: got {rendered_line!r}, "
        f"expected {EXPECTED_WHERE_LITERAL!r}"
    )
    # The doubled %% (psycopg2 %-escaping) must survive verbatim.
    assert "%%" in rendered_query
    assert "%%%" not in rendered_query

    # Strengthen: assert FULL rendered query byte-identity to close stray-in-scope-brace gap.
    # Any unintended {name} f-string placeholder would be consumed and change the rendered text.
    assert rendered_query.count("{") == 0, (
        f"Leftover {{ in rendered query (unconsumed f-string placeholder): {rendered_query!r}"
    )
    assert rendered_query.count("}") == 0, (
        f"Leftover }} in rendered query (unconsumed f-string placeholder): {rendered_query!r}"
    )
    assert rendered_query.count("550312aa") == 1, (
        f"Expected config_hash '550312aa' to appear exactly once in query, "
        f"found {rendered_query.count('550312aa')} occurrences"
    )
    assert rendered_query == EXPECTED_FULL_QUERY_SITE1, (
        f"Full rendered query no longer matches golden baseline. "
        f"Got:\n{rendered_query!r}\n\n"
        f"Expected:\n{EXPECTED_FULL_QUERY_SITE1!r}"
    )


def test_conservative_sort_load_ranked_where_clause_byte_identical(monkeypatch) -> None:
    """load_ranked() renders the exact prior WHERE literal for both schemas."""
    captured: dict[str, str] = {}

    def fake_read_sql_query(query, conn):
        captured["query"] = query
        return pd.DataFrame(
            {
                "player_steam_id": pd.array([], dtype="object"),
                "player_hltv_id": pd.array([], dtype="float64"),
                "mu": pd.array([], dtype="float64"),
                "conservative_rating": pd.array([], dtype="float64"),
                "sigma": pd.array([], dtype="float64"),
            }
        )

    monkeypatch.setattr(site2.pd, "read_sql_query", fake_read_sql_query)

    df = site2.load_ranked(mock.Mock(), "hltv_ml")

    assert "query" in captured, "pd.read_sql_query was never called"
    assert df.empty

    rendered_query = captured["query"]

    rendered_line = _extract_config_hash_where_line(rendered_query)
    assert rendered_line == EXPECTED_WHERE_LITERAL, (
        f"rendered WHERE clause changed: got {rendered_line!r}, "
        f"expected {EXPECTED_WHERE_LITERAL!r}"
    )
    assert "%%" in rendered_query
    assert "%%%" not in rendered_query

    # Strengthen: assert FULL rendered query byte-identity to close stray-in-scope-brace gap.
    # Any unintended {name} f-string placeholder would be consumed and change the rendered text.
    assert rendered_query.count("{") == 0, (
        f"Leftover {{ in rendered query (unconsumed f-string placeholder): {rendered_query!r}"
    )
    assert rendered_query.count("}") == 0, (
        f"Leftover }} in rendered query (unconsumed f-string placeholder): {rendered_query!r}"
    )
    assert rendered_query.count("550312aa") == 1, (
        f"Expected config_hash '550312aa' to appear exactly once in query, "
        f"found {rendered_query.count('550312aa')} occurrences"
    )
    assert rendered_query == EXPECTED_FULL_QUERY_SITE2, (
        f"Full rendered query no longer matches golden baseline. "
        f"Got:\n{rendered_query!r}\n\n"
        f"Expected:\n{EXPECTED_FULL_QUERY_SITE2!r}"
    )


def test_conservative_sort_config_hash_reused_not_reimported() -> None:
    """conservative_sort_revalidation must reuse validate_ordering_hltv3.CONFIG_HASH, not define its own."""
    assert site2.CONFIG_HASH is site1.CONFIG_HASH
    assert not hasattr(site2, "CONFIG_HASH_SHORT"), (
        "conservative_sort_revalidation.py must not introduce a new "
        "CONFIG_HASH_SHORT constant (task forbids new constants)"
    )
