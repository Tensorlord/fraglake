from __future__ import annotations

from pathlib import Path
import re
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from feature_contract import load_top_level_select_output_columns  # noqa: E402


SQL_PATH = ROOT_DIR / "player_performance_features" / "player_second_half_kills_rolling_priors.sql"
FINAL_SELECT_MARKER = "FROM current_context c\nLEFT JOIN player_recent_priors prp"


def _read_sql() -> str:
    return SQL_PATH.read_text(encoding="utf-8")


def _extract_cte(sql_text: str, cte_name: str) -> str:
    cte_start = sql_text.index(f"{cte_name} AS (")
    next_cte_match = re.search(r"\n[a-z_]+ AS \(", sql_text[cte_start + len(cte_name) :])
    if next_cte_match:
        return sql_text[cte_start : cte_start + len(cte_name) + next_cte_match.start()]
    return sql_text[cte_start : sql_text.index("\nSELECT", cte_start)]


def test_rolling_priors_view_exists_at_player_map_grain() -> None:
    sql_text = _read_sql()

    assert "CREATE OR REPLACE VIEW hltv_ml.v_player_second_half_kills_rolling_priors AS" in sql_text
    output_columns = load_top_level_select_output_columns(SQL_PATH, from_marker=FINAL_SELECT_MARKER)

    assert output_columns[:3] == ["match_id", "map_partition", "player_steam_id"]
    assert len(output_columns) == len(set(output_columns))


def test_rolling_priors_view_emits_required_prior_columns() -> None:
    output_columns = set(load_top_level_select_output_columns(SQL_PATH, from_marker=FINAL_SELECT_MARKER))

    required = {
        "player_team_hltv_id",
        "opponent_team_hltv_id",
        "player_recent_prior_match_count",
        "player_recent_kills_per_round_prior_3",
        "player_recent_kills_per_round_prior_5",
        "player_recent_kills_per_round_prior_10",
        "player_map_side_prior_match_count",
        "player_map_side_kills_per_round_prior",
        "player_team_share_prior_match_count",
        "player_team_kill_share_prior_5",
        "player_team_kill_share_prior_10",
        "team_pace_prior_match_count",
        "team_kills_per_round_prior_10",
        "team_rounds_per_map_prior_10",
        "opponent_defense_prior_match_count",
        "opponent_deaths_allowed_per_round_prior_10",
        "opponent_kills_per_round_prior_10",
        "player_recent_history_missing",
        "player_map_side_history_missing",
        "player_team_share_history_missing",
        "team_pace_history_missing",
        "opponent_defense_history_missing",
        "prior_history_min_match_count",
        "prior_history_depth_bucket",
    }

    assert required.issubset(output_columns)


def test_rolling_priors_use_hltv_team_ids_for_team_and_opponent_history() -> None:
    sql_text = _read_sql()
    normalized = re.sub(r"\s+", " ", sql_text)
    executable_sql = re.sub(r"--.*?$", "", sql_text, flags=re.MULTILINE)

    assert "MAX_BY(prs.player_team_hltv_id, prs.round_num) AS player_team_hltv_id" in sql_text
    assert "pmtc.player_team_hltv_id = gb.team1_hltv_id" in sql_text
    assert "pmtc.player_team_hltv_id = gb.team2_hltv_id" in sql_text
    assert "hist.player_team_hltv_id = c.player_team_hltv_id" in sql_text
    assert "htm.team_hltv_id = hist.player_team_hltv_id" in sql_text
    assert "hist.team_hltv_id = c.player_team_hltv_id" in sql_text
    assert "hist.team_hltv_id = c.opponent_team_hltv_id" in sql_text

    forbidden_patterns = [
        r"gb\.player_team_id\s*=\s*gb\.team1_hltv_id",
        r"gb\.player_team_id\s*=\s*gb\.team2_hltv_id",
        r"hist\.player_team_id\s*=\s*c\.player_team_id",
        r"hist\.team_id\s*=\s*c\.player_team_id",
        r"hist\.team_id\s*=\s*c\.opponent_team_id",
    ]
    for pattern in forbidden_patterns:
        assert re.search(pattern, normalized) is None

    assert "player_team_id" not in executable_sql
    assert "opponent_team_id" not in executable_sql


def test_rolling_prior_history_windows_are_strictly_asof_safe() -> None:
    sql_text = _read_sql()
    history_ctes = [
        "current_to_player_history",
        "current_to_player_map_side_history",
        "current_to_player_team_share_history",
        "current_to_team_history",
        "current_to_opponent_history",
    ]

    for cte_name in history_ctes:
        cte_sql = _extract_cte(sql_text, cte_name)
        assert "FROM current_context c" in cte_sql
        assert "INNER JOIN historical_" in cte_sql
        assert "hist.match_datetime < c.match_datetime" in cte_sql
        assert "hist.match_id <> c.match_id" in cte_sql
        assert "hist.match_datetime <= c.match_datetime" not in cte_sql


def test_rolling_priors_use_configured_windows_and_no_economy_sources() -> None:
    sql_text = _read_sql().lower()
    executable_sql = re.sub(r"--.*?$", "", sql_text, flags=re.MULTILINE)

    for expected in [
        "history_rank <= 3",
        "history_rank <= 5",
        "history_rank <= 10",
        "player_recent_kills_per_round_prior_3",
        "player_recent_kills_per_round_prior_5",
        "player_recent_kills_per_round_prior_10",
        "player_map_side_kills_per_round_prior",
        "player_team_kill_share_prior_10",
        "team_kills_per_round_prior_10",
        "team_rounds_per_map_prior_10",
        "opponent_deaths_allowed_per_round_prior_10",
    ]:
        assert expected in sql_text

    for forbidden in [
        "start_money",
        "start_equipment_value",
        "buy_type",
        "economy",
        "player_states",
    ]:
        assert forbidden not in executable_sql
