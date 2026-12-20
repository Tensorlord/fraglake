from __future__ import annotations

from pathlib import Path
import re
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from feature_contract import load_top_level_select_output_columns


SQL_PATH = ROOT_DIR / "player_performance_features" / "player_second_half_kills_contact_features.sql"
ROLLUPS_SQL_PATH = (
    ROOT_DIR / "player_performance_features" / "player_second_half_kills_contact_history_rollups.sql"
)
FINAL_SELECT_MARKER = "FROM current_context c\nLEFT JOIN player_contact_totals pct"


def _read_sql(path: Path = SQL_PATH) -> str:
    return path.read_text(encoding="utf-8")


def test_contact_feature_view_exists_at_player_map_grain() -> None:
    sql_text = _read_sql()

    assert "CREATE OR REPLACE VIEW hltv_ml.v_player_second_half_kills_contact_features AS" in sql_text

    output_columns = load_top_level_select_output_columns(SQL_PATH, from_marker=FINAL_SELECT_MARKER)
    assert output_columns[:3] == ["match_id", "map_partition", "player_steam_id"]
    assert len(output_columns) == len(set(output_columns))


def test_contact_feature_view_emits_overlap_coverage_and_history_depth_columns() -> None:
    output_columns = set(load_top_level_select_output_columns(SQL_PATH, from_marker=FINAL_SELECT_MARKER))

    required_columns = {
        "player_contact_prior_event_count",
        "player_contact_prior_damage_sum",
        "player_contact_prior_match_count",
        "player_contact_prior_match_place_count",
        "player_contact_prior_place_count",
        "opponent_t_contact_prior_event_count",
        "opponent_t_attack_prior_event_count",
        "opponent_t_contact_prior_damage_sum",
        "opponent_t_contact_prior_match_count",
        "opponent_t_contact_prior_match_place_count",
        "opponent_t_contact_prior_place_count",
        "opponent_t_site_prior_event_count",
        "opponent_t_site_attack_prior_event_count",
        "player_opponent_t_place_overlap_score",
        "player_contact_places_covered_by_opponent_t_rate",
        "opponent_t_places_covered_by_player_rate",
        "player_opponent_t_site_overlap_score",
        "opponent_t_a_site_contact_share",
        "opponent_t_b_site_contact_share",
        "opponent_t_a_site_attack_share",
        "opponent_t_b_site_attack_share",
        "player_contact_history_missing",
        "opponent_t_contact_history_missing",
        "contact_overlap_fallback_used",
    }

    assert required_columns.issubset(output_columns)


def test_contact_feature_locations_use_only_silver_kill_and_damage_events() -> None:
    sql_text = _read_sql()
    rollups_sql_text = _read_sql(ROLLUPS_SQL_PATH)

    assert "FROM hltv_ml.player_second_half_kills_contact_history_rollups chr" in sql_text
    assert "FROM main.silver.kill_events ke" not in sql_text
    assert "FROM main.silver.damage_events de" not in sql_text
    assert "main.gold.gold_team_round_stats" not in sql_text

    assert "FROM main.silver.kill_events ke" in rollups_sql_text
    assert "FROM main.silver.damage_events de" in rollups_sql_text
    assert "main.gold.gold_team_round_stats" in rollups_sql_text
    assert "main.silver.player_states" not in sql_text.lower()
    assert "player_states" not in sql_text.lower()
    assert "main.silver.player_states" not in rollups_sql_text.lower()
    assert "player_states" not in rollups_sql_text.lower()


def test_contact_feature_history_windows_are_leakage_safe() -> None:
    sql_text = _read_sql(ROLLUPS_SQL_PATH)
    cte_start = sql_text.index("current_historical_contacts AS (")
    next_cte_match = re.search(r"\n[a-z_]+ AS \(", sql_text[cte_start + len("current_historical_contacts") :])
    if next_cte_match:
        cte_end = cte_start + len("current_historical_contacts") + next_cte_match.start()
    else:
        cte_end = sql_text.index("\nSELECT", cte_start)
    cte_sql = sql_text[cte_start:cte_end]

    assert "FROM current_context c" in cte_sql
    assert "INNER JOIN historical_contacts hist" in cte_sql
    assert "hist.match_datetime < c.match_datetime" in cte_sql
    assert "hist.match_id <> c.match_id" in cte_sql
    assert "hist.match_datetime <= c.match_datetime" not in cte_sql

    assert "hist.player_steam_id = c.player_steam_id" in cte_sql
    assert "hist.player_side = c.player_second_half_side" in cte_sql
    assert "hist.team_hltv_id = c.opponent_team_hltv_id" in cte_sql
    assert "hist.player_side = 'T'" in cte_sql


def _extract_site_classifier_patterns(sql_text: str) -> dict[str, set[str]]:
    matches = re.findall(r"REGEXP_LIKE\(ec\.place_name, '([^']+)'\) THEN '([AB])'", sql_text)
    patterns: dict[str, set[str]] = {"A": set(), "B": set()}
    for pattern, contact_site in matches:
        patterns[contact_site].add(pattern)
    return patterns


def test_contact_history_site_classifier_handles_compact_and_separated_names() -> None:
    patterns = _extract_site_classifier_patterns(_read_sql(ROLLUPS_SQL_PATH))

    assert len(patterns["A"]) == 1
    assert len(patterns["B"]) == 1
    a_pattern = next(iter(patterns["A"]))
    b_pattern = next(iter(patterns["B"]))

    for place_name in ["a site", "site a", "bombsite a", "a bombsite", "bombsitea"]:
        assert re.search(a_pattern, place_name), place_name
        assert re.search(b_pattern, place_name) is None, place_name

    for place_name in ["b site", "site b", "bombsite b", "b bombsite", "bombsiteb"]:
        assert re.search(b_pattern, place_name), place_name
        assert re.search(a_pattern, place_name) is None, place_name

    for place_name in ["banana", "catwalk", "bombsite", "site"]:
        assert re.search(a_pattern, place_name) is None, place_name
        assert re.search(b_pattern, place_name) is None, place_name


def test_contact_feature_hot_path_uses_single_current_history_join() -> None:
    sql_text = _read_sql()
    executable_sql_text = re.sub(r"--.*?$", "", sql_text, flags=re.MULTILINE)
    rollups_sql_text = _read_sql(ROLLUPS_SQL_PATH)

    assert "FROM hltv_ml.player_second_half_kills_contact_history_rollups chr" in sql_text
    assert "current_historical_contacts AS (" not in sql_text
    assert "main.silver.kill_events" not in executable_sql_text
    assert "main.silver.damage_events" not in executable_sql_text

    assert "current_historical_contacts AS (" in rollups_sql_text
    assert "combined_contact_match_depth AS (" in sql_text
    assert "combined_place_distribution AS (" in sql_text
    assert "combined_site_distribution AS (" in sql_text
    assert rollups_sql_text.count("FROM current_context c\n  INNER JOIN historical_contacts hist") == 1
    assert "GROUP BY GROUPING SETS" in rollups_sql_text

    removed_repeated_history_ctes = [
        "player_place_distribution AS (",
        "opponent_t_place_distribution AS (",
        "player_contact_match_depth AS (",
        "opponent_t_contact_match_depth AS (",
        "player_site_distribution AS (",
        "opponent_t_site_distribution AS (",
    ]
    for cte_name in removed_repeated_history_ctes:
        assert cte_name not in sql_text

    assert "CASE WHEN chc.is_player_contact = 1" in rollups_sql_text
    assert "CASE WHEN chc.is_opponent_t_contact = 1" in rollups_sql_text


def test_contact_feature_sql_keeps_joins_bounded_for_review() -> None:
    sql_text = _read_sql()
    lower_sql = sql_text.lower()

    assert "cross join" not in lower_sql
    assert "reviewer profiling helper" in lower_sql
    assert "explain" in lower_sql

    raw_event_pair_join_patterns = [
        r"kill_events\s+\w+\s+join\s+main\.silver\.damage_events",
        r"damage_events\s+\w+\s+join\s+main\.silver\.kill_events",
    ]
    for pattern in raw_event_pair_join_patterns:
        assert re.search(pattern, lower_sql) is None


def test_contact_feature_validation_compares_legacy_and_optimized_contracts() -> None:
    validation_sql_path = (
        ROOT_DIR
        / "player_performance_features"
        / "player_second_half_kills_contact_features_validation.sql"
    )
    sql_text = validation_sql_path.read_text(encoding="utf-8").lower()

    for expected in [
        "v_player_second_half_kills_contact_features_legacy",
        "v_player_second_half_kills_contact_features",
        "bounded_keys",
        "bounded_contact_row_count",
        "null_and_fallback_rates",
        "contact_overlap_fallback_used_rate",
        "contact_history_depth_bucket",
        "overlap_score_sample",
        "player_opponent_t_place_overlap_score",
        "source_bombsite_place_counts",
        "source_place_row_count",
        "site_rollup_source_coverage",
        "site_rollup_rows_when_source_bombsites_exist",
        "rollup_type = 'place'",
        "rollup_type = 'site'",
        "bombsitea",
        "bombsiteb",
    ]:
        assert expected in sql_text

    assert "source_contact_places" not in sql_text
    assert "main.silver.kill_events" not in sql_text
    assert "main.silver.damage_events" not in sql_text
    assert re.search(
        r"from\s+hltv_ml\.player_second_half_kills_contact_history_rollups\s+chr\s+"
        r"inner\s+join\s+bounded_keys\s+k",
        sql_text,
    )
