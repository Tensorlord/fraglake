from __future__ import annotations

from pathlib import Path
import re
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from feature_contract import load_top_level_select_output_columns, parse_returns_table_schema


def _read_sql(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_feature_helpers_define_ordered_slot_and_starter_views() -> None:
    sql_text = _read_sql(ROOT_DIR / "01_feature_helpers.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_match_slot_config AS" in sql_text
    assert "WHEN mb.best_of IN (1, 3, 5) THEN mb.best_of" in sql_text

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_starter_derivation AS" in sql_text
    assert "WHERE v.veto_sequence_number = 1" in sql_text
    assert "WHEN fvs.first_veto_team_hltv_id = mb.team1_hltv_id THEN mb.team1_hltv_id" in sql_text
    assert "WHEN fvs.first_veto_team_hltv_id = mb.team2_hltv_id THEN mb.team2_hltv_id" in sql_text
    assert "WHEN fvs.first_veto_team_hltv_id = mb.team1_hltv_id THEN 'team_x'" in sql_text
    assert "WHEN fvs.first_veto_team_hltv_id = mb.team2_hltv_id THEN 'team_y'" in sql_text
    assert "starter_derivation_status" in sql_text
    assert "WHEN fvs.match_key IS NULL THEN 'missing_first_veto_step'" in sql_text
    assert "WHEN fvs.first_veto_team_hltv_id IS NULL THEN 'missing_first_veto_team'" in sql_text
    assert "WHEN fvs.first_veto_team_hltv_id NOT IN (mb.team1_hltv_id, mb.team2_hltv_id)" in sql_text
    assert "ELSE 'ok'" in sql_text

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_starter_drop_diagnostics AS" in sql_text
    assert "WHERE osd.starter_derivation_status <> 'ok'" in sql_text


def test_ordered_training_view_uses_slot_and_starter_contract() -> None:
    sql_text = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_training_features AS" in sql_text
    assert "osg.order_slot" in sql_text
    assert "sm.slot_count" in sql_text
    assert "so.starting_team_hltv_id" in sql_text
    assert "so.starting_team_side" in sql_text
    assert "planned_slot_maps AS (" in sql_text
    assert "COALESCE(" in sql_text
    assert "psm.planned_map_for_slot" in sql_text
    assert "AS is_order_slot_label" in sql_text
    assert "WHERE osd.starter_derivation_status = 'ok'" in sql_text


def test_ordered_scoring_alias_schema_contains_slot_and_starter_columns() -> None:
    sql_text = _read_sql(ROOT_DIR / "05_map_prediction_scoring_function_alias.sql")
    schema = parse_returns_table_schema(
        sql_text,
        function_name="hltv_ml.f_map_prediction_ordered_scoring_features",
    )
    names = [col.name for col in schema]

    assert names[:4] == [
        "order_slot",
        "slot_count",
        "starting_team_hltv_id",
        "starting_team_side",
    ]
    assert "candidate_map" in names
    assert "x_ban_rate_all" in names
    assert "y_ban_rate_all" in names


def test_upcoming_scoring_defines_ordered_function_with_supported_slot_logic() -> None:
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_map_order_scoring_features(" in sql_text
    assert "p_starting_team_hltv_id INTEGER DEFAULT NULL" in sql_text
    assert "WHEN p_best_of IN (1, 3, 5) THEN p_best_of" in sql_text
    assert "generate_series(1, sc.slot_count)" in sql_text


def test_ordered_v2_scoring_function_schema_contract() -> None:
    sql_text = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")
    schema = parse_returns_table_schema(
        sql_text,
        function_name="hltv_ml.f_map_prediction_ordered_v2_scoring_features",
    )

    assert [column.name for column in schema] == [
        "match_datetime",
        "best_of",
        "match_format",
        "team_x_hltv_id",
        "team_y_hltv_id",
        "veto_step_index",
        "prefix_event_count",
        "prefix_state",
        "next_actor_team_hltv_id",
        "next_actor_role",
        "next_action",
        "candidate_map",
        "is_candidate_available",
        "remaining_map_count",
        "remaining_map_mask",
        "remaining_maps",
    ]


def test_ordered_v2_training_view_columns_cover_prefix_contract() -> None:
    output_columns = load_top_level_select_output_columns(
        ROOT_DIR / "04_map_targets_training_features.sql",
        from_marker="FROM candidate_grid cg",
    )
    output_column_set = set(output_columns)

    required = {
        "match_key",
        "best_of",
        "veto_step_index",
        "prefix_event_count",
        "prefix_state",
        "actor_team_hltv_id",
        "actor_role",
        "actor_action",
        "actual_step_map",
        "next_actor_team_hltv_id",
        "next_actor_role",
        "next_action",
        "remaining_map_count_before_step",
        "remaining_map_mask_before_step",
        "remaining_maps_before_step",
        "remaining_map_count",
        "remaining_map_mask",
        "remaining_maps",
        "candidate_map",
        "is_candidate_available",
        "is_step_target_map",
    }
    assert required.issubset(output_column_set)


def test_ordered_v2_sql_uses_deterministic_remaining_map_mask() -> None:
    helpers_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    scoring_sql = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")
    targets_sql = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")

    assert "CONCAT(mu.map_name, ':', CASE WHEN pum.action_map IS NULL THEN '1' ELSE '0' END)" in helpers_sql
    assert "CONCAT(mu.map_name, ':', CASE WHEN pum.action_map IS NULL THEN '1' ELSE '0' END)" in scoring_sql
    assert "ORDER BY mu.map_name" in helpers_sql
    assert "ORDER BY mu.map_name" in scoring_sql
    assert "WHERE ps.best_of IN (1, 3, 5)" in targets_sql


def test_ordered_v2_prefix_state_encoding_contract() -> None:
    helpers_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    scoring_sql = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")

    assert re.search(r"pe\.veto_step_index::text,\s*':',\s*pe\.actor_role,\s*':',\s*pe\.actor_action,\s*':'", helpers_sql)
    assert re.search(
        r"pe\.veto_step_index::text,\s*':',\s*pe\.actor_role,\s*':',\s*COALESCE\(pe\.actor_action, ''\),\s*':'",
        scoring_sql,
    )


def test_ordered_v1_contract_objects_still_exist() -> None:
    feature_helpers_sql = _read_sql(ROOT_DIR / "01_feature_helpers.sql")
    scoring_sql = _read_sql(ROOT_DIR / "03_upcoming_match_scoring_function.sql")
    targets_sql = _read_sql(ROOT_DIR / "04_map_targets_training_features.sql")

    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_team_veto_events AS" in feature_helpers_sql
    assert "CREATE OR REPLACE FUNCTION hltv_ml.f_map1_scoring_features(" in scoring_sql
    assert "CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_training_features AS" in targets_sql
