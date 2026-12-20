from __future__ import annotations

from pathlib import Path
import re
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from feature_contract import load_top_level_select_output_columns  # noqa: E402


SQL_PATH = ROOT_DIR / "player_performance_features" / "player_second_half_kills_training_dataset.sql"
PROFILE_SQL_PATH = ROOT_DIR / "player_performance_features" / "player_second_half_kills_training_dataset_profile.sql"
MATERIALIZED_SQL_PATH = (
    ROOT_DIR / "player_performance_features" / "player_second_half_kills_training_dataset_materialized.sql"
)
MATERIALIZED_VALIDATION_SQL_PATH = (
    ROOT_DIR
    / "player_performance_features"
    / "player_second_half_kills_training_dataset_materialized_validation.sql"
)
ECONOMY_READINESS_VALIDATION_SQL_PATH = (
    ROOT_DIR / "player_performance_features" / "player_second_half_kills_economy_readiness_validation.sql"
)
MATERIALIZED_VALIDATION_STAGE_SQL_PATHS = tuple(
    sorted(
        (ROOT_DIR / "player_performance_features").glob(
            "player_second_half_kills_training_dataset_materialized_validation_*.sql"
        )
    )
)


def _read_sql(path: Path = SQL_PATH) -> str:
    return path.read_text(encoding="utf-8")


def test_training_dataset_view_exposes_required_model_contract_columns() -> None:
    columns = load_top_level_select_output_columns(SQL_PATH, from_marker="FROM filtered_contract_rows")
    column_set = set(columns)

    required_identifiers = {"match_id", "map_partition", "player_steam_id"}
    required_label = {"future_kills_r13_plus"}
    required_audit = {
        "target_name",
        "dataset_contract_version",
        "match_key",
        "match_date",
        "match_datetime",
        "raw_map_name",
        "map_name",
        "prediction_cutoff_round",
        "active_map_pool_version",
        "active_v1_map_pool_member",
        "contact_features_joined",
        "rolling_priors_joined",
        "future_round_count",
        "player_future_round_count",
        "contact_history_depth_bucket",
        "prior_history_depth_bucket",
    }
    required_gold_features = {
        "halftime_ct_score",
        "halftime_t_score",
        "halftime_score_diff_ct",
        "first_half_side",
        "second_half_side",
        "first_half_player_rounds",
        "first_half_kills",
        "first_half_assists",
        "first_half_deaths",
        "first_half_damage_dealt",
        "first_half_damage_taken",
        "first_half_kast_rate",
        "first_half_survival_rate",
        "first_half_opening_kills",
        "first_half_opening_deaths",
        "first_half_economy_source_rounds",
        "first_half_start_money_observed_rounds",
        "first_half_start_money_null_rounds",
        "first_half_start_equipment_value_observed_rounds",
        "first_half_start_equipment_value_null_rounds",
        "first_half_start_money_available_rate",
        "first_half_start_equipment_value_available_rate",
        "first_half_buy_type_observed_rounds",
        "first_half_buy_type_null_rounds",
        "first_half_buy_type_available_rate",
        "first_half_money_equipment_complete",
        "first_half_buy_type_complete",
        "first_half_avg_start_money",
        "first_half_avg_start_equipment_value",
        "first_half_shots_fired",
        "first_half_headshot_kill_rate",
        "first_half_total_utility_actions",
    }
    required_contact_features = {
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
    required_rolling_priors = {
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
    }

    required = (
        required_identifiers
        | required_label
        | required_audit
        | required_gold_features
        | required_contact_features
        | required_rolling_priors
    )

    missing = sorted(required - column_set)
    assert not missing, f"Training dataset is missing required columns: {missing}"
    assert columns[:3] == ["match_id", "map_partition", "player_steam_id"]
    assert len(columns) == len(column_set)


def test_training_dataset_documents_column_contract_and_leakage_boundary() -> None:
    sql_text = _read_sql().lower()

    for expected in [
        "grain:",
        "exactly one row per (match_id, map_partition, player_steam_id)",
        "column contract:",
        "identifiers:",
        "label:",
        "gold features:",
        "contact features:",
        "rolling priors:",
        "audit columns:",
        "leakage boundary:",
        "avoids continuous position-state sources",
    ]:
        assert expected in sql_text


def test_training_dataset_joins_gold_and_contact_at_exact_final_grain() -> None:
    normalized = re.sub(r"\s+", " ", _read_sql().lower())

    assert "from hltv_ml.v_player_second_half_kills_gold_base gb" in normalized
    assert "left join hltv_ml.v_player_second_half_kills_contact_features cf" in normalized
    assert "left join hltv_ml.v_player_second_half_kills_rolling_priors rp" in normalized
    assert "gb.match_id = cf.match_id" in normalized
    assert "gb.map_partition = cf.map_partition" in normalized
    assert "gb.player_steam_id = cf.player_steam_id" in normalized
    assert "gb.match_id = rp.match_id" in normalized
    assert "gb.map_partition = rp.map_partition" in normalized
    assert "gb.player_steam_id = rp.player_steam_id" in normalized
    assert "cross join" not in normalized


def test_training_dataset_preserves_quality_filters_and_active_map_handling() -> None:
    normalized = re.sub(r"\s+", " ", _read_sql().lower())

    assert "prediction_cutoff_round = 12" in normalized
    assert "first_half_player_rounds = 12" in normalized
    assert "future_round_count > 0" in normalized
    assert "player_future_round_count > 0" in normalized
    assert "halftime_ct_score + halftime_t_score = 12" in normalized
    assert "active_v1_map_pool_member = 1" in normalized
    assert "('train')" not in normalized

    for map_name in ["ancient", "anubis", "dust2", "inferno", "mirage", "nuke", "overpass"]:
        assert f"('{map_name}')" in normalized


def test_training_dataset_contact_history_fallbacks_are_explicit() -> None:
    normalized = re.sub(r"\s+", " ", _read_sql().lower())

    assert "coalesce(cf.player_contact_prior_match_count, 0)" in normalized
    assert "coalesce(cf.opponent_t_contact_prior_match_count, 0)" in normalized
    assert "coalesce(cf.player_contact_history_missing, 1)" in normalized
    assert "coalesce(cf.opponent_t_contact_history_missing, 1)" in normalized
    assert "coalesce(cf.contact_overlap_fallback_used, 1)" in normalized
    assert "contact_history_depth_bucket" in normalized


def test_training_dataset_rolling_prior_fallbacks_are_explicit() -> None:
    normalized = re.sub(r"\s+", " ", _read_sql().lower())

    assert "coalesce(rp.player_recent_prior_match_count, 0)" in normalized
    assert "coalesce(rp.player_map_side_prior_match_count, 0)" in normalized
    assert "coalesce(rp.player_team_share_prior_match_count, 0)" in normalized
    assert "coalesce(rp.team_pace_prior_match_count, 0)" in normalized
    assert "coalesce(rp.opponent_defense_prior_match_count, 0)" in normalized
    assert "coalesce(rp.player_recent_history_missing, 1)" in normalized
    assert "coalesce(rp.team_pace_history_missing, 1)" in normalized
    assert "coalesce(rp.opponent_defense_history_missing, 1)" in normalized
    assert "coalesce(rp.prior_history_depth_bucket, 'none')" in normalized


def test_training_dataset_profile_reports_required_data_quality_sections() -> None:
    sql_text = PROFILE_SQL_PATH.read_text(encoding="utf-8").lower()

    for expected in [
        "eligible_row_count",
        "duplicate_final_grain_count",
        "label_distribution",
        "required_column_null_rate",
        "map_distribution",
        "feature_coverage",
        "feature_distribution",
        "history_available_rate",
        "prior_feature_null_rate",
        "fallback_used_rate",
        "economy_readiness",
        "final_dataset_null_rate",
        "source_round_null_rate",
        "complete_row_rate",
        "economy_complete_apr_may_plus_row_rate",
        "non_zero_rate",
        "distinct_value_count",
        "opponent_t_a_site_contact_share",
        "opponent_t_b_site_contact_share",
        "opponent_t_a_site_attack_share",
        "opponent_t_b_site_attack_share",
        "player_recent_kills_per_round_prior_3",
        "player_map_side_kills_per_round_prior",
        "player_team_kill_share_prior_10",
        "team_kills_per_round_prior_10",
        "opponent_deaths_allowed_per_round_prior_10",
        "prior_history_depth_bucket_rows",
        "prior_history_match_count_mean",
        "dataset_sample_match_future_kills_total",
        "direct_gold_sample_match_future_kills_total",
        "where match_datetime >= timestamp '2022-01-01'",
    ]:
        assert expected in sql_text


def test_training_dataset_materialized_refresh_uses_approved_view_only() -> None:
    sql_text = MATERIALIZED_SQL_PATH.read_text(encoding="utf-8").lower()
    normalized = re.sub(r"\s+", " ", sql_text)

    assert "create or replace table hltv_ml.player_second_half_kills_training_dataset_materialized__refresh as" in normalized
    assert "from hltv_ml.v_player_second_half_kills_training_dataset" in normalized
    assert "drop table if exists hltv_ml.player_second_half_kills_training_dataset_materialized__refresh" in normalized
    assert "create or replace table hltv_ml.player_second_half_kills_training_dataset_materialized as" in normalized
    assert "from hltv_ml.player_second_half_kills_training_dataset_materialized__refresh" in normalized
    assert "rename to hltv_ml.player_second_half_kills_training_dataset_materialized" not in normalized

    assert "v_player_second_half_kills_gold_base" not in normalized
    assert "v_player_second_half_kills_contact_features" not in normalized


def test_training_dataset_materialized_validation_covers_contract_and_parity() -> None:
    manifest_sql = MATERIALIZED_VALIDATION_SQL_PATH.read_text(encoding="utf-8").lower()
    staged_sql_text = "\n".join(
        path.read_text(encoding="utf-8").lower() for path in MATERIALIZED_VALIDATION_STAGE_SQL_PATHS
    )

    assert len(MATERIALIZED_VALIDATION_STAGE_SQL_PATHS) == 7
    assert "from hltv_ml.v_player_second_half_kills_training_dataset" not in manifest_sql
    assert "from hltv_ml.player_second_half_kills_training_dataset_materialized" not in manifest_sql
    assert "source_relation as" not in manifest_sql

    for expected in [
        "from hltv_ml.v_player_second_half_kills_training_dataset",
        "from hltv_ml.player_second_half_kills_training_dataset_materialized",
        "expected_required_columns",
        "missing_required_column_count",
        "public_column_order_mismatch_count",
        "eligible_row_count",
        "duplicate_final_grain_count",
        "map_future_round_contract",
        "unstable_map_future_round_count",
        "required_column_null_count",
        "feature_health",
        "economy_readiness",
        "source_round_null_count",
        "final_dataset_null_row_count",
        "complete_row_count",
        "economy_complete_apr_may_plus_row_count",
        "non_zero_row_count",
        "distinct_value_count",
        "opponent_t_a_site_contact_share",
        "opponent_t_b_site_contact_share",
        "opponent_t_a_site_attack_share",
        "opponent_t_b_site_attack_share",
        "rolling_priors_joined",
        "prior_history_depth_bucket",
        "player_recent_prior_match_count",
        "team_pace_prior_match_count",
        "opponent_defense_prior_match_count",
        "history_available_row_count",
        "player_recent_prior_history",
        "player_map_side_prior_history",
        "player_team_share_prior_history",
        "team_pace_prior_history",
        "opponent_defense_prior_history",
        "player_recent_kills_per_round_prior_10",
        "player_team_kill_share_prior_10",
        "team_kills_per_round_prior_10",
        "opponent_deaths_allowed_per_round_prior_10",
        "train_rows",
        "inactive_map_rows",
        "non_cutoff_round_rows",
        "incomplete_first_half_rows",
        "no_future_round_rows",
        "no_player_future_round_rows",
        "non_halftime_score_rows",
        "wrong_target_rows",
        "label_null_rows",
        "future_kills_r13_plus_rows",
        "player_future_round_count",
        "map_distribution",
        "sample_match_future_kills_total",
    ]:
        assert expected in staged_sql_text

    for stage_path in MATERIALIZED_VALIDATION_STAGE_SQL_PATHS:
        assert stage_path.name in manifest_sql


def test_economy_readiness_validation_reports_source_and_final_null_coverage() -> None:
    normalized = re.sub(r"\s+", " ", ECONOMY_READINESS_VALIDATION_SQL_PATH.read_text(encoding="utf-8").lower())

    for expected in [
        "source_round_coverage",
        "final_dataset_coverage",
        "readiness_gate",
        "start_money_null_round_count",
        "start_equipment_value_null_round_count",
        "final_avg_start_money_null_row_count",
        "final_avg_start_equipment_value_null_row_count",
        "match_datetime >= timestamp '2026-04-01'",
        "ready_to_evaluate_candidate",
        "not_ready",
        "accepted v1_no_economy baseline",
    ]:
        assert expected in normalized


def test_training_dataset_sql_has_no_player_states_dependency() -> None:
    sql_text = _read_sql().lower()
    profile_sql_text = PROFILE_SQL_PATH.read_text(encoding="utf-8").lower()
    materialized_sql_text = MATERIALIZED_SQL_PATH.read_text(encoding="utf-8").lower()
    materialized_validation_sql_text = MATERIALIZED_VALIDATION_SQL_PATH.read_text(encoding="utf-8").lower()
    staged_validation_sql_text = "\n".join(
        path.read_text(encoding="utf-8").lower() for path in MATERIALIZED_VALIDATION_STAGE_SQL_PATHS
    )

    assert "player_states" not in sql_text
    assert "player_states" not in profile_sql_text
    assert "player_states" not in materialized_sql_text
    assert "player_states" not in materialized_validation_sql_text
    assert "player_states" not in staged_validation_sql_text
