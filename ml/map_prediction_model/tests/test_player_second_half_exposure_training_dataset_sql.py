from __future__ import annotations

from pathlib import Path
import re
import sys


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from feature_contract import load_top_level_select_output_columns  # noqa: E402


SQL_PATH = ROOT_DIR / "player_performance_features" / "player_second_half_exposure_training_dataset.sql"


def _read_sql() -> str:
    return SQL_PATH.read_text(encoding="utf-8")


def test_exposure_training_dataset_exposes_map_level_contract_columns() -> None:
    columns = load_top_level_select_output_columns(SQL_PATH, from_marker="FROM filtered_map_rows")
    column_set = set(columns)

    required = {
        "match_id",
        "map_partition",
        "target_name",
        "dataset_contract_version",
        "map_key",
        "match_datetime",
        "map_name",
        "prediction_cutoff_round",
        "active_v1_map_pool_member",
        "source_player_row_count",
        "source_unique_player_count",
        "halftime_ct_score",
        "halftime_t_score",
        "halftime_score_diff_ct",
        "future_round_count",
        "overtime_label",
        "long_map_label",
        "long_map_future_round_threshold",
        "first_half_kills_map_sum",
        "team_rounds_per_map_prior_10_map_mean",
        "contact_features_joined_map_rate",
        "rolling_priors_joined_map_rate",
        "contact_history_depth_bucket_mode",
        "prior_history_depth_bucket_mode",
    }

    missing = sorted(required - column_set)
    assert not missing, f"Exposure training dataset is missing required columns: {missing}"
    assert columns[:5] == [
        "match_id",
        "map_partition",
        "target_name",
        "dataset_contract_version",
        "map_key",
    ]
    assert len(columns) == len(column_set)
    assert "player_steam_id" not in column_set
    assert "future_kills_r13_plus" not in column_set


def test_exposure_training_dataset_documents_grain_labels_and_leakage_boundary() -> None:
    sql_text = _read_sql().lower()

    for expected in [
        "exactly one row per (match_id, map_partition)",
        "target: future_round_count",
        "labels: overtime_label, long_map_label",
        "leakage boundary:",
        "keeps map-level future_round_count only as the regression target",
        "does not expose",
        "player labels",
        "does not use economy values",
        "bucket modes selected by frequency with lexical tie-break",
    ]:
        assert expected in sql_text


def test_exposure_training_dataset_rolls_up_from_player_training_view_once() -> None:
    normalized = re.sub(r"\s+", " ", _read_sql().lower())

    assert "from hltv_ml.v_player_second_half_kills_training_dataset" in normalized
    assert "group by match_id, map_partition" in normalized
    assert "count(distinct player_steam_id) as source_unique_player_count" in normalized
    assert "mr.min_future_round_count = mr.max_future_round_count" in normalized
    assert "future_round_count > 0" in normalized
    assert "player_future_round_count > 0" in normalized
    assert "min(player_future_round_count) as min_player_future_round_count" in normalized
    assert "max(player_future_round_count) as max_player_future_round_count" in normalized
    assert "halftime_ct_score + halftime_t_score = 12" in normalized
    assert "active_v1_map_pool_member = 1" in normalized
    assert "cross join" not in normalized


def test_exposure_training_dataset_label_rules_are_explicit() -> None:
    normalized = re.sub(r"\s+", " ", _read_sql().lower())

    assert "case when future_round_count > 12 then 1 else 0 end as overtime_label" in normalized
    assert (
        "case when future_round_count >= long_map_future_round_threshold then 1 else 0 end as long_map_label"
        in normalized
    )
    assert "10 as long_map_future_round_threshold" in normalized


def test_exposure_training_dataset_bucket_modes_use_frequency_with_deterministic_tie_break() -> None:
    normalized = re.sub(r"\s+", " ", _read_sql().lower())

    assert "contact_history_depth_bucket_counts as" in normalized
    assert "prior_history_depth_bucket_counts as" in normalized
    assert "count(*) as bucket_row_count" in normalized
    assert "row_number() over ( partition by match_id, map_partition order by bucket_row_count desc, contact_history_depth_bucket asc ) as bucket_rank" in normalized
    assert "row_number() over ( partition by match_id, map_partition order by bucket_row_count desc, prior_history_depth_bucket asc ) as bucket_rank" in normalized
    assert "min(contact_history_depth_bucket) as contact_history_depth_bucket_mode" not in normalized
    assert "min(prior_history_depth_bucket) as prior_history_depth_bucket_mode" not in normalized


def test_exposure_training_dataset_has_no_forbidden_dependencies_or_player_labels() -> None:
    sql_text = _read_sql().lower()
    select_columns = load_top_level_select_output_columns(SQL_PATH, from_marker="FROM filtered_map_rows")

    assert "player_states" not in sql_text
    assert "first_half_avg_start_money" not in sql_text
    assert "first_half_avg_start_equipment_value" not in sql_text
    assert "future_kills_r13_plus" not in select_columns
    assert "player_steam_id" not in select_columns
