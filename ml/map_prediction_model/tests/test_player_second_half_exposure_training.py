from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import player_second_half_exposure_training as exposure


def _player_fixture_frame(match_count: int = 6, players_per_map: int = 4) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    base = pd.Timestamp("2025-01-01 12:00:00")
    future_rounds = [7, 8, 9, 10, 12, 14, 15, 8]
    for match_idx in range(match_count):
        for player_idx in range(players_per_map):
            rows.append(
                {
                    "match_id": 2000 + match_idx,
                    "map_partition": 1,
                    "player_steam_id": f"765611990000{match_idx:02d}{player_idx:02d}",
                    "target_name": "player_second_half_kills_v1",
                    "dataset_contract_version": "player_second_half_kills_v1.0",
                    "match_key": f"m_{match_idx:03d}",
                    "match_date": str((base + pd.Timedelta(days=match_idx)).date()),
                    "match_datetime": base + pd.Timedelta(days=match_idx),
                    "event_key": "event",
                    "event_name": "Event",
                    "raw_map_name": ["de_mirage", "de_nuke"][match_idx % 2],
                    "map_name": ["mirage", "nuke"][match_idx % 2],
                    "team1_key": "team_a",
                    "team2_key": "team_b",
                    "team1_name": "Team A",
                    "team2_name": "Team B",
                    "team1_hltv_id": 10,
                    "team2_hltv_id": 11,
                    "prediction_cutoff_round": 12,
                    "active_map_pool_version": "v1_active_7_excludes_train",
                    "active_v1_map_pool_member": 1,
                    "contact_features_joined": 1,
                    "rolling_priors_joined": 1,
                    "halftime_ct_score": 6 + (match_idx % 3),
                    "halftime_t_score": 6 - (match_idx % 3),
                    "halftime_score_diff_ct": (match_idx % 3) * 2,
                    "first_half_kills": match_idx + player_idx,
                    "first_half_assists": player_idx,
                    "first_half_deaths": 3 + player_idx,
                    "first_half_damage_dealt": 80.0 + match_idx + player_idx,
                    "first_half_damage_taken": 70.0 + player_idx,
                    "first_half_rounds_with_kill": 2 + player_idx,
                    "first_half_rounds_with_assist": 1 + player_idx,
                    "first_half_kast_rounds": 6 + player_idx,
                    "first_half_kast_rate": 0.50 + player_idx / 100.0,
                    "first_half_survived_rounds": 5 + player_idx,
                    "first_half_survival_rate": 0.40 + player_idx / 100.0,
                    "first_half_opening_kills": player_idx % 2,
                    "first_half_opening_deaths": (player_idx + 1) % 2,
                    "first_half_trade_deaths": 0,
                    "first_half_flashes_thrown": 3 + player_idx,
                    "first_half_enemy_flashes": 1 + player_idx,
                    "first_half_grenade_damage": 10.0 + player_idx,
                    "first_half_shots_fired": 20 + player_idx,
                    "first_half_headshot_kills": 1 + player_idx,
                    "first_half_headshot_kill_rate": 0.25,
                    "first_half_flash_assists": 0,
                    "first_half_grenades_thrown": 4,
                    "first_half_flash_grenades_thrown": 2,
                    "first_half_he_grenades_thrown": 1,
                    "first_half_molotovs_thrown": 1,
                    "first_half_incendiary_grenades_thrown": 0,
                    "first_half_smokes_thrown": 2,
                    "first_half_total_utility_actions": 6,
                    "player_contact_prior_event_count": match_idx * 2 + player_idx,
                    "opponent_t_contact_prior_event_count": match_idx * 3 + player_idx,
                    "player_recent_prior_match_count": match_idx,
                    "player_recent_kills_per_round_prior_3": 0.45 + match_idx / 100.0,
                    "team_pace_prior_match_count": match_idx + 1,
                    "team_kills_per_round_prior_10": 4.0 + match_idx / 10.0,
                    "team_rounds_per_map_prior_10": 21.0 + match_idx,
                    "opponent_defense_prior_match_count": match_idx + 2,
                    "opponent_deaths_allowed_per_round_prior_10": 3.8 + match_idx / 10.0,
                    "prior_history_min_match_count": match_idx,
                    "contact_history_depth_bucket": ["none", "low", "medium"][match_idx % 3],
                    "prior_history_depth_bucket": ["none", "low", "medium", "high"][match_idx % 4],
                    "future_round_count": future_rounds[match_idx % len(future_rounds)],
                    "player_future_round_count": future_rounds[match_idx % len(future_rounds)],
                    "future_kills_r13_plus": 3 + player_idx,
                }
            )
    return pd.DataFrame(rows)


def test_derive_exposure_frame_is_one_row_per_map_with_labels() -> None:
    exposure_df = exposure.derive_exposure_training_frame(_player_fixture_frame(match_count=6))

    assert len(exposure_df) == 6
    assert not exposure_df.duplicated(subset=["match_id", "map_partition"]).any()
    assert set(exposure_df["target_name"]) == {exposure.TARGET_NAME}
    assert exposure_df.loc[exposure_df["future_round_count"] == 14, "overtime_label"].iloc[0] == 1
    assert exposure_df.loc[exposure_df["future_round_count"] == 10, "long_map_label"].iloc[0] == 1
    assert "future_kills_r13_plus" not in exposure_df.columns
    assert exposure_df["source_unique_player_count"].min() == 4


def test_derive_exposure_frame_filters_maps_with_unstable_or_invalid_future_round_count() -> None:
    frame = _player_fixture_frame(match_count=4)
    frame["future_round_count"] = frame["future_round_count"].astype(object)
    unstable_mask = frame["match_id"] == 2001
    frame.loc[unstable_mask, "future_round_count"] = [8, 8, 9, 8]
    null_mask = frame["match_id"] == 2002
    frame.loc[null_mask, "future_round_count"] = [8, 8, None, 8]
    malformed_mask = frame["match_id"] == 2003
    frame.loc[malformed_mask, "future_round_count"] = [8, "bad", 8, 8]

    exposure_df = exposure.derive_exposure_training_frame(frame)

    assert len(exposure_df) == 1
    assert set(exposure_df["match_id"]) == {2000}
    assert exposure_df.attrs["source_unstable_future_round_count_map_count"] == 3
    assert exposure_df.attrs["source_unstable_future_round_count_player_row_count"] == 12


def test_derive_exposure_frame_allows_player_presence_future_round_audit_disagreement() -> None:
    frame = _player_fixture_frame(match_count=2)
    frame.loc[frame["match_id"] == 2001, "player_future_round_count"] = [7, 8, 7, 8]

    exposure_df = exposure.derive_exposure_training_frame(frame)

    assert len(exposure_df) == 2
    assert set(exposure_df["match_id"]) == {2000, 2001}
    assert exposure_df.attrs["source_unstable_future_round_count_map_count"] == 0


def test_chronological_split_groups_maps_and_equal_timestamps() -> None:
    exposure_df = exposure.derive_exposure_training_frame(_player_fixture_frame(match_count=6))
    shared_timestamp = pd.Timestamp("2025-01-03 12:00:00")
    exposure_df.loc[exposure_df["map_key"].isin(["2002:1", "2003:1"]), "match_datetime"] = shared_timestamp

    split = exposure.chronological_map_train_holdout_split(exposure_df, holdout_fraction=0.5)

    assert split.summary["random_split_used"] is False
    assert split.summary["grouped_by"] == exposure.MAP_GROUP_COLUMN
    assert split.summary["equal_timestamp_groups_kept_together"] is True
    assert set(split.train_df["map_key"]).isdisjoint(set(split.holdout_df["map_key"]))
    assert split.train_df["match_datetime"].max() < split.holdout_df["match_datetime"].min()


def test_feature_selection_excludes_targets_labels_ids_and_future_columns() -> None:
    exposure_df = exposure.derive_exposure_training_frame(_player_fixture_frame(match_count=4))
    exposure_df["min_future_round_count"] = exposure_df["future_round_count"]
    exposure_df["max_future_round_count"] = exposure_df["future_round_count"]
    exposure_df["source_future_round_count_audit"] = exposure_df["future_round_count"]

    feature_columns = exposure.select_feature_columns(exposure_df)

    excluded = {
        "future_round_count",
        "overtime_label",
        "long_map_label",
        "match_id",
        "map_partition",
        "map_key",
        "match_datetime",
        "team1_hltv_id",
        "team2_hltv_id",
        "source_player_row_count",
        "min_future_round_count",
        "max_future_round_count",
        "source_future_round_count_audit",
    }
    assert excluded.isdisjoint(feature_columns)
    assert "map_name" in feature_columns
    assert "halftime_score_diff_ct" in feature_columns
    assert "first_half_kills_map_sum" in feature_columns


def test_exposure_training_report_artifacts_and_callable_prediction(tmp_path: Path) -> None:
    outcome = exposure.train_player_second_half_exposure_models(
        _player_fixture_frame(match_count=8),
        config=exposure.ExposureTrainingConfig(
            output_dir=tmp_path,
            models=("dummy", "random_forest"),
            holdout_fraction=0.25,
            rf_n_estimators=5,
            random_state=7,
        ),
        dataset_source={"source_type": "fixture"},
    )
    written = exposure.write_exposure_artifacts(outcome, tmp_path)

    assert written.report["artifact_type"] == exposure.ARTIFACT_TYPE
    assert written.report["grain"] == "one row per match_id + map_partition"
    assert written.report["split_window"]["train_holdout_map_overlap_count"] == 0
    assert "future_round_count" not in written.report["feature_columns"]
    assert "overtime_label" not in written.report["feature_columns"]
    assert "long_map_label" not in written.report["feature_columns"]
    assert written.report["models"][written.best_regression_model_name]["metrics"]["holdout_mae"] >= 0.0
    assert "roc_auc_supported" in written.report["classification_metrics"]["overtime_label"]["metrics"]
    assert Path(written.artifact_paths["bundle"]).exists()
    assert Path(written.artifact_paths["best_metadata"]).exists()
    assert Path(written.artifact_paths["training_report"]).exists()

    metadata = json.loads(Path(written.artifact_paths["best_metadata"]).read_text(encoding="utf-8"))
    assert metadata["artifact_type"] == exposure.ARTIFACT_TYPE
    assert metadata["callable_helpers"]["predict"].endswith("predict_player_second_half_exposure")

    loaded = exposure.load_player_second_half_exposure_artifact(tmp_path)
    exposure_df = exposure.derive_exposure_training_frame(_player_fixture_frame(match_count=2))
    predictions = exposure.predict_player_second_half_exposure(exposure_df, loaded)
    assert set(predictions.columns) == {
        "expected_remaining_rounds",
        "overtime_probability",
        "long_map_probability",
    }
    assert len(predictions) == len(exposure_df)
    assert (predictions["expected_remaining_rounds"] >= 0).all()


def test_single_class_holdout_classification_metrics_do_not_crash(tmp_path: Path) -> None:
    frame = _player_fixture_frame(match_count=6)
    frame["future_round_count"] = 8

    outcome = exposure.train_player_second_half_exposure_models(
        frame,
        config=exposure.ExposureTrainingConfig(
            output_dir=tmp_path,
            models=("dummy",),
            holdout_fraction=0.33,
        ),
        dataset_source={"source_type": "fixture"},
    )

    metrics = outcome.report["classification_metrics"]["overtime_label"]["metrics"]
    assert metrics["support"]["positive"] == 0
    assert metrics["roc_auc_supported"] is False
    assert metrics["unsupported_reason"] == "roc_auc requires both positive and negative holdout labels."


def test_validate_rejects_duplicate_map_rows() -> None:
    exposure_df = exposure.derive_exposure_training_frame(_player_fixture_frame(match_count=3))
    duplicate = pd.concat([exposure_df, exposure_df.iloc[[0]]], ignore_index=True)

    with pytest.raises(exposure.ExposureDataQualityError, match="exactly one row"):
        exposure.validate_exposure_training_frame(duplicate)
