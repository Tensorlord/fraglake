from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.extraction import CsvAssetWriter, InMemoryExtractionSource, PartitionFilter  # noqa: E402
from cs2_tactics.feature_runner import main as feature_main  # noqa: E402
from cs2_tactics.features import (  # noqa: E402
    PLAYER_ROLE_FEATURE_COLUMNS,
    PROTOTYPE_ROUND_INDEX_COLUMNS,
    ROUND_SCENARIO_FEATURE_COLUMNS,
    TEAM_MAP_PROFILE_FEATURE_COLUMNS,
    FeatureDatasetRunner,
    build_model_ready_features,
)


def _build_feature_sources() -> dict[str, pd.DataFrame]:
    round_index = pd.DataFrame(
        [
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "round_index": 1,
                "map_name": "mirage",
                "t_clan_name": "Nectar",
                "ct_clan_name": "Vertex",
                "t_score_start": 0,
                "ct_score_start": 0,
                "freeze_end_tick": 1000,
                "bomb_planted": False,
                "plant_tick": None,
                "bomb_site": None,
                "winning_side": "CT",
                "first_kill_tick": 1400,
                "first_kill_attacker_side": "T",
                "first_kill_victim_side": "CT",
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 2,
                "round_index": 2,
                "map_name": "mirage",
                "t_clan_name": "Nectar",
                "ct_clan_name": "Vertex",
                "t_score_start": 0,
                "ct_score_start": 1,
                "freeze_end_tick": 5000,
                "bomb_planted": True,
                "plant_tick": 5600,
                "bomb_site": "B",
                "winning_side": "T",
                "first_kill_tick": 5400,
                "first_kill_attacker_side": "CT",
                "first_kill_victim_side": "T",
            },
        ]
    )
    lineup_index = pd.DataFrame(
        [
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "map_name": "mirage",
                "clan_name": "Vertex",
                "team": "CT",
                "lineup_index": 1,
                "lineup_id": "lineup-vertex-ct",
                "player_tokens": "[]",
                "active_player_count": 5,
                "lineup_hash_version": "1.0.0",
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "map_name": "mirage",
                "clan_name": "Nectar",
                "team": "T",
                "lineup_index": 2,
                "lineup_id": "lineup-nectar-t",
                "player_tokens": "[]",
                "active_player_count": 5,
                "lineup_hash_version": "1.0.0",
            },
        ]
    )
    economy_mart = pd.DataFrame(
        [
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "map_name": "mirage",
                "lineup_id": "lineup-vertex-ct",
                "lineup_index": 1,
                "clan_name": "Vertex",
                "team": "CT",
                "scenario_low_econ": False,
                "scenario_score_pressure": False,
                "scenario_rush": False,
                "team_money": 22000,
                "equipment_value": 26000,
                "buy_composition": "full_buy",
                "prior_3_round_econ_transition": "stable",
                "streak_state": "neutral",
                "retake_decision_under_low_money": "hold",
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "map_name": "mirage",
                "lineup_id": "lineup-nectar-t",
                "lineup_index": 2,
                "clan_name": "Nectar",
                "team": "T",
                "scenario_low_econ": True,
                "scenario_score_pressure": True,
                "scenario_rush": True,
                "team_money": 14500,
                "equipment_value": 18500,
                "buy_composition": "force",
                "prior_3_round_econ_transition": "loss_to_force",
                "streak_state": "loss",
                "retake_decision_under_low_money": "save",
            },
        ]
    )
    tempo_mart = pd.DataFrame(
        [
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "map_name": "mirage",
                "lineup_id": "lineup-vertex-ct",
                "lineup_index": 1,
                "clan_name": "Vertex",
                "team": "CT",
                "scenario_rush": False,
                "scenario_opening_duel_loss_ct": True,
                "scenario_score_pressure": False,
                "scenario_t_disadvantage_bucket": "",
                "freeze_end_to_site_commit_seconds": 18.0,
                "first_contact_seconds": 6.0,
                "commit_after_opening_loss": "rotate",
                "disadvantage_response_label": "fight",
                "score_pressure_delta": 0.0,
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "map_name": "mirage",
                "lineup_id": "lineup-nectar-t",
                "lineup_index": 2,
                "clan_name": "Nectar",
                "team": "T",
                "scenario_rush": True,
                "scenario_opening_duel_loss_ct": False,
                "scenario_score_pressure": True,
                "scenario_t_disadvantage_bucket": "minus_1",
                "freeze_end_to_site_commit_seconds": 12.5,
                "first_contact_seconds": 5.5,
                "commit_after_opening_loss": "re-hit",
                "disadvantage_response_label": "group",
                "score_pressure_delta": -6.0,
            },
        ]
    )
    utility_mart = pd.DataFrame(
        [
            {
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "lineup_id": "lineup-vertex-ct",
                "lineup_index": 1,
                "clan_name": "Vertex",
                "team": "CT",
                "grenade_type": "smoke",
                "throw_origin_bucket": "site_A",
                "landing_bucket": "approach_A",
                "timing_window": "freeze_end",
                "site_target_bucket": "approach_A",
                "site_target_density": 1.4,
                "flash_pattern": "pop",
                "smoke_share_vs_field": 0.6,
            },
            {
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "lineup_id": "lineup-nectar-t",
                "lineup_index": 2,
                "clan_name": "Nectar",
                "team": "T",
                "grenade_type": "flash",
                "throw_origin_bucket": "approach_A",
                "landing_bucket": "site_A",
                "timing_window": "opening_duel_response",
                "site_target_bucket": "site_A",
                "site_target_density": 1.0,
                "flash_pattern": "support",
                "smoke_share_vs_field": 0.2,
            },
            {
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "lineup_id": "lineup-nectar-t",
                "lineup_index": 2,
                "clan_name": "Nectar",
                "team": "T",
                "grenade_type": "smoke",
                "throw_origin_bucket": "approach_A",
                "landing_bucket": "site_A",
                "timing_window": "opening_duel_response",
                "site_target_bucket": "site_A",
                "site_target_density": 1.8,
                "flash_pattern": "exec",
                "smoke_share_vs_field": 0.7,
            },
        ]
    )
    spatial_mart = pd.DataFrame(
        [
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "lineup_id": "lineup-vertex-ct",
                "lineup_index": 1,
                "clan_name": "Vertex",
                "team": "CT",
                "phase_bucket": "freeze_end",
                "alive_state_bucket": "enemy_alive_5",
                "map_semantic_bucket": "site_A",
                "occupancy_value": 0.5,
                "rotation_bucket": "hold",
                "ct_site_responsibility_share": 0.5,
                "push_depth": 0.2,
                "multi_player_push_frequency": 0.0,
                "passive_hold_share": 0.8,
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "lineup_id": "lineup-vertex-ct",
                "lineup_index": 1,
                "clan_name": "Vertex",
                "team": "CT",
                "phase_bucket": "opening_duel_response",
                "alive_state_bucket": "enemy_alive_4",
                "map_semantic_bucket": "approach_A",
                "occupancy_value": 0.4,
                "rotation_bucket": "site_A_to_approach_A",
                "ct_site_responsibility_share": 0.0,
                "push_depth": 0.9,
                "multi_player_push_frequency": 1.0,
                "passive_hold_share": 0.2,
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "lineup_id": "lineup-nectar-t",
                "lineup_index": 2,
                "clan_name": "Nectar",
                "team": "T",
                "phase_bucket": "freeze_end",
                "alive_state_bucket": "enemy_alive_5",
                "map_semantic_bucket": "approach_A",
                "occupancy_value": 1.0,
                "rotation_bucket": "hold",
                "ct_site_responsibility_share": 0.0,
                "push_depth": 0.5,
                "multi_player_push_frequency": 1.0,
                "passive_hold_share": 0.3,
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "lineup_id": "lineup-nectar-t",
                "lineup_index": 2,
                "clan_name": "Nectar",
                "team": "T",
                "phase_bucket": "opening_duel_response",
                "alive_state_bucket": "enemy_alive_5",
                "map_semantic_bucket": "site_A",
                "occupancy_value": 1.0,
                "rotation_bucket": "approach_A_to_site_A",
                "ct_site_responsibility_share": 0.0,
                "push_depth": 1.0,
                "multi_player_push_frequency": 1.0,
                "passive_hold_share": 0.0,
            },
        ]
    )
    postplant_mart = pd.DataFrame(
        [
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 2,
                "map_name": "mirage",
                "lineup_id": "lineup-vertex-ct",
                "lineup_index": 1,
                "clan_name": "Vertex",
                "team": "CT",
                "scenario_retake": True,
                "planted_site_bucket": "site_B",
                "ct_reentry_seconds": 9.5,
                "retake_path_bucket": "rotation",
                "postplant_utility_count": 2,
                "retake_decision": "go",
                "alive_disadvantage_bucket": "minus_1",
                "economy_disadvantage_flag": False,
            }
        ]
    )
    spatial_occupancy_grid = pd.DataFrame(
        [
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "map_name": "mirage",
                "lineup_id": "lineup-vertex-ct",
                "lineup_index": 1,
                "clan_name": "Vertex",
                "team": "CT",
                "player_token": "hltv:11",
                "phase_bucket": "freeze_end",
                "alive_state_bucket": "enemy_alive_5",
                "map_semantic_bucket": "site_A",
                "grid_cell_id": "mirage:site_A:abc",
                "grid_cell_label": "a site",
                "grid_row": 0,
                "grid_col": 1,
                "occupancy_value": 1.0,
                "alive_value": 1.0,
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "map_name": "mirage",
                "lineup_id": "lineup-vertex-ct",
                "lineup_index": 1,
                "clan_name": "Vertex",
                "team": "CT",
                "player_token": "hltv:11",
                "phase_bucket": "opening_duel_response",
                "alive_state_bucket": "enemy_alive_4",
                "map_semantic_bucket": "approach_A",
                "grid_cell_id": "mirage:approach_A:def",
                "grid_cell_label": "a main",
                "grid_row": 2,
                "grid_col": 3,
                "occupancy_value": 1.0,
                "alive_value": 1.0,
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "map_name": "mirage",
                "lineup_id": "lineup-nectar-t",
                "lineup_index": 2,
                "clan_name": "Nectar",
                "team": "T",
                "player_token": "hltv:1",
                "phase_bucket": "freeze_end",
                "alive_state_bucket": "enemy_alive_5",
                "map_semantic_bucket": "approach_A",
                "grid_cell_id": "mirage:approach_A:ghi",
                "grid_cell_label": "a main",
                "grid_row": 2,
                "grid_col": 2,
                "occupancy_value": 1.0,
                "alive_value": 1.0,
            },
            {
                "match_date": "2026-04-15",
                "match_id": "m1",
                "map_partition": "m1-map1",
                "round_num": 1,
                "map_name": "mirage",
                "lineup_id": "lineup-nectar-t",
                "lineup_index": 2,
                "clan_name": "Nectar",
                "team": "T",
                "player_token": "hltv:1",
                "phase_bucket": "opening_duel_response",
                "alive_state_bucket": "enemy_alive_5",
                "map_semantic_bucket": "site_A",
                "grid_cell_id": "mirage:site_A:jkl",
                "grid_cell_label": "a site",
                "grid_row": 0,
                "grid_col": 4,
                "occupancy_value": 1.0,
                "alive_value": 1.0,
            },
        ]
    )
    return {
        "round_index": round_index,
        "lineup_index": lineup_index,
        "economy_mart": economy_mart,
        "tempo_decision_mart": tempo_mart,
        "utility_mart": utility_mart,
        "spatial_occupancy_grid": spatial_occupancy_grid,
        "spatial_mart": spatial_mart,
        "postplant_mart": postplant_mart,
    }


def test_model_ready_assets_materialize_expected_schema_and_unsupervised_payloads() -> None:
    (
        round_features,
        round_report,
        player_role_features,
        player_report,
        team_profile_features,
        team_report,
        prototype_round_index,
        prototype_report,
    ) = build_model_ready_features(_build_feature_sources())

    assert list(round_features.columns) == ROUND_SCENARIO_FEATURE_COLUMNS
    assert list(player_role_features.columns) == PLAYER_ROLE_FEATURE_COLUMNS
    assert list(team_profile_features.columns) == TEAM_MAP_PROFILE_FEATURE_COLUMNS
    assert list(prototype_round_index.columns) == PROTOTYPE_ROUND_INDEX_COLUMNS
    assert set(round_features["scenario_type"]) == {"economy", "tempo", "utility", "postplant", "spatial"}
    assert round_report.row_count == len(round_features)
    assert player_report.row_count == len(player_role_features)
    assert team_report.row_count == len(team_profile_features)
    assert prototype_report.row_count == len(prototype_round_index)
    assert set(round_features["map_partition"]) == {"m1-map1"}
    assert set(round_features["lineup_id"]) == {"lineup-vertex-ct", "lineup-nectar-t"}
    assert "winning_side" not in round_features.columns

    utility_row = round_features.loc[round_features["scenario_type"] == "utility"].iloc[0]
    utility_keys = json.loads(utility_row["sparse_feature_keys"])
    utility_values = json.loads(utility_row["sparse_feature_values"])
    assert any(key.startswith("utility::") for key in utility_keys)
    assert len(utility_keys) == len(utility_values)

    spatial_row = round_features.loc[round_features["scenario_type"] == "spatial"].iloc[0]
    spatial_keys = json.loads(spatial_row["sparse_feature_keys"])
    assert any(key.startswith("occupancy::") for key in spatial_keys)

    role_row = player_role_features.iloc[0]
    role_keys = json.loads(role_row["occupancy_feature_keys"])
    role_values = json.loads(role_row["occupancy_vector"])
    assert len(role_keys) == len(role_values)
    assert role_row["rounds_played"] == 1


def test_model_ready_features_are_deterministic_from_unsorted_inputs() -> None:
    sources = _build_feature_sources()
    shuffled_sources = {
        name: frame.sample(frac=1.0, random_state=7).reset_index(drop=True) if not frame.empty else frame.copy()
        for name, frame in sources.items()
    }

    ordered_outputs = build_model_ready_features(sources)
    shuffled_outputs = build_model_ready_features(shuffled_sources)

    for ordered_frame, shuffled_frame in zip(ordered_outputs[::2], shuffled_outputs[::2]):
        pd.testing.assert_frame_equal(ordered_frame, shuffled_frame)


def test_prototype_round_index_retains_round_metadata_and_embedding_inputs() -> None:
    prototype_round_index = build_model_ready_features(_build_feature_sources())[6]

    tempo_row = prototype_round_index.loc[prototype_round_index["scenario_type"] == "tempo"].iloc[0]
    metadata = json.loads(tempo_row["prototype_metadata"])
    numeric_names = json.loads(tempo_row["numeric_feature_names"])
    numeric_values = json.loads(tempo_row["numeric_feature_vector"])

    assert tempo_row["prototype_lookup_key"].startswith("tempo::m1::m1-map1::1::")
    assert metadata["match_id"] == "m1"
    assert metadata["map_partition"] == "m1-map1"
    assert metadata["round_num"] == 1
    assert metadata["source_asset"] == "tempo_decision_mart"
    assert "scenario=tempo" in tempo_row["embedding_input_text"]
    assert len(numeric_names) == len(numeric_values)


def test_feature_runner_materializes_incremental_outputs(tmp_path: Path) -> None:
    sources = _build_feature_sources()
    base_source = InMemoryExtractionSource(
        {
            "round_index": sources["round_index"],
            "lineup_index": sources["lineup_index"],
        }
    )
    mart_source = InMemoryExtractionSource(
        {
            "economy_mart": sources["economy_mart"],
            "tempo_decision_mart": sources["tempo_decision_mart"],
            "utility_mart": sources["utility_mart"],
            "spatial_occupancy_grid": sources["spatial_occupancy_grid"],
            "spatial_mart": sources["spatial_mart"],
            "postplant_mart": sources["postplant_mart"],
        }
    )
    output_dir = tmp_path / "output"
    runner = FeatureDatasetRunner(
        base_asset_source=base_source,
        mart_asset_source=mart_source,
        writer=CsvAssetWriter(output_dir),
    )

    result = runner.run(mode="incremental", partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15"]))

    assert result.assets["round_scenario_features"].row_count > 0
    assert result.assets["player_role_features"].row_count > 0
    assert result.assets["team_map_profile_features"].row_count > 0
    assert result.assets["prototype_round_index"].row_count > 0
    assert (output_dir / "round_scenario_features.csv").is_file()
    assert (output_dir / "player_role_features.csv").is_file()
    assert (output_dir / "team_map_profile_features.csv").is_file()
    assert (output_dir / "prototype_round_index.csv").is_file()


def test_feature_cli_runner_reads_cached_assets_and_materializes_outputs(tmp_path: Path) -> None:
    sources = _build_feature_sources()
    base_dir = tmp_path / "base"
    mart_dir = tmp_path / "marts"
    output_dir = tmp_path / "output"
    base_dir.mkdir()
    mart_dir.mkdir()

    sources["round_index"].to_csv(base_dir / "round_index.csv", index=False)
    sources["lineup_index"].to_csv(base_dir / "lineup_index.csv", index=False)
    sources["economy_mart"].to_csv(mart_dir / "economy_mart.csv", index=False)
    sources["tempo_decision_mart"].to_csv(mart_dir / "tempo_decision_mart.csv", index=False)
    sources["utility_mart"].to_csv(mart_dir / "utility_mart.csv", index=False)
    sources["spatial_occupancy_grid"].to_csv(mart_dir / "spatial_occupancy_grid.csv", index=False)
    sources["spatial_mart"].to_csv(mart_dir / "spatial_mart.csv", index=False)
    sources["postplant_mart"].to_csv(mart_dir / "postplant_mart.csv", index=False)

    exit_code = feature_main(
        [
            "--base-asset-dir",
            str(base_dir),
            "--mart-asset-dir",
            str(mart_dir),
            "--output-dir",
            str(output_dir),
            "--mode",
            "incremental",
            "--match-date",
            "2026-04-15",
        ]
    )

    assert exit_code == 0
    round_output = pd.read_csv(output_dir / "round_scenario_features.csv")
    role_output = pd.read_csv(output_dir / "player_role_features.csv")
    prototype_output = pd.read_csv(output_dir / "prototype_round_index.csv")
    assert set(round_output["scenario_type"]) == {"economy", "tempo", "utility", "postplant", "spatial"}
    assert "embedding_input_text" in role_output.columns
    assert "prototype_lookup_key" in prototype_output.columns
