from __future__ import annotations

from pathlib import Path
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.semantic_contract import (  # noqa: E402
    CANONICAL_MAP_BUCKETS,
    MATCH_JOIN_KEYS,
    ROUND_JOIN_KEYS,
    build_lineup_id,
    build_tactics_contract,
    contract_template_path,
    resolve_lineup_identity_tokens,
    resolve_player_identity_token,
    tactics_contract_hash,
    validate_tactics_contract_shape,
)


def test_lineup_identity_prefers_steam_id_and_falls_back_to_hltv() -> None:
    assert resolve_player_identity_token({"player_hltv_id": 7998, "steam_id_64": "765"}) == "steam:765"
    assert resolve_player_identity_token({"player_hltv_id": "", "steam_id_64": "765611980"}) == "steam:765611980"
    assert resolve_player_identity_token({"player_hltv_id": 7998, "steam_id_64": ""}) == "hltv:7998"


def test_lineup_identity_is_order_invariant_and_requires_five_unique_players() -> None:
    players_a = [
        {"player_hltv_id": "1"},
        {"player_hltv_id": "2"},
        {"player_hltv_id": "3"},
        {"player_hltv_id": "4"},
        {"steam_id_64": "5"},
    ]
    players_b = list(reversed(players_a))

    assert resolve_lineup_identity_tokens(players_a) == (
        "hltv:1",
        "hltv:2",
        "hltv:3",
        "hltv:4",
        "steam:5",
    )
    assert build_lineup_id(players_a) == build_lineup_id(players_b)

    with pytest.raises(ValueError, match="Expected exactly 5 players"):
        resolve_lineup_identity_tokens(players_a[:4])

    with pytest.raises(ValueError, match="duplicate tokens"):
        resolve_lineup_identity_tokens(players_a[:4] + [{"player_hltv_id": "4"}])


def test_tactics_contract_is_stable_and_validates_shape() -> None:
    contract = build_tactics_contract()
    validate_tactics_contract_shape(contract)

    assert tactics_contract_hash(contract) == tactics_contract_hash(contract)


def test_contract_declares_join_keys_side_rules_and_required_assets() -> None:
    contract = build_tactics_contract()

    assert contract["identity"]["match_join_keys"] == MATCH_JOIN_KEYS
    assert contract["identity"]["round_join_keys"] == ROUND_JOIN_KEYS
    assert contract["identity"]["side_identity"]["side_column"] == "team"
    assert contract["identity"]["side_identity"]["org_identity_column"] == "clan_name"
    assert contract["identity"]["side_identity"]["allowed_side_values"] == ["CT", "T"]

    for asset_name in (
        "round_index",
        "lineup_index",
        "team_state_windows",
        "player_state_windows",
        "spatial_occupancy_grid",
        "economy_mart",
        "tempo_decision_mart",
        "utility_mart",
        "spatial_mart",
        "postplant_mart",
    ):
        columns = {column["name"] for column in contract["assets"][asset_name]["columns"]}
        assert set(MATCH_JOIN_KEYS).issubset(columns)


def test_contract_declares_all_scenario_rules_explicitly() -> None:
    contract = build_tactics_contract()
    rules = contract["scenario_rules"]

    assert [bucket["label"] for bucket in rules["econ_scenario"]["buckets"]] == [
        "full_eco",
        "semi_eco",
        "semi_buy",
        "full_buy",
    ]
    assert rules["rush"]["site_commit_window_seconds"] == 25
    assert rules["rush"]["min_t_players"] == 4
    assert rules["rush"]["convergence_window_seconds"] == 8
    assert rules["retake"]["requires_bomb_plant"] is True
    assert rules["score_pressure"]["threshold"] == -5
    assert rules["opening_duel_loss_ct"]["victim_side"] == "CT"
    assert rules["opening_duel_loss_ct"]["analysis_window_seconds"] == 20
    assert rules["t_disadvantage"]["buckets"] == {
        "minus_1": -1,
        "minus_2": -2,
        "minus_3_or_worse_max": -3,
    }


def test_contract_declares_map_bucket_normalization_and_template_path() -> None:
    contract = build_tactics_contract()
    assert contract["map_semantics"]["canonical_buckets"] == CANONICAL_MAP_BUCKETS
    assert contract_template_path().is_file()

    template = contract["map_semantics"]["alias_dictionary_contract"]
    assert template["path"] == "cs2_tactics/config/map_callout_aliases.template.json"
    assert template["required_alias_groups"] == CANONICAL_MAP_BUCKETS


def test_primary_asset_mapping_is_deterministic_for_all_15_questions() -> None:
    contract = build_tactics_contract()
    mappings = contract["question_mapping"]
    primary_assets = [entry["primary_asset"] for entry in mappings]

    assert len(mappings) == 15
    assert [entry["question_id"] for entry in mappings] == list(range(1, 16))
    assert all(asset for asset in primary_assets)
    assert mappings[8]["primary_asset"] == "economy_mart"
    assert mappings[10]["primary_asset"] == "postplant_mart"

    for entry in mappings:
        assert len([entry["primary_asset"]]) == 1
        assert entry["primary_asset"] in contract["assets"]
        assert all(asset in contract["assets"] for asset in entry["supporting_assets"])


def test_primary_mart_and_artifact_schemas_cover_downstream_layout() -> None:
    contract = build_tactics_contract()
    expected_assets = {
        "round_scenario_features",
        "player_role_features",
        "team_map_profile_features",
        "round_scenario_embedding",
        "spatial_embedding",
        "scenario_cluster_membership",
        "utility_motif_weights",
        "scenario_prototype_distance",
        "scenario_model_registry",
        "player_role_profile",
        "team_map_profile",
        "prototype_round_index",
        "team_similarity",
        "cluster_stability_evidence",
        "temporal_robustness_evidence",
        "nearest_neighbor_sanity",
        "tactic_cards",
        "demo_workflow_artifacts",
    }

    assert expected_assets.issubset(contract["assets"])
    assert contract["storage_layout"]["mart_build_order"][-1] == "demo_workflow_artifacts"
    assert contract["storage_layout"]["mart_build_order"][2:5] == [
        "team_state_windows",
        "player_state_windows",
        "spatial_occupancy_grid",
    ]


def test_contract_declares_cached_state_window_assets_and_postplant_anchor() -> None:
    contract = build_tactics_contract()
    round_index_columns = [column["name"] for column in contract["assets"]["round_index"]["columns"]]
    team_window_columns = [column["name"] for column in contract["assets"]["team_state_windows"]["columns"]]
    player_window_columns = [column["name"] for column in contract["assets"]["player_state_windows"]["columns"]]
    occupancy_grid_columns = [column["name"] for column in contract["assets"]["spatial_occupancy_grid"]["columns"]]
    spatial_mart_columns = [column["name"] for column in contract["assets"]["spatial_mart"]["columns"]]

    assert "plant_tick" in round_index_columns
    assert team_window_columns[:4] == ["match_date", "match_id", "map_partition", "round_num"]
    assert "anchor_source" in team_window_columns
    assert "state_source" in team_window_columns
    assert "player_token" in player_window_columns
    assert "map_semantic_bucket" in player_window_columns
    assert occupancy_grid_columns[:4] == ["match_date", "match_id", "map_partition", "round_num"]
    assert "grid_cell_id" in occupancy_grid_columns
    assert "grid_row" in occupancy_grid_columns
    assert "alive_state_bucket" in occupancy_grid_columns
    assert spatial_mart_columns[0] == "match_date"
    assert "push_depth" in spatial_mart_columns
    assert contract["assets"]["spatial_mart"]["depends_on"] == [
        "round_index",
        "lineup_index",
        "team_state_windows",
        "spatial_occupancy_grid",
    ]


def test_contract_declares_spatial_embedding_and_soft_role_profile_outputs() -> None:
    contract = build_tactics_contract()
    spatial_embedding_columns = [column["name"] for column in contract["assets"]["spatial_embedding"]["columns"]]
    player_role_profile_columns = [column["name"] for column in contract["assets"]["player_role_profile"]["columns"]]

    assert spatial_embedding_columns[:4] == ["match_date", "match_id", "map_partition", "map_name"]
    assert "embedding_scope_key" in spatial_embedding_columns
    assert "spatial_embedding" in spatial_embedding_columns
    assert "explained_variance_ratio" in spatial_embedding_columns
    assert "soft_role_membership" in player_role_profile_columns
    assert "role_cluster_labels" in player_role_profile_columns
    assert "primary_role_tag" in player_role_profile_columns
    assert "site_a_responsibility" in player_role_profile_columns
    assert "aggression_score" in player_role_profile_columns


def test_contract_shape_rejects_missing_scenario_rule() -> None:
    contract = build_tactics_contract()
    contract["scenario_rules"].pop("rush")

    with pytest.raises(ValueError, match="Scenario rule set"):
        validate_tactics_contract_shape(contract)
