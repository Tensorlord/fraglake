from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.acceptance import (  # noqa: E402
    AcceptanceRunner,
    CLUSTER_STABILITY_COLUMNS,
    DEMO_WORKFLOW_COLUMNS,
    NEAREST_NEIGHBOR_SANITY_COLUMNS,
    TACTIC_CARD_COLUMNS,
    TEMPORAL_ROBUSTNESS_COLUMNS,
    build_acceptance_outputs,
)
from cs2_tactics.acceptance_runner import main as acceptance_main  # noqa: E402
from cs2_tactics.extraction import CsvAssetWriter, InMemoryExtractionSource, PartitionFilter  # noqa: E402
from cs2_tactics.team_profiles import build_team_profile_outputs  # noqa: E402
from cs2_tactics.semantic_contract import TACTICS_CONTRACT_VERSION  # noqa: E402


def _json_dumps(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _profile_feature_row(
    *,
    match_date: str,
    match_id: str,
    map_partition: str,
    lineup_id: str,
    lineup_index: int,
    clan_name: str,
    team: str,
    role_pairs: list[tuple[str, float]],
    scenario_shares: list[float],
) -> dict[str, object]:
    return {
        "match_date": match_date,
        "match_id": match_id,
        "map_partition": map_partition,
        "map_name": "mirage",
        "lineup_id": lineup_id,
        "lineup_index": lineup_index,
        "clan_name": clan_name,
        "team": team,
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "round_count": 3,
        "profile_feature_vector": _json_dumps([3.0, *scenario_shares]),
        "scenario_feature_keys": _json_dumps([]),
        "scenario_feature_values": _json_dumps([]),
        "role_feature_keys": _json_dumps([name for name, _ in role_pairs]),
        "role_feature_values": _json_dumps([value for _, value in role_pairs]),
        "embedding_input_text": f"profile::{lineup_id}::{team}",
    }


def _membership_row(
    *,
    match_date: str,
    match_id: str,
    map_partition: str,
    round_num: int,
    lineup_id: str,
    lineup_index: int,
    clan_name: str,
    team: str,
    scenario_type: str,
    cluster_labels: list[str],
    soft_membership: list[float],
) -> dict[str, object]:
    primary_index = int(pd.Series(soft_membership).idxmax())
    return {
        "match_date": match_date,
        "match_id": match_id,
        "map_partition": map_partition,
        "round_num": round_num,
        "map_name": "mirage",
        "lineup_id": lineup_id,
        "lineup_index": lineup_index,
        "clan_name": clan_name,
        "team": team,
        "scenario_type": scenario_type,
        "artifact_key": scenario_type,
        "model_family": "test_family",
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "cluster_labels": _json_dumps(cluster_labels),
        "primary_cluster_label": cluster_labels[primary_index],
        "soft_membership": _json_dumps(soft_membership),
    }


def _embedding_row(
    *,
    match_id: str,
    map_partition: str,
    round_num: int,
    clan_name: str,
    team: str,
    scenario_type: str,
    embedding: list[float],
    soft_membership: list[float],
) -> dict[str, object]:
    return {
        "match_id": match_id,
        "map_partition": map_partition,
        "round_num": round_num,
        "clan_name": clan_name,
        "team": team,
        "scenario_type": scenario_type,
        "embedding": _json_dumps(embedding),
        "soft_membership": _json_dumps(soft_membership),
    }


def _prototype_distance_row(
    *,
    match_date: str,
    match_id: str,
    map_partition: str,
    round_num: int,
    lineup_id: str,
    lineup_index: int,
    clan_name: str,
    team: str,
    scenario_type: str,
    prototype_pairs: list[tuple[str, float]],
) -> dict[str, object]:
    return {
        "match_date": match_date,
        "match_id": match_id,
        "map_partition": map_partition,
        "round_num": round_num,
        "map_name": "mirage",
        "lineup_id": lineup_id,
        "lineup_index": lineup_index,
        "clan_name": clan_name,
        "team": team,
        "scenario_type": scenario_type,
        "artifact_key": scenario_type,
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "prototype_lookup_keys": _json_dumps([key for key, _ in prototype_pairs]),
        "prototype_distances": _json_dumps([distance for _, distance in prototype_pairs]),
    }


def _prototype_index_row(
    *,
    prototype_lookup_key: str,
    match_date: str,
    match_id: str,
    map_partition: str,
    round_num: int,
    lineup_id: str,
    lineup_index: int,
    clan_name: str,
    team: str,
    scenario_type: str,
    numeric_pairs: list[tuple[str, float]],
    sparse_pairs: list[tuple[str, float]],
) -> dict[str, object]:
    return {
        "prototype_lookup_key": prototype_lookup_key,
        "match_date": match_date,
        "match_id": match_id,
        "map_partition": map_partition,
        "round_num": round_num,
        "map_name": "mirage",
        "lineup_id": lineup_id,
        "lineup_index": lineup_index,
        "clan_name": clan_name,
        "team": team,
        "scenario_type": scenario_type,
        "source_asset": f"{scenario_type}_mart",
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "numeric_feature_names": _json_dumps([name for name, _ in numeric_pairs]),
        "numeric_feature_vector": _json_dumps([value for _, value in numeric_pairs]),
        "sparse_feature_keys": _json_dumps([name for name, _ in sparse_pairs]),
        "sparse_feature_values": _json_dumps([value for _, value in sparse_pairs]),
        "embedding_input_text": f"prototype::{prototype_lookup_key}",
        "prototype_metadata": _json_dumps(
            {
                "match_id": match_id,
                "map_partition": map_partition,
                "round_num": round_num,
                "clan_name": clan_name,
                "team": team,
                "scenario_type": scenario_type,
            }
        ),
    }


def _scenario_feature_row(
    *,
    match_date: str,
    match_id: str,
    map_partition: str,
    round_num: int,
    lineup_id: str,
    lineup_index: int,
    clan_name: str,
    team: str,
    scenario_type: str,
    numeric_pairs: list[tuple[str, float]],
    sparse_pairs: list[tuple[str, float]],
) -> dict[str, object]:
    source_asset = {
        "economy": "economy_mart",
        "tempo": "tempo_decision_mart",
        "utility": "utility_mart",
    }[scenario_type]
    return {
        "match_date": match_date,
        "match_id": match_id,
        "map_partition": map_partition,
        "round_num": round_num,
        "map_name": "mirage",
        "lineup_id": lineup_id,
        "lineup_index": lineup_index,
        "clan_name": clan_name,
        "team": team,
        "scenario_type": scenario_type,
        "source_asset": source_asset,
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "numeric_feature_names": _json_dumps([name for name, _ in numeric_pairs]),
        "numeric_feature_vector": _json_dumps([value for _, value in numeric_pairs]),
        "sparse_feature_keys": _json_dumps([name for name, _ in sparse_pairs]),
        "sparse_feature_values": _json_dumps([value for _, value in sparse_pairs]),
        "embedding_input_text": f"{scenario_type}::{clan_name}::{round_num}",
        "prototype_lookup_key": f"{scenario_type}::{match_id}::{round_num}",
        "prototype_metadata": _json_dumps(
            {
                "match_id": match_id,
                "map_partition": map_partition,
                "round_num": round_num,
                "clan_name": clan_name,
                "team": team,
                "scenario_type": scenario_type,
                "source_asset": source_asset,
            }
        ),
    }


def _player_role_row(
    *,
    match_date: str,
    match_id: str,
    map_partition: str,
    lineup_id: str,
    lineup_index: int,
    clan_name: str,
    team: str,
    player_token: str,
    occupancy_pairs: list[tuple[str, float]],
) -> dict[str, object]:
    return {
        "match_date": match_date,
        "match_id": match_id,
        "map_partition": map_partition,
        "map_name": "mirage",
        "lineup_id": lineup_id,
        "lineup_index": lineup_index,
        "clan_name": clan_name,
        "team": team,
        "player_token": player_token,
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "rounds_played": 3,
        "occupancy_feature_keys": _json_dumps([name for name, _ in occupancy_pairs]),
        "occupancy_vector": _json_dumps([value for _, value in occupancy_pairs]),
        "embedding_input_text": f"role::{player_token}",
        "prototype_lookup_key": f"role::{match_id}::{player_token}",
    }


def _build_acceptance_inputs() -> dict[str, pd.DataFrame]:
    team_map_profile_features = pd.DataFrame(
        [
            _profile_feature_row(
                match_date="2026-04-15",
                match_id="match-a",
                map_partition="match-a-map1",
                lineup_id="alpha-main",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                role_pairs=[("occupancy::freeze_end::alive::a_main", 0.7), ("occupancy::opening::alive::mid", 0.3)],
                scenario_shares=[1 / 3, 1 / 3, 1 / 3, 0.0, 0.0],
            ),
            _profile_feature_row(
                match_date="2026-04-15",
                match_id="match-a",
                map_partition="match-a-map1",
                lineup_id="alpha-main",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                role_pairs=[("occupancy::freeze_end::alive::site_b", 0.8), ("occupancy::retake::alive::mid", 0.2)],
                scenario_shares=[1 / 3, 1 / 3, 1 / 3, 0.0, 0.0],
            ),
            _profile_feature_row(
                match_date="2026-04-16",
                match_id="match-b",
                map_partition="match-b-map1",
                lineup_id="alpha-main",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                role_pairs=[("occupancy::freeze_end::alive::a_main", 0.65), ("occupancy::opening::alive::mid", 0.35)],
                scenario_shares=[1 / 3, 1 / 3, 1 / 3, 0.0, 0.0],
            ),
            _profile_feature_row(
                match_date="2026-04-16",
                match_id="match-b",
                map_partition="match-b-map1",
                lineup_id="alpha-main",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                role_pairs=[("occupancy::freeze_end::alive::site_b", 0.75), ("occupancy::retake::alive::mid", 0.25)],
                scenario_shares=[1 / 3, 1 / 3, 1 / 3, 0.0, 0.0],
            ),
            _profile_feature_row(
                match_date="2026-04-17",
                match_id="match-c",
                map_partition="match-c-map1",
                lineup_id="bravo-main",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                role_pairs=[("occupancy::freeze_end::alive::b_apps", 0.7), ("occupancy::opening::alive::mid", 0.3)],
                scenario_shares=[1 / 3, 1 / 3, 1 / 3, 0.0, 0.0],
            ),
        ]
    )

    cluster_labels = {
        "economy": ["economy_cluster_00", "economy_cluster_01"],
        "tempo": ["tempo_cluster_00", "tempo_cluster_01"],
        "utility": ["utility_cluster_00", "utility_cluster_01"],
    }
    rows = [
        {
            "match_date": "2026-04-15",
            "match_id": "match-a",
            "map_partition": "match-a-map1",
            "round_num": 1,
            "lineup_id": "alpha-main",
            "lineup_index": 1,
            "clan_name": "Alpha",
            "team": "T",
            "scenario_type": "economy",
            "soft_membership": [0.92, 0.08],
            "embedding": [0.90, 0.10],
            "prototype_pairs": [("economy::proto_alpha", 0.10), ("economy::proto_bravo", 0.55)],
            "numeric_pairs": [("team_money", 24000.0), ("equipment_value", 26000.0), ("scenario_low_econ", 0.0)],
            "sparse_pairs": [("buy_composition=full_buy", 1.0), ("streak_state=win", 1.0)],
        },
        {
            "match_date": "2026-04-15",
            "match_id": "match-a",
            "map_partition": "match-a-map1",
            "round_num": 2,
            "lineup_id": "alpha-main",
            "lineup_index": 1,
            "clan_name": "Alpha",
            "team": "T",
            "scenario_type": "tempo",
            "soft_membership": [0.90, 0.10],
            "embedding": [0.86, 0.14],
            "prototype_pairs": [("tempo::proto_alpha", 0.12), ("tempo::proto_bravo", 0.52)],
            "numeric_pairs": [
                ("freeze_end_to_site_commit_seconds", 12.0),
                ("first_contact_seconds", 5.0),
                ("scenario_rush", 1.0),
            ],
            "sparse_pairs": [("commit_after_opening_loss=re_hit", 1.0), ("disadvantage_response=group", 1.0)],
        },
        {
            "match_date": "2026-04-15",
            "match_id": "match-a",
            "map_partition": "match-a-map1",
            "round_num": 3,
            "lineup_id": "alpha-main",
            "lineup_index": 1,
            "clan_name": "Alpha",
            "team": "T",
            "scenario_type": "utility",
            "soft_membership": [0.91, 0.09],
            "embedding": [0.88, 0.12],
            "prototype_pairs": [("utility::proto_alpha", 0.11), ("utility::proto_bravo", 0.50)],
            "numeric_pairs": [("utility_rows", 2.0), ("mean_site_target_density", 1.7), ("count_smoke", 1.0)],
            "sparse_pairs": [
                ("utility::smoke::approach_a::site_a::opening::site_a::exec", 1.5),
                ("utility::flash::approach_a::site_a::opening::site_a::support", 1.0),
            ],
        },
        {
            "match_date": "2026-04-15",
            "match_id": "match-a",
            "map_partition": "match-a-map1",
            "round_num": 4,
            "lineup_id": "alpha-main",
            "lineup_index": 2,
            "clan_name": "Alpha",
            "team": "CT",
            "scenario_type": "economy",
            "soft_membership": [0.14, 0.86],
            "embedding": [0.22, 0.78],
            "prototype_pairs": [("economy::proto_bravo", 0.14), ("economy::proto_alpha", 0.60)],
            "numeric_pairs": [("team_money", 13500.0), ("equipment_value", 15500.0), ("scenario_low_econ", 1.0)],
            "sparse_pairs": [("buy_composition=force", 1.0), ("streak_state=loss", 1.0)],
        },
        {
            "match_date": "2026-04-15",
            "match_id": "match-a",
            "map_partition": "match-a-map1",
            "round_num": 5,
            "lineup_id": "alpha-main",
            "lineup_index": 2,
            "clan_name": "Alpha",
            "team": "CT",
            "scenario_type": "tempo",
            "soft_membership": [0.18, 0.82],
            "embedding": [0.24, 0.76],
            "prototype_pairs": [("tempo::proto_bravo", 0.16), ("tempo::proto_alpha", 0.58)],
            "numeric_pairs": [
                ("freeze_end_to_site_commit_seconds", 23.0),
                ("first_contact_seconds", 7.5),
                ("scenario_rush", 0.0),
            ],
            "sparse_pairs": [("commit_after_opening_loss=hold", 1.0), ("disadvantage_response=stack", 1.0)],
        },
        {
            "match_date": "2026-04-15",
            "match_id": "match-a",
            "map_partition": "match-a-map1",
            "round_num": 6,
            "lineup_id": "alpha-main",
            "lineup_index": 2,
            "clan_name": "Alpha",
            "team": "CT",
            "scenario_type": "utility",
            "soft_membership": [0.15, 0.85],
            "embedding": [0.20, 0.80],
            "prototype_pairs": [("utility::proto_bravo", 0.13), ("utility::proto_alpha", 0.62)],
            "numeric_pairs": [("utility_rows", 1.0), ("mean_site_target_density", 1.0), ("count_smoke", 0.0)],
            "sparse_pairs": [("utility::flash::site_b::market::retake::site_b::pop", 1.0)],
        },
        {
            "match_date": "2026-04-16",
            "match_id": "match-b",
            "map_partition": "match-b-map1",
            "round_num": 7,
            "lineup_id": "alpha-main",
            "lineup_index": 1,
            "clan_name": "Alpha",
            "team": "T",
            "scenario_type": "economy",
            "soft_membership": [0.90, 0.10],
            "embedding": [0.87, 0.13],
            "prototype_pairs": [("economy::proto_alpha", 0.12), ("economy::proto_bravo", 0.50)],
            "numeric_pairs": [("team_money", 23000.0), ("equipment_value", 25000.0), ("scenario_low_econ", 0.0)],
            "sparse_pairs": [("buy_composition=full_buy", 1.0), ("streak_state=win", 1.0)],
        },
        {
            "match_date": "2026-04-16",
            "match_id": "match-b",
            "map_partition": "match-b-map1",
            "round_num": 8,
            "lineup_id": "alpha-main",
            "lineup_index": 1,
            "clan_name": "Alpha",
            "team": "T",
            "scenario_type": "tempo",
            "soft_membership": [0.88, 0.12],
            "embedding": [0.83, 0.17],
            "prototype_pairs": [("tempo::proto_alpha", 0.11), ("tempo::proto_bravo", 0.48)],
            "numeric_pairs": [
                ("freeze_end_to_site_commit_seconds", 13.0),
                ("first_contact_seconds", 5.5),
                ("scenario_rush", 1.0),
            ],
            "sparse_pairs": [("commit_after_opening_loss=re_hit", 1.0), ("disadvantage_response=group", 1.0)],
        },
        {
            "match_date": "2026-04-16",
            "match_id": "match-b",
            "map_partition": "match-b-map1",
            "round_num": 9,
            "lineup_id": "alpha-main",
            "lineup_index": 1,
            "clan_name": "Alpha",
            "team": "T",
            "scenario_type": "utility",
            "soft_membership": [0.89, 0.11],
            "embedding": [0.84, 0.16],
            "prototype_pairs": [("utility::proto_alpha", 0.12), ("utility::proto_bravo", 0.44)],
            "numeric_pairs": [("utility_rows", 2.0), ("mean_site_target_density", 1.6), ("count_smoke", 1.0)],
            "sparse_pairs": [
                ("utility::smoke::approach_a::site_a::opening::site_a::exec", 1.4),
                ("utility::flash::approach_a::site_a::opening::site_a::support", 1.1),
            ],
        },
        {
            "match_date": "2026-04-16",
            "match_id": "match-b",
            "map_partition": "match-b-map1",
            "round_num": 10,
            "lineup_id": "alpha-main",
            "lineup_index": 2,
            "clan_name": "Alpha",
            "team": "CT",
            "scenario_type": "economy",
            "soft_membership": [0.12, 0.88],
            "embedding": [0.18, 0.82],
            "prototype_pairs": [("economy::proto_bravo", 0.12), ("economy::proto_alpha", 0.63)],
            "numeric_pairs": [("team_money", 14500.0), ("equipment_value", 16500.0), ("scenario_low_econ", 1.0)],
            "sparse_pairs": [("buy_composition=force", 1.0), ("streak_state=loss", 1.0)],
        },
        {
            "match_date": "2026-04-16",
            "match_id": "match-b",
            "map_partition": "match-b-map1",
            "round_num": 11,
            "lineup_id": "alpha-main",
            "lineup_index": 2,
            "clan_name": "Alpha",
            "team": "CT",
            "scenario_type": "tempo",
            "soft_membership": [0.16, 0.84],
            "embedding": [0.21, 0.79],
            "prototype_pairs": [("tempo::proto_bravo", 0.15), ("tempo::proto_alpha", 0.60)],
            "numeric_pairs": [
                ("freeze_end_to_site_commit_seconds", 22.0),
                ("first_contact_seconds", 7.0),
                ("scenario_rush", 0.0),
            ],
            "sparse_pairs": [("commit_after_opening_loss=hold", 1.0), ("disadvantage_response=stack", 1.0)],
        },
        {
            "match_date": "2026-04-16",
            "match_id": "match-b",
            "map_partition": "match-b-map1",
            "round_num": 12,
            "lineup_id": "alpha-main",
            "lineup_index": 2,
            "clan_name": "Alpha",
            "team": "CT",
            "scenario_type": "utility",
            "soft_membership": [0.14, 0.86],
            "embedding": [0.19, 0.81],
            "prototype_pairs": [("utility::proto_bravo", 0.11), ("utility::proto_alpha", 0.65)],
            "numeric_pairs": [("utility_rows", 1.0), ("mean_site_target_density", 1.1), ("count_smoke", 0.0)],
            "sparse_pairs": [("utility::flash::site_b::market::retake::site_b::pop", 1.1)],
        },
        {
            "match_date": "2026-04-17",
            "match_id": "match-c",
            "map_partition": "match-c-map1",
            "round_num": 13,
            "lineup_id": "bravo-main",
            "lineup_index": 1,
            "clan_name": "Bravo",
            "team": "T",
            "scenario_type": "economy",
            "soft_membership": [0.10, 0.90],
            "embedding": [0.16, 0.84],
            "prototype_pairs": [("economy::proto_bravo", 0.10), ("economy::proto_alpha", 0.64)],
            "numeric_pairs": [("team_money", 15000.0), ("equipment_value", 17000.0), ("scenario_low_econ", 1.0)],
            "sparse_pairs": [("buy_composition=force", 1.0), ("streak_state=loss", 1.0)],
        },
        {
            "match_date": "2026-04-17",
            "match_id": "match-c",
            "map_partition": "match-c-map1",
            "round_num": 14,
            "lineup_id": "bravo-main",
            "lineup_index": 1,
            "clan_name": "Bravo",
            "team": "T",
            "scenario_type": "tempo",
            "soft_membership": [0.12, 0.88],
            "embedding": [0.18, 0.82],
            "prototype_pairs": [("tempo::proto_bravo", 0.10), ("tempo::proto_alpha", 0.63)],
            "numeric_pairs": [
                ("freeze_end_to_site_commit_seconds", 21.0),
                ("first_contact_seconds", 7.2),
                ("scenario_rush", 0.0),
            ],
            "sparse_pairs": [("commit_after_opening_loss=hold", 1.0), ("disadvantage_response=split", 1.0)],
        },
        {
            "match_date": "2026-04-17",
            "match_id": "match-c",
            "map_partition": "match-c-map1",
            "round_num": 15,
            "lineup_id": "bravo-main",
            "lineup_index": 1,
            "clan_name": "Bravo",
            "team": "T",
            "scenario_type": "utility",
            "soft_membership": [0.11, 0.89],
            "embedding": [0.17, 0.83],
            "prototype_pairs": [("utility::proto_bravo", 0.09), ("utility::proto_alpha", 0.61)],
            "numeric_pairs": [("utility_rows", 1.0), ("mean_site_target_density", 1.0), ("count_smoke", 0.0)],
            "sparse_pairs": [("utility::flash::site_b::market::retake::site_b::pop", 1.2)],
        },
    ]

    scenario_cluster_membership = pd.DataFrame(
        [
            _membership_row(
                match_date=row["match_date"],
                match_id=row["match_id"],
                map_partition=row["map_partition"],
                round_num=row["round_num"],
                lineup_id=row["lineup_id"],
                lineup_index=row["lineup_index"],
                clan_name=row["clan_name"],
                team=row["team"],
                scenario_type=row["scenario_type"],
                cluster_labels=cluster_labels[row["scenario_type"]],
                soft_membership=row["soft_membership"],
            )
            for row in rows
        ]
    )
    round_scenario_embedding = pd.DataFrame(
        [
            _embedding_row(
                match_id=row["match_id"],
                map_partition=row["map_partition"],
                round_num=row["round_num"],
                clan_name=row["clan_name"],
                team=row["team"],
                scenario_type=row["scenario_type"],
                embedding=row["embedding"],
                soft_membership=row["soft_membership"],
            )
            for row in rows
        ]
    )
    scenario_prototype_distance = pd.DataFrame(
        [
            _prototype_distance_row(
                match_date=row["match_date"],
                match_id=row["match_id"],
                map_partition=row["map_partition"],
                round_num=row["round_num"],
                lineup_id=row["lineup_id"],
                lineup_index=row["lineup_index"],
                clan_name=row["clan_name"],
                team=row["team"],
                scenario_type=row["scenario_type"],
                prototype_pairs=row["prototype_pairs"],
            )
            for row in rows
        ]
    )
    round_scenario_features = pd.DataFrame(
        [
            _scenario_feature_row(
                match_date=row["match_date"],
                match_id=row["match_id"],
                map_partition=row["map_partition"],
                round_num=row["round_num"],
                lineup_id=row["lineup_id"],
                lineup_index=row["lineup_index"],
                clan_name=row["clan_name"],
                team=row["team"],
                scenario_type=row["scenario_type"],
                numeric_pairs=row["numeric_pairs"],
                sparse_pairs=row["sparse_pairs"],
            )
            for row in rows
        ]
    )

    prototype_round_index = pd.DataFrame(
        [
            _prototype_index_row(
                prototype_lookup_key="economy::proto_alpha",
                match_date="2026-04-10",
                match_id="proto-a",
                map_partition="proto-a-map1",
                round_num=8,
                lineup_id="alpha-archive",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                scenario_type="economy",
                numeric_pairs=[("team_money", 24500.0), ("equipment_value", 26200.0), ("scenario_low_econ", 0.0)],
                sparse_pairs=[("buy_composition=full_buy", 1.0), ("streak_state=win", 1.0)],
            ),
            _prototype_index_row(
                prototype_lookup_key="economy::proto_bravo",
                match_date="2026-04-11",
                match_id="proto-b",
                map_partition="proto-b-map1",
                round_num=11,
                lineup_id="bravo-archive",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                scenario_type="economy",
                numeric_pairs=[("team_money", 14500.0), ("equipment_value", 16800.0), ("scenario_low_econ", 1.0)],
                sparse_pairs=[("buy_composition=force", 1.0), ("streak_state=loss", 1.0)],
            ),
            _prototype_index_row(
                prototype_lookup_key="tempo::proto_alpha",
                match_date="2026-04-10",
                match_id="proto-a",
                map_partition="proto-a-map1",
                round_num=9,
                lineup_id="alpha-archive",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                scenario_type="tempo",
                numeric_pairs=[("freeze_end_to_site_commit_seconds", 12.0), ("first_contact_seconds", 5.0), ("scenario_rush", 1.0)],
                sparse_pairs=[("commit_after_opening_loss=re_hit", 1.0), ("disadvantage_response=group", 1.0)],
            ),
            _prototype_index_row(
                prototype_lookup_key="tempo::proto_bravo",
                match_date="2026-04-11",
                match_id="proto-b",
                map_partition="proto-b-map1",
                round_num=12,
                lineup_id="bravo-archive",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                scenario_type="tempo",
                numeric_pairs=[("freeze_end_to_site_commit_seconds", 22.0), ("first_contact_seconds", 7.1), ("scenario_rush", 0.0)],
                sparse_pairs=[("commit_after_opening_loss=hold", 1.0), ("disadvantage_response=split", 1.0)],
            ),
            _prototype_index_row(
                prototype_lookup_key="utility::proto_alpha",
                match_date="2026-04-10",
                match_id="proto-a",
                map_partition="proto-a-map1",
                round_num=10,
                lineup_id="alpha-archive",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                scenario_type="utility",
                numeric_pairs=[("utility_rows", 2.0), ("mean_site_target_density", 1.7), ("count_smoke", 1.0)],
                sparse_pairs=[
                    ("utility::smoke::approach_a::site_a::opening::site_a::exec", 1.5),
                    ("utility::flash::approach_a::site_a::opening::site_a::support", 1.0),
                ],
            ),
            _prototype_index_row(
                prototype_lookup_key="utility::proto_bravo",
                match_date="2026-04-11",
                match_id="proto-b",
                map_partition="proto-b-map1",
                round_num=13,
                lineup_id="bravo-archive",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                scenario_type="utility",
                numeric_pairs=[("utility_rows", 1.0), ("mean_site_target_density", 1.0), ("count_smoke", 0.0)],
                sparse_pairs=[("utility::flash::site_b::market::retake::site_b::pop", 1.1)],
            ),
        ]
    )

    player_role_features = pd.DataFrame(
        [
            _player_role_row(
                match_date="2026-04-15",
                match_id="match-a",
                map_partition="match-a-map1",
                lineup_id="alpha-main",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                player_token="alpha_1",
                occupancy_pairs=[("occupancy::freeze_end::alive::a_main", 0.8), ("occupancy::opening::alive::mid", 0.2)],
            ),
            _player_role_row(
                match_date="2026-04-15",
                match_id="match-a",
                map_partition="match-a-map1",
                lineup_id="alpha-main",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                player_token="alpha_2",
                occupancy_pairs=[("occupancy::freeze_end::alive::mid", 0.7), ("occupancy::opening::alive::connector", 0.3)],
            ),
            _player_role_row(
                match_date="2026-04-16",
                match_id="match-b",
                map_partition="match-b-map1",
                lineup_id="alpha-main",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                player_token="alpha_1",
                occupancy_pairs=[("occupancy::freeze_end::alive::a_main", 0.78), ("occupancy::opening::alive::mid", 0.22)],
            ),
            _player_role_row(
                match_date="2026-04-16",
                match_id="match-b",
                map_partition="match-b-map1",
                lineup_id="alpha-main",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                player_token="alpha_2",
                occupancy_pairs=[("occupancy::freeze_end::alive::mid", 0.68), ("occupancy::opening::alive::connector", 0.32)],
            ),
            _player_role_row(
                match_date="2026-04-15",
                match_id="match-a",
                map_partition="match-a-map1",
                lineup_id="alpha-main",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                player_token="alpha_ct_1",
                occupancy_pairs=[("occupancy::freeze_end::alive::site_b", 0.82), ("occupancy::retake::alive::mid", 0.18)],
            ),
            _player_role_row(
                match_date="2026-04-15",
                match_id="match-a",
                map_partition="match-a-map1",
                lineup_id="alpha-main",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                player_token="alpha_ct_2",
                occupancy_pairs=[("occupancy::freeze_end::alive::window", 0.70), ("occupancy::retake::alive::market", 0.30)],
            ),
            _player_role_row(
                match_date="2026-04-16",
                match_id="match-b",
                map_partition="match-b-map1",
                lineup_id="alpha-main",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                player_token="alpha_ct_1",
                occupancy_pairs=[("occupancy::freeze_end::alive::site_b", 0.80), ("occupancy::retake::alive::mid", 0.20)],
            ),
            _player_role_row(
                match_date="2026-04-16",
                match_id="match-b",
                map_partition="match-b-map1",
                lineup_id="alpha-main",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                player_token="alpha_ct_2",
                occupancy_pairs=[("occupancy::freeze_end::alive::window", 0.68), ("occupancy::retake::alive::market", 0.32)],
            ),
            _player_role_row(
                match_date="2026-04-17",
                match_id="match-c",
                map_partition="match-c-map1",
                lineup_id="bravo-main",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                player_token="bravo_1",
                occupancy_pairs=[("occupancy::freeze_end::alive::b_apps", 0.8), ("occupancy::opening::alive::mid", 0.2)],
            ),
            _player_role_row(
                match_date="2026-04-17",
                match_id="match-c",
                map_partition="match-c-map1",
                lineup_id="bravo-main",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                player_token="bravo_2",
                occupancy_pairs=[("occupancy::freeze_end::alive::mid", 0.6), ("occupancy::opening::alive::short_b", 0.4)],
            ),
        ]
    )

    team_map_profile, team_similarity = build_team_profile_outputs(
        team_map_profile_features,
        round_scenario_embedding,
        scenario_cluster_membership,
        scenario_prototype_distance,
        prototype_round_index,
    )

    return {
        "round_scenario_features": round_scenario_features,
        "player_role_features": player_role_features,
        "round_scenario_embedding": round_scenario_embedding,
        "scenario_cluster_membership": scenario_cluster_membership,
        "scenario_prototype_distance": scenario_prototype_distance,
        "prototype_round_index": prototype_round_index,
        "team_map_profile_features": team_map_profile_features,
        "team_map_profile": team_map_profile,
        "team_similarity": team_similarity,
    }


def test_acceptance_outputs_materialize_stability_temporal_neighbor_and_demo_artifacts() -> None:
    inputs = _build_acceptance_inputs()

    (
        cluster_stability,
        temporal_robustness,
        nearest_neighbor_sanity,
        tactic_cards,
        demo_workflows,
    ) = build_acceptance_outputs(
        inputs["round_scenario_features"],
        inputs["player_role_features"],
        inputs["round_scenario_embedding"],
        inputs["scenario_cluster_membership"],
        inputs["scenario_prototype_distance"],
        inputs["team_map_profile"],
        inputs["team_similarity"],
    )

    assert list(cluster_stability.columns) == CLUSTER_STABILITY_COLUMNS
    assert list(temporal_robustness.columns) == TEMPORAL_ROBUSTNESS_COLUMNS
    assert list(nearest_neighbor_sanity.columns) == NEAREST_NEIGHBOR_SANITY_COLUMNS
    assert list(tactic_cards.columns) == TACTIC_CARD_COLUMNS
    assert list(demo_workflows.columns) == DEMO_WORKFLOW_COLUMNS

    assert set(cluster_stability["scenario_type"]) == {"economy", "tempo", "utility"}
    assert set(demo_workflows["workflow_type"]) == {"self_analysis", "opponent_scouting"}

    temporal_row = temporal_robustness.loc[
        (temporal_robustness["lineup_id"] == "alpha-main")
        & (temporal_robustness["team"] == "T")
        & (temporal_robustness["scenario_type"] == "economy")
    ].iloc[0]
    assert temporal_row["reference_match_id"] == "match-a"
    assert temporal_row["comparison_match_id"] == "match-b"
    assert float(temporal_row["temporal_robustness_score"]) > 0.5

    neighbor_row = nearest_neighbor_sanity.loc[
        (nearest_neighbor_sanity["reference_match_id"] == "match-a")
        & (nearest_neighbor_sanity["scenario_type"] == "economy")
        & (nearest_neighbor_sanity["neighbor_rank"] == 1)
    ].iloc[0]
    assert bool(neighbor_row["same_cluster"]) is True
    assert neighbor_row["neighbor_match_id"] == "match-b"

    tactic_card = tactic_cards.loc[
        (tactic_cards["match_id"] == "match-a")
        & (tactic_cards["lineup_id"] == "alpha-main")
        & (tactic_cards["team"] == "T")
        & (tactic_cards["scenario_type"] == "economy")
    ].iloc[0]
    numeric_signature = json.loads(tactic_card["centroid_numeric_signature"])
    prototype_rounds = json.loads(tactic_card["prototype_rounds"])
    traceability = json.loads(tactic_card["traceability_sources"])
    assert tactic_card["primary_cluster_label"] == "economy_cluster_00"
    assert numeric_signature
    assert prototype_rounds[0]["prototype_lookup_key"] == "economy::proto_alpha"
    assert "economy::proto_alpha" in traceability["prototype_lookup_keys"]
    assert "Primary cluster economy_cluster_00" in tactic_card["summary_text"]

    self_workflow = demo_workflows.loc[demo_workflows["workflow_type"] == "self_analysis"].iloc[0]
    opponent_workflow = demo_workflows.loc[demo_workflows["workflow_type"] == "opponent_scouting"].iloc[0]
    assert self_workflow["reference_match_id"] == "match-a"
    assert self_workflow["candidate_match_id"] == "match-b"
    assert opponent_workflow["candidate_match_id"] == "match-c"
    assert json.loads(self_workflow["acceptance_gaps"]) == []
    assert json.loads(opponent_workflow["reference_player_snapshot"])
    assert json.loads(opponent_workflow["reference_card_ids"])


def test_acceptance_runner_and_cli_materialize_outputs(tmp_path: Path) -> None:
    inputs = _build_acceptance_inputs()
    output_dir = tmp_path / "output"
    runner = AcceptanceRunner(
        feature_asset_source=InMemoryExtractionSource(
            {
                "round_scenario_features": inputs["round_scenario_features"],
                "player_role_features": inputs["player_role_features"],
            }
        ),
        scenario_asset_source=InMemoryExtractionSource(
            {
                "round_scenario_embedding": inputs["round_scenario_embedding"],
                "scenario_cluster_membership": inputs["scenario_cluster_membership"],
                "scenario_prototype_distance": inputs["scenario_prototype_distance"],
            }
        ),
        profile_asset_source=InMemoryExtractionSource(
            {
                "team_map_profile": inputs["team_map_profile"],
                "team_similarity": inputs["team_similarity"],
            }
        ),
        writer=CsvAssetWriter(output_dir),
    )

    result = runner.run(
        mode="incremental",
        partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15", "2026-04-16", "2026-04-17"]),
    )

    assert result.assets["cluster_stability_evidence"].row_count > 0
    assert result.assets["tactic_cards"].row_count > 0
    assert result.assets["demo_workflow_artifacts"].row_count == 2
    assert (output_dir / "cluster_stability_evidence.csv").is_file()
    assert (output_dir / "temporal_robustness_evidence.csv").is_file()
    assert (output_dir / "nearest_neighbor_sanity.csv").is_file()
    assert (output_dir / "tactic_cards.csv").is_file()
    assert (output_dir / "demo_workflow_artifacts.csv").is_file()

    feature_dir = tmp_path / "features"
    scenario_dir = tmp_path / "scenario"
    profile_dir = tmp_path / "profiles"
    cli_output_dir = tmp_path / "cli-output"
    feature_dir.mkdir()
    scenario_dir.mkdir()
    profile_dir.mkdir()

    inputs["round_scenario_features"].to_csv(feature_dir / "round_scenario_features.csv", index=False)
    inputs["player_role_features"].to_csv(feature_dir / "player_role_features.csv", index=False)
    inputs["round_scenario_embedding"].to_csv(scenario_dir / "round_scenario_embedding.csv", index=False)
    inputs["scenario_cluster_membership"].to_csv(scenario_dir / "scenario_cluster_membership.csv", index=False)
    inputs["scenario_prototype_distance"].to_csv(scenario_dir / "scenario_prototype_distance.csv", index=False)
    inputs["team_map_profile"].to_csv(profile_dir / "team_map_profile.csv", index=False)
    inputs["team_similarity"].to_csv(profile_dir / "team_similarity.csv", index=False)

    exit_code = acceptance_main(
        [
            "--feature-asset-dir",
            str(feature_dir),
            "--scenario-asset-dir",
            str(scenario_dir),
            "--profile-asset-dir",
            str(profile_dir),
            "--output-dir",
            str(cli_output_dir),
            "--mode",
            "incremental",
            "--match-date",
            "2026-04-15",
            "--match-date",
            "2026-04-16",
            "--match-date",
            "2026-04-17",
        ]
    )

    assert exit_code == 0
    assert (cli_output_dir / "cluster_stability_evidence.csv").is_file()
    assert (cli_output_dir / "temporal_robustness_evidence.csv").is_file()
    assert (cli_output_dir / "nearest_neighbor_sanity.csv").is_file()
    assert (cli_output_dir / "tactic_cards.csv").is_file()
    assert (cli_output_dir / "demo_workflow_artifacts.csv").is_file()
