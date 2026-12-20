from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.extraction import CsvAssetWriter, InMemoryExtractionSource, PartitionFilter  # noqa: E402
from cs2_tactics.team_profile_runner import main as team_profile_main  # noqa: E402
from cs2_tactics.team_profiles import (  # noqa: E402
    TEAM_MAP_PROFILE_COLUMNS,
    TEAM_SIMILARITY_COLUMNS,
    TeamProfileRunner,
    build_team_profile_outputs,
    retrieve_team_prototype_rounds,
)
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
        "round_count": 4,
        "profile_feature_vector": _json_dumps([4.0, 0.25, 0.25, 0.25, 0.0, 0.25]),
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
        "primary_cluster_label": cluster_labels[int(pd.Series(soft_membership).idxmax())],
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
        "numeric_feature_names": _json_dumps(["f0", "f1"]),
        "numeric_feature_vector": _json_dumps([1.0, 2.0]),
        "sparse_feature_keys": _json_dumps([]),
        "sparse_feature_values": _json_dumps([]),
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


def _build_team_profile_inputs() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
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
                role_pairs=[("site_a_hit", 0.8), ("mid_lurk", 0.2)],
            ),
            _profile_feature_row(
                match_date="2026-04-15",
                match_id="match-a",
                map_partition="match-a-map1",
                lineup_id="alpha-main",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                role_pairs=[("site_b_anchor", 0.8), ("retake_mid", 0.2)],
            ),
            _profile_feature_row(
                match_date="2026-04-16",
                match_id="match-b",
                map_partition="match-b-map1",
                lineup_id="alpha-sub",
                lineup_index=1,
                clan_name="Alpha",
                team="T",
                role_pairs=[("site_a_hit", 0.6), ("mid_lurk", 0.4)],
            ),
            _profile_feature_row(
                match_date="2026-04-16",
                match_id="match-b",
                map_partition="match-b-map1",
                lineup_id="bravo-main",
                lineup_index=2,
                clan_name="Bravo",
                team="T",
                role_pairs=[("site_b_hit", 0.7), ("late_split", 0.3)],
            ),
        ]
    )

    cluster_labels = {
        "economy": ["economy_cluster_00", "economy_cluster_01"],
        "tempo": ["tempo_cluster_00", "tempo_cluster_01"],
        "utility": ["utility_cluster_00", "utility_cluster_01"],
    }
    memberships = [
        ("2026-04-15", "match-a", "match-a-map1", 1, "alpha-main", 1, "Alpha", "T", "economy", [0.9, 0.1]),
        ("2026-04-15", "match-a", "match-a-map1", 2, "alpha-main", 1, "Alpha", "T", "tempo", [0.7, 0.3]),
        ("2026-04-15", "match-a", "match-a-map1", 3, "alpha-main", 1, "Alpha", "T", "utility", [0.8, 0.2]),
        ("2026-04-15", "match-a", "match-a-map1", 4, "alpha-main", 2, "Alpha", "CT", "economy", [0.3, 0.7]),
        ("2026-04-15", "match-a", "match-a-map1", 5, "alpha-main", 2, "Alpha", "CT", "tempo", [0.2, 0.8]),
        ("2026-04-15", "match-a", "match-a-map1", 6, "alpha-main", 2, "Alpha", "CT", "utility", [0.5, 0.5]),
        ("2026-04-16", "match-b", "match-b-map1", 7, "alpha-sub", 1, "Alpha", "T", "economy", [0.85, 0.15]),
        ("2026-04-16", "match-b", "match-b-map1", 8, "alpha-sub", 1, "Alpha", "T", "tempo", [0.75, 0.25]),
        ("2026-04-16", "match-b", "match-b-map1", 9, "alpha-sub", 1, "Alpha", "T", "utility", [0.78, 0.22]),
        ("2026-04-16", "match-b", "match-b-map1", 10, "bravo-main", 2, "Bravo", "T", "economy", [0.2, 0.8]),
        ("2026-04-16", "match-b", "match-b-map1", 11, "bravo-main", 2, "Bravo", "T", "tempo", [0.1, 0.9]),
        ("2026-04-16", "match-b", "match-b-map1", 12, "bravo-main", 2, "Bravo", "T", "utility", [0.25, 0.75]),
    ]
    scenario_cluster_membership = pd.DataFrame(
        [
            _membership_row(
                match_date=match_date,
                match_id=match_id,
                map_partition=map_partition,
                round_num=round_num,
                lineup_id=lineup_id,
                lineup_index=lineup_index,
                clan_name=clan_name,
                team=team,
                scenario_type=scenario_type,
                cluster_labels=cluster_labels[scenario_type],
                soft_membership=soft_membership,
            )
            for (
                match_date,
                match_id,
                map_partition,
                round_num,
                lineup_id,
                lineup_index,
                clan_name,
                team,
                scenario_type,
                soft_membership,
            ) in memberships
        ]
    )

    embedding_map = {
        ("Alpha", "T"): {
            "economy": [0.9, 0.1],
            "tempo": [0.7, 0.2],
            "utility": [0.8, 0.1],
        },
        ("Alpha", "CT"): {
            "economy": [0.3, 0.7],
            "tempo": [0.2, 0.8],
            "utility": [0.4, 0.6],
        },
        ("Bravo", "T"): {
            "economy": [0.1, 0.9],
            "tempo": [0.2, 0.95],
            "utility": [0.25, 0.85],
        },
    }
    round_scenario_embedding = pd.DataFrame(
        [
            _embedding_row(
                match_id=match_id,
                map_partition=map_partition,
                round_num=round_num,
                clan_name=clan_name,
                team=team,
                scenario_type=scenario_type,
                embedding=embedding_map[(clan_name, team)][scenario_type],
                soft_membership=soft_membership,
            )
            for (
                _match_date,
                match_id,
                map_partition,
                round_num,
                _lineup_id,
                _lineup_index,
                clan_name,
                team,
                scenario_type,
                soft_membership,
            ) in memberships
        ]
    )

    prototype_pairs = {
        ("alpha-main", "T", "economy"): [("economy::proto_alpha", 0.10), ("economy::proto_bravo", 0.60)],
        ("alpha-main", "T", "tempo"): [("tempo::proto_alpha", 0.12), ("tempo::proto_bravo", 0.55)],
        ("alpha-main", "T", "utility"): [("utility::proto_alpha", 0.14), ("utility::proto_bravo", 0.50)],
        ("alpha-main", "CT", "economy"): [("economy::proto_alpha_ct", 0.20), ("economy::proto_alpha", 0.35)],
        ("alpha-main", "CT", "tempo"): [("tempo::proto_alpha_ct", 0.18), ("tempo::proto_alpha", 0.40)],
        ("alpha-main", "CT", "utility"): [("utility::proto_alpha_ct", 0.16), ("utility::proto_alpha", 0.38)],
        ("alpha-sub", "T", "economy"): [("economy::proto_alpha", 0.11), ("economy::proto_bravo", 0.52)],
        ("alpha-sub", "T", "tempo"): [("tempo::proto_alpha", 0.10), ("tempo::proto_bravo", 0.48)],
        ("alpha-sub", "T", "utility"): [("utility::proto_alpha", 0.12), ("utility::proto_bravo", 0.45)],
        ("bravo-main", "T", "economy"): [("economy::proto_bravo", 0.10), ("economy::proto_alpha", 0.58)],
        ("bravo-main", "T", "tempo"): [("tempo::proto_bravo", 0.12), ("tempo::proto_alpha", 0.62)],
        ("bravo-main", "T", "utility"): [("utility::proto_bravo", 0.14), ("utility::proto_alpha", 0.57)],
    }
    scenario_prototype_distance = pd.DataFrame(
        [
            _prototype_distance_row(
                match_date=match_date,
                match_id=match_id,
                map_partition=map_partition,
                round_num=round_num,
                lineup_id=lineup_id,
                lineup_index=lineup_index,
                clan_name=clan_name,
                team=team,
                scenario_type=scenario_type,
                prototype_pairs=prototype_pairs[(lineup_id, team, scenario_type)],
            )
            for (
                match_date,
                match_id,
                map_partition,
                round_num,
                lineup_id,
                lineup_index,
                clan_name,
                team,
                scenario_type,
                _soft_membership,
            ) in memberships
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
            ),
            _prototype_index_row(
                prototype_lookup_key="economy::proto_bravo",
                match_date="2026-04-11",
                match_id="proto-b",
                map_partition="proto-b-map1",
                round_num=12,
                lineup_id="bravo-archive",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                scenario_type="economy",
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
            ),
            _prototype_index_row(
                prototype_lookup_key="tempo::proto_bravo",
                match_date="2026-04-11",
                match_id="proto-b",
                map_partition="proto-b-map1",
                round_num=13,
                lineup_id="bravo-archive",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                scenario_type="tempo",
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
            ),
            _prototype_index_row(
                prototype_lookup_key="utility::proto_bravo",
                match_date="2026-04-11",
                match_id="proto-b",
                map_partition="proto-b-map1",
                round_num=14,
                lineup_id="bravo-archive",
                lineup_index=1,
                clan_name="Bravo",
                team="T",
                scenario_type="utility",
            ),
            _prototype_index_row(
                prototype_lookup_key="economy::proto_alpha_ct",
                match_date="2026-04-12",
                match_id="proto-ct",
                map_partition="proto-ct-map1",
                round_num=3,
                lineup_id="alpha-archive",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                scenario_type="economy",
            ),
            _prototype_index_row(
                prototype_lookup_key="tempo::proto_alpha_ct",
                match_date="2026-04-12",
                match_id="proto-ct",
                map_partition="proto-ct-map1",
                round_num=4,
                lineup_id="alpha-archive",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                scenario_type="tempo",
            ),
            _prototype_index_row(
                prototype_lookup_key="utility::proto_alpha_ct",
                match_date="2026-04-12",
                match_id="proto-ct",
                map_partition="proto-ct-map1",
                round_num=5,
                lineup_id="alpha-archive",
                lineup_index=2,
                clan_name="Alpha",
                team="CT",
                scenario_type="utility",
            ),
        ]
    )

    return (
        team_map_profile_features,
        round_scenario_embedding,
        scenario_cluster_membership,
        scenario_prototype_distance,
        prototype_round_index,
    )


def test_team_profile_aggregation_is_lineup_aware_and_preserves_ct_t_outputs() -> None:
    inputs = _build_team_profile_inputs()

    team_map_profile, team_similarity = build_team_profile_outputs(*inputs)

    assert list(team_map_profile.columns) == TEAM_MAP_PROFILE_COLUMNS
    assert list(team_similarity.columns) == TEAM_SIMILARITY_COLUMNS
    assert set(team_map_profile["team"]) == {"CT", "T"}
    assert set(team_map_profile.loc[team_map_profile["clan_name"] == "Alpha", "lineup_id"]) == {"alpha-main", "alpha-sub"}

    alpha_main_t = team_map_profile.loc[
        (team_map_profile["match_id"] == "match-a")
        & (team_map_profile["lineup_id"] == "alpha-main")
        & (team_map_profile["team"] == "T")
    ].iloc[0]
    alpha_main_ct = team_map_profile.loc[
        (team_map_profile["match_id"] == "match-a")
        & (team_map_profile["lineup_id"] == "alpha-main")
        & (team_map_profile["team"] == "CT")
    ].iloc[0]

    assert json.loads(alpha_main_t["scenario_rate_labels"]) == ["economy", "tempo", "utility", "postplant", "spatial"]
    assert alpha_main_t["opposite_side"] == "CT"
    assert alpha_main_ct["opposite_side"] == "T"
    assert json.loads(alpha_main_t["scenario_mix_labels"])
    assert json.loads(alpha_main_t["team_embedding_feature_names"])


def test_team_similarity_schema_supports_self_analysis_and_opponent_scouting() -> None:
    inputs = _build_team_profile_inputs()
    _, team_similarity = build_team_profile_outputs(*inputs)

    alpha_t_rows = team_similarity.loc[
        (team_similarity["reference_lineup_id"] == "alpha-main")
        & (team_similarity["reference_team"] == "T")
    ].copy()

    assert {"self_analysis", "opponent_scouting"}.issubset(set(alpha_t_rows["comparison_context"]))
    self_row = alpha_t_rows.loc[alpha_t_rows["candidate_lineup_id"] == "alpha-sub"].iloc[0]
    opponent_row = alpha_t_rows.loc[alpha_t_rows["candidate_lineup_id"] == "bravo-main"].iloc[0]

    assert self_row["comparison_context"] == "self_analysis"
    assert opponent_row["comparison_context"] == "opponent_scouting"
    assert self_row["overall_distance"] < opponent_row["overall_distance"]
    assert self_row["similarity_score"] > opponent_row["similarity_score"]
    assert self_row["distance_metric"] == "weighted_jsd_cosine_l1_jaccard"
    assert self_row["divergence_metric"] == "jensen_shannon"


def test_prototype_retrieval_keeps_traceability_back_to_source_rounds() -> None:
    inputs = _build_team_profile_inputs()
    team_map_profile, _ = build_team_profile_outputs(*inputs)

    retrieved = retrieve_team_prototype_rounds(
        team_map_profile,
        lineup_id="alpha-main",
        match_id="match-a",
        map_partition="match-a-map1",
        team="T",
    )

    assert not retrieved.empty
    assert {"source_match_id", "source_map_partition", "source_round_num", "prototype_lookup_key", "scenario_type"}.issubset(
        retrieved.columns
    )
    economy_row = retrieved.loc[retrieved["scenario_type"] == "economy"].iloc[0]
    assert economy_row["prototype_lookup_key"] == "economy::proto_alpha"
    assert economy_row["source_match_id"] == "proto-a"
    assert economy_row["source_map_partition"] == "proto-a-map1"
    assert economy_row["source_round_num"] == 8


def test_team_profile_runner_and_cli_materialize_outputs(tmp_path: Path) -> None:
    (
        team_map_profile_features,
        round_scenario_embedding,
        scenario_cluster_membership,
        scenario_prototype_distance,
        prototype_round_index,
    ) = _build_team_profile_inputs()

    output_dir = tmp_path / "output"
    runner = TeamProfileRunner(
        feature_asset_source=InMemoryExtractionSource(
            {
                "team_map_profile_features": team_map_profile_features,
                "prototype_round_index": prototype_round_index,
            }
        ),
        scenario_asset_source=InMemoryExtractionSource(
            {
                "round_scenario_embedding": round_scenario_embedding,
                "scenario_cluster_membership": scenario_cluster_membership,
                "scenario_prototype_distance": scenario_prototype_distance,
            }
        ),
        writer=CsvAssetWriter(output_dir),
    )

    result = runner.run(
        mode="incremental",
        partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15", "2026-04-16"]),
    )

    assert result.assets["team_map_profile"].row_count > 0
    assert result.assets["team_similarity"].row_count > 0
    assert (output_dir / "team_map_profile.csv").is_file()
    assert (output_dir / "team_similarity.csv").is_file()

    feature_dir = tmp_path / "features"
    scenario_dir = tmp_path / "scenario"
    cli_output_dir = tmp_path / "cli-output"
    feature_dir.mkdir()
    scenario_dir.mkdir()

    team_map_profile_features.to_csv(feature_dir / "team_map_profile_features.csv", index=False)
    prototype_round_index.to_csv(feature_dir / "prototype_round_index.csv", index=False)
    round_scenario_embedding.to_csv(scenario_dir / "round_scenario_embedding.csv", index=False)
    scenario_cluster_membership.to_csv(scenario_dir / "scenario_cluster_membership.csv", index=False)
    scenario_prototype_distance.to_csv(scenario_dir / "scenario_prototype_distance.csv", index=False)

    exit_code = team_profile_main(
        [
            "--feature-asset-dir",
            str(feature_dir),
            "--scenario-asset-dir",
            str(scenario_dir),
            "--output-dir",
            str(cli_output_dir),
            "--mode",
            "incremental",
            "--match-date",
            "2026-04-15",
            "--match-date",
            "2026-04-16",
        ]
    )

    assert exit_code == 0
    assert (cli_output_dir / "team_map_profile.csv").is_file()
    assert (cli_output_dir / "team_similarity.csv").is_file()
