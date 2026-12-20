from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.extraction import CsvAssetWriter, ExtractionError, PartitionFilter  # noqa: E402
from cs2_tactics.scenario_model_runner import main as scenario_model_main  # noqa: E402
from cs2_tactics.scenario_models import (  # noqa: E402
    ROUND_SCENARIO_EMBEDDING_COLUMNS,
    SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS,
    SCENARIO_MODEL_REGISTRY_COLUMNS,
    SCENARIO_PROTOTYPE_DISTANCE_COLUMNS,
    UTILITY_MOTIF_WEIGHT_COLUMNS,
    ScenarioModelRunner,
    build_scenario_model_outputs,
    transform_round_scenario_features,
)
from cs2_tactics.semantic_contract import TACTICS_CONTRACT_VERSION  # noqa: E402


def _json_dumps(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=True)


def _scenario_row(
    *,
    match_date: str,
    match_id: str,
    map_partition: str,
    round_num: int,
    map_name: str,
    lineup_id: str,
    lineup_index: int,
    clan_name: str,
    team: str,
    scenario_type: str,
    source_asset: str,
    numeric_pairs: list[tuple[str, float]],
    sparse_pairs: list[tuple[str, float]],
) -> dict[str, object]:
    return {
        "match_date": match_date,
        "match_id": match_id,
        "map_partition": map_partition,
        "round_num": round_num,
        "map_name": map_name,
        "lineup_id": lineup_id,
        "lineup_index": lineup_index,
        "clan_name": clan_name,
        "team": team,
        "scenario_type": scenario_type,
        "source_asset": source_asset,
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "numeric_feature_names": _json_dumps([name for name, _ in numeric_pairs]),
        "numeric_feature_vector": _json_dumps([float(value) for _, value in numeric_pairs]),
        "sparse_feature_keys": _json_dumps([name for name, _ in sparse_pairs]),
        "sparse_feature_values": _json_dumps([float(value) for _, value in sparse_pairs]),
        "embedding_input_text": f"{scenario_type}::{team}::{round_num}",
        "prototype_lookup_key": f"{scenario_type}::{match_id}::{map_partition}::{round_num}::{team}::{lineup_id}",
        "prototype_metadata": _json_dumps(
            {
                "match_id": match_id,
                "map_partition": map_partition,
                "round_num": round_num,
                "team": team,
                "scenario_type": scenario_type,
                "source_asset": source_asset,
            }
        ),
    }


def _build_round_scenario_features() -> pd.DataFrame:
    rows = [
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=1,
            map_name="mirage",
            lineup_id="lineup-ct",
            lineup_index=1,
            clan_name="Vertex",
            team="CT",
            scenario_type="economy",
            source_asset="economy_mart",
            numeric_pairs=[
                ("team_money", 24000.0),
                ("equipment_value", 26000.0),
                ("scenario_low_econ", 0.0),
                ("scenario_score_pressure", 0.0),
                ("scenario_rush", 0.0),
            ],
            sparse_pairs=[
                ("buy_composition=full_buy", 1.0),
                ("prior_transition=stable", 1.0),
                ("streak_state=neutral", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=2,
            map_name="mirage",
            lineup_id="lineup-t",
            lineup_index=2,
            clan_name="Nectar",
            team="T",
            scenario_type="economy",
            source_asset="economy_mart",
            numeric_pairs=[
                ("team_money", 14500.0),
                ("equipment_value", 18000.0),
                ("scenario_low_econ", 1.0),
                ("scenario_score_pressure", 1.0),
                ("scenario_rush", 1.0),
            ],
            sparse_pairs=[
                ("buy_composition=force", 1.0),
                ("prior_transition=loss_to_force", 1.0),
                ("streak_state=loss", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=3,
            map_name="mirage",
            lineup_id="lineup-ct",
            lineup_index=1,
            clan_name="Vertex",
            team="CT",
            scenario_type="economy",
            source_asset="economy_mart",
            numeric_pairs=[
                ("team_money", 12000.0),
                ("equipment_value", 15000.0),
                ("scenario_low_econ", 1.0),
                ("scenario_score_pressure", 1.0),
                ("scenario_rush", 0.0),
            ],
            sparse_pairs=[
                ("buy_composition=half_buy", 1.0),
                ("prior_transition=double_save", 1.0),
                ("streak_state=loss", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=4,
            map_name="mirage",
            lineup_id="lineup-t",
            lineup_index=2,
            clan_name="Nectar",
            team="T",
            scenario_type="economy",
            source_asset="economy_mart",
            numeric_pairs=[
                ("team_money", 26000.0),
                ("equipment_value", 29000.0),
                ("scenario_low_econ", 0.0),
                ("scenario_score_pressure", 0.0),
                ("scenario_rush", 0.0),
            ],
            sparse_pairs=[
                ("buy_composition=full_buy", 1.0),
                ("prior_transition=stable", 1.0),
                ("streak_state=win", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=5,
            map_name="mirage",
            lineup_id="lineup-ct",
            lineup_index=1,
            clan_name="Vertex",
            team="CT",
            scenario_type="tempo",
            source_asset="tempo_decision_mart",
            numeric_pairs=[
                ("freeze_end_to_site_commit_seconds", 18.0),
                ("first_contact_seconds", 6.0),
                ("score_pressure_delta", 0.0),
                ("scenario_rush", 0.0),
                ("scenario_opening_duel_loss_ct", 1.0),
                ("scenario_score_pressure", 0.0),
                ("t_disadvantage_minus_1", 0.0),
                ("t_disadvantage_minus_2", 0.0),
                ("t_disadvantage_minus_3_or_worse", 0.0),
            ],
            sparse_pairs=[
                ("commit_after_opening_loss=rotate", 1.0),
                ("disadvantage_response=fight", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=6,
            map_name="mirage",
            lineup_id="lineup-t",
            lineup_index=2,
            clan_name="Nectar",
            team="T",
            scenario_type="tempo",
            source_asset="tempo_decision_mart",
            numeric_pairs=[
                ("freeze_end_to_site_commit_seconds", 12.5),
                ("first_contact_seconds", 5.5),
                ("score_pressure_delta", -6.0),
                ("scenario_rush", 1.0),
                ("scenario_opening_duel_loss_ct", 0.0),
                ("scenario_score_pressure", 1.0),
                ("t_disadvantage_minus_1", 1.0),
                ("t_disadvantage_minus_2", 0.0),
                ("t_disadvantage_minus_3_or_worse", 0.0),
            ],
            sparse_pairs=[
                ("commit_after_opening_loss=re_hit", 1.0),
                ("disadvantage_response=group", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=7,
            map_name="mirage",
            lineup_id="lineup-t",
            lineup_index=2,
            clan_name="Nectar",
            team="T",
            scenario_type="tempo",
            source_asset="tempo_decision_mart",
            numeric_pairs=[
                ("freeze_end_to_site_commit_seconds", 24.0),
                ("first_contact_seconds", 8.0),
                ("score_pressure_delta", -2.0),
                ("scenario_rush", 0.0),
                ("scenario_opening_duel_loss_ct", 0.0),
                ("scenario_score_pressure", 0.0),
                ("t_disadvantage_minus_1", 0.0),
                ("t_disadvantage_minus_2", 1.0),
                ("t_disadvantage_minus_3_or_worse", 0.0),
            ],
            sparse_pairs=[
                ("commit_after_opening_loss=hold", 1.0),
                ("disadvantage_response=split", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=8,
            map_name="mirage",
            lineup_id="lineup-ct",
            lineup_index=1,
            clan_name="Vertex",
            team="CT",
            scenario_type="tempo",
            source_asset="tempo_decision_mart",
            numeric_pairs=[
                ("freeze_end_to_site_commit_seconds", 16.0),
                ("first_contact_seconds", 4.0),
                ("score_pressure_delta", 3.0),
                ("scenario_rush", 1.0),
                ("scenario_opening_duel_loss_ct", 0.0),
                ("scenario_score_pressure", 0.0),
                ("t_disadvantage_minus_1", 0.0),
                ("t_disadvantage_minus_2", 0.0),
                ("t_disadvantage_minus_3_or_worse", 1.0),
            ],
            sparse_pairs=[
                ("commit_after_opening_loss=stack", 1.0),
                ("disadvantage_response=gamble", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=9,
            map_name="mirage",
            lineup_id="lineup-t",
            lineup_index=2,
            clan_name="Nectar",
            team="T",
            scenario_type="utility",
            source_asset="utility_mart",
            numeric_pairs=[
                ("utility_rows", 2.0),
                ("mean_site_target_density", 1.5),
                ("mean_smoke_share_vs_field", 0.7),
                ("count_smoke", 1.0),
                ("count_flash", 1.0),
            ],
            sparse_pairs=[
                ("utility::smoke::approach_a::site_a::opening::site_a::exec", 1.8),
                ("utility::flash::approach_a::site_a::opening::site_a::support", 1.2),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=10,
            map_name="mirage",
            lineup_id="lineup-ct",
            lineup_index=1,
            clan_name="Vertex",
            team="CT",
            scenario_type="utility",
            source_asset="utility_mart",
            numeric_pairs=[
                ("utility_rows", 1.0),
                ("mean_site_target_density", 1.1),
                ("mean_smoke_share_vs_field", 0.3),
                ("count_smoke", 1.0),
                ("count_flash", 0.0),
            ],
            sparse_pairs=[
                ("utility::smoke::site_a::approach_a::freeze_end::approach_a::pop", 1.1),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=11,
            map_name="mirage",
            lineup_id="lineup-t",
            lineup_index=2,
            clan_name="Nectar",
            team="T",
            scenario_type="utility",
            source_asset="utility_mart",
            numeric_pairs=[
                ("utility_rows", 3.0),
                ("mean_site_target_density", 1.9),
                ("mean_smoke_share_vs_field", 0.8),
                ("count_smoke", 2.0),
                ("count_flash", 1.0),
            ],
            sparse_pairs=[
                ("utility::smoke::mid::window::opening::site_b::exec", 2.0),
                ("utility::flash::mid::catwalk::opening::site_b::support", 1.0),
                ("utility::molotov::apps::bench::opening::site_b::clear", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=12,
            map_name="mirage",
            lineup_id="lineup-ct",
            lineup_index=1,
            clan_name="Vertex",
            team="CT",
            scenario_type="utility",
            source_asset="utility_mart",
            numeric_pairs=[
                ("utility_rows", 2.0),
                ("mean_site_target_density", 1.0),
                ("mean_smoke_share_vs_field", 0.2),
                ("count_smoke", 0.0),
                ("count_flash", 1.0),
            ],
            sparse_pairs=[
                ("utility::flash::site_b::market::retake::site_b::pop", 1.0),
                ("utility::he::site_b::default::retake::site_b::damage", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=13,
            map_name="mirage",
            lineup_id="lineup-ct",
            lineup_index=1,
            clan_name="Vertex",
            team="CT",
            scenario_type="postplant",
            source_asset="postplant_mart",
            numeric_pairs=[
                ("scenario_retake", 1.0),
                ("ct_reentry_seconds", 9.5),
                ("postplant_utility_count", 2.0),
                ("economy_disadvantage_flag", 0.0),
                ("alive_disadvantage_minus_1", 1.0),
                ("alive_disadvantage_minus_2", 0.0),
                ("alive_disadvantage_minus_3_or_worse", 0.0),
            ],
            sparse_pairs=[
                ("planted_site=site_b", 1.0),
                ("retake_path=rotation", 1.0),
                ("retake_decision=go", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=14,
            map_name="mirage",
            lineup_id="lineup-ct",
            lineup_index=1,
            clan_name="Vertex",
            team="CT",
            scenario_type="postplant",
            source_asset="postplant_mart",
            numeric_pairs=[
                ("scenario_retake", 1.0),
                ("ct_reentry_seconds", 12.0),
                ("postplant_utility_count", 1.0),
                ("economy_disadvantage_flag", 1.0),
                ("alive_disadvantage_minus_1", 0.0),
                ("alive_disadvantage_minus_2", 1.0),
                ("alive_disadvantage_minus_3_or_worse", 0.0),
            ],
            sparse_pairs=[
                ("planted_site=site_a", 1.0),
                ("retake_path=connector", 1.0),
                ("retake_decision=save", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=15,
            map_name="mirage",
            lineup_id="lineup-t",
            lineup_index=2,
            clan_name="Nectar",
            team="T",
            scenario_type="postplant",
            source_asset="postplant_mart",
            numeric_pairs=[
                ("scenario_retake", 0.0),
                ("ct_reentry_seconds", 0.0),
                ("postplant_utility_count", 3.0),
                ("economy_disadvantage_flag", 0.0),
                ("alive_disadvantage_minus_1", 0.0),
                ("alive_disadvantage_minus_2", 0.0),
                ("alive_disadvantage_minus_3_or_worse", 0.0),
            ],
            sparse_pairs=[
                ("planted_site=site_b", 1.0),
                ("retake_path=hold", 1.0),
                ("retake_decision=anchor", 1.0),
            ],
        ),
        _scenario_row(
            match_date="2026-04-15",
            match_id="m1",
            map_partition="m1-map1",
            round_num=16,
            map_name="mirage",
            lineup_id="lineup-t",
            lineup_index=2,
            clan_name="Nectar",
            team="T",
            scenario_type="postplant",
            source_asset="postplant_mart",
            numeric_pairs=[
                ("scenario_retake", 0.0),
                ("ct_reentry_seconds", 0.0),
                ("postplant_utility_count", 2.0),
                ("economy_disadvantage_flag", 1.0),
                ("alive_disadvantage_minus_1", 1.0),
                ("alive_disadvantage_minus_2", 0.0),
                ("alive_disadvantage_minus_3_or_worse", 0.0),
            ],
            sparse_pairs=[
                ("planted_site=site_a", 1.0),
                ("retake_path=stall", 1.0),
                ("retake_decision=delay", 1.0),
            ],
        ),
    ]
    return pd.DataFrame(rows)


class _FeatureOnlySource:
    def __init__(self, frame: pd.DataFrame) -> None:
        self._frame = frame
        self.requested_tables: list[str] = []

    def read_table(self, table_name: str, partition_filter: PartitionFilter) -> pd.DataFrame:
        self.requested_tables.append(table_name)
        if table_name != "round_scenario_features":
            raise ExtractionError(f"Unexpected source table request: {table_name}")
        return partition_filter.apply_to_frame(self._frame)


def test_scenario_model_outputs_materialize_expected_contracts_and_artifacts(tmp_path: Path) -> None:
    round_scenario_features = _build_round_scenario_features()

    embeddings, memberships, motif_weights, prototype_distances, registry = build_scenario_model_outputs(
        round_scenario_features,
        artifact_dir=tmp_path / "artifacts",
    )

    assert list(embeddings.columns) == ROUND_SCENARIO_EMBEDDING_COLUMNS
    assert list(memberships.columns) == SCENARIO_CLUSTER_MEMBERSHIP_COLUMNS
    assert list(motif_weights.columns) == UTILITY_MOTIF_WEIGHT_COLUMNS
    assert list(prototype_distances.columns) == SCENARIO_PROTOTYPE_DISTANCE_COLUMNS
    assert list(registry.columns) == SCENARIO_MODEL_REGISTRY_COLUMNS

    assert set(embeddings["scenario_type"]) == {"economy", "tempo", "utility", "postplant"}
    assert set(registry["artifact_key"]) == {"economy", "tempo", "utility", "postplant_ct", "postplant_t"}
    assert set(registry["scenario_type"]) == {"economy", "tempo", "utility", "postplant"}

    utility_registry = registry.loc[registry["artifact_key"] == "utility"].iloc[0]
    utility_artifact = json.loads(Path(utility_registry["metadata_path"]).read_text(encoding="utf-8"))
    assert utility_artifact["motif_labels"]
    assert any("utility::" in feature for feature in utility_artifact["motif_definitions"][0])

    membership_row = memberships.loc[memberships["scenario_type"] == "economy"].iloc[0]
    cluster_labels = json.loads(membership_row["cluster_labels"])
    soft_membership = json.loads(membership_row["soft_membership"])
    assert membership_row["primary_cluster_label"] in cluster_labels
    assert len(cluster_labels) == len(soft_membership)

    prototype_row = prototype_distances.loc[prototype_distances["scenario_type"] == "tempo"].iloc[0]
    prototype_keys = json.loads(prototype_row["prototype_lookup_keys"])
    prototype_values = json.loads(prototype_row["prototype_distances"])
    assert len(prototype_keys) == len(prototype_values)
    assert all(Path(path).is_file() for path in registry["artifact_path"])
    assert all(Path(path).is_file() for path in registry["metadata_path"])


def test_scenario_model_artifacts_support_deterministic_transform_inference(tmp_path: Path) -> None:
    round_scenario_features = _build_round_scenario_features()
    trained_outputs = build_scenario_model_outputs(round_scenario_features, artifact_dir=tmp_path / "artifacts")
    embeddings, memberships, motif_weights, prototype_distances, registry = trained_outputs

    inferred_embeddings, inferred_memberships, inferred_motif_weights, inferred_prototype_distances = (
        transform_round_scenario_features(round_scenario_features, registry)
    )

    pd.testing.assert_frame_equal(embeddings, inferred_embeddings)
    pd.testing.assert_frame_equal(memberships, inferred_memberships)
    pd.testing.assert_frame_equal(motif_weights, inferred_motif_weights)
    pd.testing.assert_frame_equal(prototype_distances, inferred_prototype_distances)


def test_scenario_model_runner_only_consumes_feature_dataset_and_persists_outputs(tmp_path: Path) -> None:
    round_scenario_features = _build_round_scenario_features()
    source = _FeatureOnlySource(round_scenario_features)
    output_dir = tmp_path / "output"
    runner = ScenarioModelRunner(
        feature_asset_source=source,
        writer=CsvAssetWriter(output_dir),
        artifact_dir=output_dir / "scenario_models",
    )

    result = runner.run(mode="incremental", partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15"]))

    assert source.requested_tables == ["round_scenario_features"]
    assert result.assets["round_scenario_embedding"].row_count == len(round_scenario_features)
    assert (output_dir / "round_scenario_embedding.csv").is_file()
    assert (output_dir / "scenario_cluster_membership.csv").is_file()
    assert (output_dir / "utility_motif_weights.csv").is_file()
    assert (output_dir / "scenario_prototype_distance.csv").is_file()
    assert (output_dir / "scenario_model_registry.csv").is_file()
    assert len(list((output_dir / "scenario_models").glob("*.joblib"))) == 5


def test_scenario_model_cli_runner_materializes_embedding_persistence(tmp_path: Path) -> None:
    round_scenario_features = _build_round_scenario_features()
    feature_dir = tmp_path / "features"
    output_dir = tmp_path / "output"
    feature_dir.mkdir()
    round_scenario_features.to_csv(feature_dir / "round_scenario_features.csv", index=False)

    exit_code = scenario_model_main(
        [
            "--feature-asset-dir",
            str(feature_dir),
            "--output-dir",
            str(output_dir),
            "--mode",
            "incremental",
            "--match-date",
            "2026-04-15",
        ]
    )

    assert exit_code == 0
    embedding_output = pd.read_csv(output_dir / "round_scenario_embedding.csv")
    registry_output = pd.read_csv(output_dir / "scenario_model_registry.csv")
    motif_output = pd.read_csv(output_dir / "utility_motif_weights.csv")
    assert set(embedding_output["scenario_type"]) == {"economy", "tempo", "utility", "postplant"}
    assert set(registry_output["artifact_key"]) == {"economy", "tempo", "utility", "postplant_ct", "postplant_t"}
    assert set(motif_output["scenario_type"]) == {"utility"}
