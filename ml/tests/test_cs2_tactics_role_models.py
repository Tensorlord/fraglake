from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.extraction import CsvAssetWriter, InMemoryExtractionSource, PartitionFilter  # noqa: E402
from cs2_tactics.role_model_runner import main as role_model_main  # noqa: E402
from cs2_tactics.semantic_contract import TACTICS_CONTRACT_VERSION  # noqa: E402
from cs2_tactics.spatial_models import (  # noqa: E402
    PLAYER_ROLE_PROFILE_COLUMNS,
    SPATIAL_EMBEDDING_COLUMNS,
    SpatialModelRunner,
    build_spatial_role_outputs,
)


def _feature_row(
    *,
    match_id: str,
    map_partition: str,
    map_name: str,
    lineup_id: str,
    lineup_index: int,
    clan_name: str,
    team: str,
    player_token: str,
    prototype_lookup_key: str,
    occupancy_pairs: list[tuple[str, float]],
) -> dict[str, object]:
    return {
        "match_date": "2026-04-15",
        "match_id": match_id,
        "map_partition": map_partition,
        "map_name": map_name,
        "lineup_id": lineup_id,
        "lineup_index": lineup_index,
        "clan_name": clan_name,
        "team": team,
        "player_token": player_token,
        "feature_contract_version": TACTICS_CONTRACT_VERSION,
        "rounds_played": 12,
        "occupancy_feature_keys": json.dumps([key for key, _ in occupancy_pairs]),
        "occupancy_vector": json.dumps([value for _, value in occupancy_pairs]),
        "embedding_input_text": f"role::{map_name}::{player_token}",
        "prototype_lookup_key": prototype_lookup_key,
    }


def _build_role_feature_table() -> pd.DataFrame:
    return pd.DataFrame(
        [
            _feature_row(
                match_id="m1",
                map_partition="m1-mirage",
                map_name="mirage",
                lineup_id="lineup-vertex-ct-a",
                lineup_index=1,
                clan_name="Vertex",
                team="CT",
                player_token="hltv:shared",
                prototype_lookup_key="role::m1::mirage::shared",
                occupancy_pairs=[
                    ("occupancy::opening_duel_response::enemy_alive_5::mirage:site_A:aaa111", 0.42),
                    ("occupancy::opening_duel_response::enemy_alive_5::mirage:approach_A:aaa112", 0.31),
                    ("occupancy::freeze_end::enemy_alive_5::mirage:mid:aaa113", 0.17),
                    ("occupancy::freeze_end::enemy_alive_5::mirage:rotation:aaa114", 0.10),
                ],
            ),
            _feature_row(
                match_id="m1",
                map_partition="m1-mirage",
                map_name="mirage",
                lineup_id="lineup-vertex-ct-a",
                lineup_index=1,
                clan_name="Vertex",
                team="CT",
                player_token="hltv:11",
                prototype_lookup_key="role::m1::mirage::11",
                occupancy_pairs=[
                    ("occupancy::opening_duel_response::enemy_alive_5::mirage:site_A:bbb111", 0.35),
                    ("occupancy::opening_duel_response::enemy_alive_4::mirage:approach_A:bbb112", 0.28),
                    ("occupancy::freeze_end::enemy_alive_5::mirage:mid:bbb113", 0.22),
                    ("occupancy::freeze_end::enemy_alive_5::mirage:spawn:bbb114", 0.15),
                ],
            ),
            _feature_row(
                match_id="m2",
                map_partition="m2-mirage",
                map_name="mirage",
                lineup_id="lineup-nectar-ct-b",
                lineup_index=2,
                clan_name="Nectar",
                team="CT",
                player_token="hltv:22",
                prototype_lookup_key="role::m2::mirage::22",
                occupancy_pairs=[
                    ("occupancy::freeze_end::enemy_alive_5::mirage:site_B:ccc111", 0.39),
                    ("occupancy::freeze_end::enemy_alive_5::mirage:rotation:ccc112", 0.25),
                    ("occupancy::freeze_end::enemy_alive_4::mirage:spawn:ccc113", 0.21),
                    ("occupancy::opening_duel_response::enemy_alive_5::mirage:site_B:ccc114", 0.15),
                ],
            ),
            _feature_row(
                match_id="m2",
                map_partition="m2-mirage",
                map_name="mirage",
                lineup_id="lineup-nectar-ct-b",
                lineup_index=2,
                clan_name="Nectar",
                team="CT",
                player_token="hltv:33",
                prototype_lookup_key="role::m2::mirage::33",
                occupancy_pairs=[
                    ("occupancy::freeze_end::enemy_alive_5::mirage:site_B:ddd111", 0.32),
                    ("occupancy::freeze_end::enemy_alive_5::mirage:rotation:ddd112", 0.27),
                    ("occupancy::freeze_end::enemy_alive_5::mirage:spawn:ddd113", 0.24),
                    ("occupancy::opening_duel_response::enemy_alive_4::mirage:mid:ddd114", 0.17),
                ],
            ),
            _feature_row(
                match_id="m3",
                map_partition="m3-inferno",
                map_name="inferno",
                lineup_id="lineup-vertex-t",
                lineup_index=3,
                clan_name="Vertex",
                team="T",
                player_token="hltv:shared",
                prototype_lookup_key="role::m3::inferno::shared",
                occupancy_pairs=[
                    ("occupancy::opening_duel_response::enemy_alive_5::inferno:mid:eee111", 0.37),
                    ("occupancy::opening_duel_response::enemy_alive_5::inferno:approach_B:eee112", 0.29),
                    ("occupancy::freeze_end::enemy_alive_5::inferno:site_B:eee113", 0.19),
                    ("occupancy::freeze_end::enemy_alive_5::inferno:rotation:eee114", 0.15),
                ],
            ),
            _feature_row(
                match_id="m3",
                map_partition="m3-inferno",
                map_name="inferno",
                lineup_id="lineup-vertex-t",
                lineup_index=3,
                clan_name="Vertex",
                team="T",
                player_token="hltv:44",
                prototype_lookup_key="role::m3::inferno::44",
                occupancy_pairs=[
                    ("occupancy::opening_duel_response::enemy_alive_5::inferno:site_A:fff111", 0.28),
                    ("occupancy::opening_duel_response::enemy_alive_5::inferno:approach_A:fff112", 0.25),
                    ("occupancy::freeze_end::enemy_alive_5::inferno:mid:fff113", 0.24),
                    ("occupancy::freeze_end::enemy_alive_5::inferno:spawn:fff114", 0.23),
                ],
            ),
        ]
    )


def test_spatial_role_models_materialize_embedding_contract_and_soft_profiles() -> None:
    spatial_embedding, embedding_report, role_profile, profile_report = build_spatial_role_outputs(
        {"player_role_features": _build_role_feature_table()}
    )

    assert list(spatial_embedding.columns) == SPATIAL_EMBEDDING_COLUMNS
    assert list(role_profile.columns) == PLAYER_ROLE_PROFILE_COLUMNS
    assert embedding_report.row_count == len(spatial_embedding)
    assert profile_report.row_count == len(role_profile)
    assert len(spatial_embedding) == len(role_profile) == 6

    embedding_row = spatial_embedding.iloc[0]
    role_row = role_profile.iloc[0]
    embedding = json.loads(embedding_row["spatial_embedding"])
    explained = json.loads(embedding_row["explained_variance_ratio"])
    cluster_labels = json.loads(role_row["role_cluster_labels"])
    memberships = json.loads(role_row["soft_role_membership"])
    distances = json.loads(role_row["role_cluster_distances"])
    tag_summary = json.loads(role_row["role_tag_summary"])

    assert len(embedding) == 6
    assert len(explained) == 6
    assert embedding_row["embedding_scope_key"].endswith("::full_map")
    assert len(cluster_labels) == len(memberships) == len(distances)
    assert abs(sum(memberships) - 1.0) < 1e-6
    assert role_row["primary_role_cluster"] in cluster_labels
    assert role_row["primary_role_tag"]
    assert "primary" in tag_summary
    assert role_row["site_a_responsibility"] >= 0.0
    assert role_row["aggression_score"] >= 0.0
    assert role_profile["secondary_role_cluster"].ne("").any()


def test_spatial_role_models_preserve_per_map_keys_for_shared_players() -> None:
    spatial_embedding, _, role_profile, _ = build_spatial_role_outputs({"player_role_features": _build_role_feature_table()})

    shared_embedding_rows = spatial_embedding.loc[spatial_embedding["player_id"] == "hltv:shared"].copy()
    shared_profile_rows = role_profile.loc[role_profile["player_id"] == "hltv:shared"].copy()

    assert set(shared_embedding_rows["map_name"]) == {"inferno", "mirage"}
    assert set(shared_profile_rows["map_partition"]) == {"m1-mirage", "m3-inferno"}
    assert shared_embedding_rows["embedding_scope_key"].nunique() == 2
    assert shared_profile_rows["lineup_id"].nunique() == 2


def test_spatial_model_runner_materializes_incremental_outputs(tmp_path: Path) -> None:
    feature_source = InMemoryExtractionSource({"player_role_features": _build_role_feature_table()})
    output_dir = tmp_path / "output"
    runner = SpatialModelRunner(feature_asset_source=feature_source, writer=CsvAssetWriter(output_dir))

    result = runner.run(mode="incremental", partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15"]))

    assert result.assets["spatial_embedding"].row_count == 6
    assert result.assets["player_role_profile"].row_count == 6
    assert (output_dir / "spatial_embedding.csv").is_file()
    assert (output_dir / "player_role_profile.csv").is_file()


def test_role_model_cli_runner_reads_feature_assets_and_writes_outputs(tmp_path: Path) -> None:
    feature_dir = tmp_path / "features"
    output_dir = tmp_path / "output"
    feature_dir.mkdir()
    _build_role_feature_table().to_csv(feature_dir / "player_role_features.csv", index=False)

    exit_code = role_model_main(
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
    embedding_output = pd.read_csv(output_dir / "spatial_embedding.csv")
    profile_output = pd.read_csv(output_dir / "player_role_profile.csv")
    assert "embedding_scope_key" in embedding_output.columns
    assert "soft_role_membership" in profile_output.columns
    assert profile_output["primary_role_tag"].astype(str).str.len().gt(0).all()
