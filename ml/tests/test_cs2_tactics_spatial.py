from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.extraction import CsvAssetWriter, InMemoryExtractionSource, PartitionFilter  # noqa: E402
from cs2_tactics.spatial import (  # noqa: E402
    GRID_COLUMN_COUNT,
    SPATIAL_MART_COLUMNS,
    SPATIAL_OCCUPANCY_GRID_COLUMNS,
    SpatialExtractionRunner,
    build_spatial_assets,
)
from cs2_tactics.spatial_runner import main as spatial_main  # noqa: E402


def _lineup_id(prefix: str) -> str:
    return f"lineup-{prefix}"


def _build_spatial_sources() -> dict[str, pd.DataFrame]:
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
                "bomb_planted": False,
                "plant_tick": None,
                "bomb_site": None,
                "winning_side": "CT",
                "first_kill_tick": 5400,
                "first_kill_attacker_side": "CT",
                "first_kill_victim_side": "T",
            },
            {
                "match_date": "2026-04-16",
                "match_id": "m2",
                "map_partition": "m2-map1",
                "round_num": 1,
                "round_index": 1,
                "map_name": "inferno",
                "t_clan_name": "Nimbus",
                "ct_clan_name": "Mosaic",
                "t_score_start": 0,
                "ct_score_start": 0,
                "freeze_end_tick": 2000,
                "bomb_planted": False,
                "plant_tick": None,
                "bomb_site": None,
                "winning_side": "T",
                "first_kill_tick": 2400,
                "first_kill_attacker_side": "T",
                "first_kill_victim_side": "CT",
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
                "lineup_id": _lineup_id("vertex-ct"),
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
                "lineup_id": _lineup_id("nectar-t"),
                "player_tokens": "[]",
                "active_player_count": 5,
                "lineup_hash_version": "1.0.0",
            },
            {
                "match_date": "2026-04-16",
                "match_id": "m2",
                "map_partition": "m2-map1",
                "map_name": "inferno",
                "clan_name": "Mosaic",
                "team": "CT",
                "lineup_index": 1,
                "lineup_id": _lineup_id("mosaic-ct"),
                "player_tokens": "[]",
                "active_player_count": 5,
                "lineup_hash_version": "1.0.0",
            },
            {
                "match_date": "2026-04-16",
                "match_id": "m2",
                "map_partition": "m2-map1",
                "map_name": "inferno",
                "clan_name": "Nimbus",
                "team": "T",
                "lineup_index": 2,
                "lineup_id": _lineup_id("nimbus-t"),
                "player_tokens": "[]",
                "active_player_count": 5,
                "lineup_hash_version": "1.0.0",
            },
        ]
    )

    team_windows_rows: list[dict[str, object]] = []
    player_windows_rows: list[dict[str, object]] = []

    def add_team_window(
        *,
        match_date: str,
        match_id: str,
        map_partition: str,
        round_num: int,
        map_name: str,
        lineup_id: str,
        lineup_index_value: int,
        clan_name: str,
        team: str,
        window_name: str,
        alive_mean: float,
    ) -> None:
        team_windows_rows.append(
            {
                "match_date": match_date,
                "match_id": match_id,
                "map_partition": map_partition,
                "round_num": round_num,
                "map_name": map_name,
                "lineup_id": lineup_id,
                "lineup_index": lineup_index_value,
                "clan_name": clan_name,
                "team": team,
                "window_name": window_name,
                "anchor_source": "round_index",
                "state_source": "team_states",
                "anchor_tick": 0,
                "window_start_tick": 0,
                "window_end_tick": 100,
                "window_duration_ticks": 100,
                "context_bomb_site": None,
                "context_first_kill_attacker_side": None,
                "context_first_kill_victim_side": None,
                "sampled_ticks": 10,
                "alive_count_min": int(alive_mean),
                "alive_count_max": int(alive_mean),
                "alive_count_mean": alive_mean,
                "team_money_start": 20000,
                "team_money_end": 19800,
                "team_money_mean": 19900.0,
                "equipment_value_start": 25000,
                "equipment_value_end": 24800,
                "equipment_value_mean": 24900.0,
            }
        )

    def add_player_window(
        *,
        match_date: str,
        match_id: str,
        map_partition: str,
        round_num: int,
        map_name: str,
        lineup_id: str,
        lineup_index_value: int,
        clan_name: str,
        team: str,
        window_name: str,
        player_token: str,
        raw_place_name: str,
        map_semantic_bucket: str,
        occupancy_share: float = 1.0,
        alive_share: float = 1.0,
    ) -> None:
        player_windows_rows.append(
            {
                "match_date": match_date,
                "match_id": match_id,
                "map_partition": map_partition,
                "round_num": round_num,
                "map_name": map_name,
                "lineup_id": lineup_id,
                "lineup_index": lineup_index_value,
                "clan_name": clan_name,
                "team": team,
                "window_name": window_name,
                "anchor_source": "round_index",
                "state_source": "player_states",
                "anchor_tick": 0,
                "window_start_tick": 0,
                "window_end_tick": 100,
                "window_duration_ticks": 100,
                "player_token": player_token,
                "raw_place_name": raw_place_name,
                "map_semantic_bucket": map_semantic_bucket,
                "sampled_ticks": 10,
                "occupancy_ticks": int(occupancy_share * 10),
                "occupancy_share": occupancy_share,
                "alive_ticks": int(alive_share * 10),
                "alive_share": alive_share,
            }
        )

    for round_num, ct_enemy_alive, t_enemy_alive in ((1, 5.0, 5.0), (2, 4.0, 5.0)):
        for window_name, ct_alive, t_alive in (("freeze_end", 5.0, t_enemy_alive), ("opening_duel_response", 5.0, t_enemy_alive)):
            add_team_window(
                match_date="2026-04-15",
                match_id="m1",
                map_partition="m1-map1",
                round_num=round_num,
                map_name="mirage",
                lineup_id=_lineup_id("vertex-ct"),
                lineup_index_value=1,
                clan_name="Vertex",
                team="CT",
                window_name=window_name,
                alive_mean=ct_alive,
            )
            add_team_window(
                match_date="2026-04-15",
                match_id="m1",
                map_partition="m1-map1",
                round_num=round_num,
                map_name="mirage",
                lineup_id=_lineup_id("nectar-t"),
                lineup_index_value=2,
                clan_name="Nectar",
                team="T",
                window_name=window_name,
                alive_mean=ct_enemy_alive if window_name == "opening_duel_response" else 5.0,
            )

    add_team_window(
        match_date="2026-04-16",
        match_id="m2",
        map_partition="m2-map1",
        round_num=1,
        map_name="inferno",
        lineup_id=_lineup_id("mosaic-ct"),
        lineup_index_value=1,
        clan_name="Mosaic",
        team="CT",
        window_name="freeze_end",
        alive_mean=5.0,
    )
    add_team_window(
        match_date="2026-04-16",
        match_id="m2",
        map_partition="m2-map1",
        round_num=1,
        map_name="inferno",
        lineup_id=_lineup_id("nimbus-t"),
        lineup_index_value=2,
        clan_name="Nimbus",
        team="T",
        window_name="freeze_end",
        alive_mean=5.0,
    )

    ct_round1_freeze = [
        ("hltv:11", "A Site", "site_A"),
        ("hltv:12", "A Site", "site_A"),
        ("hltv:13", "B Site", "site_B"),
        ("hltv:14", "B Site", "site_B"),
        ("hltv:15", "Market", "rotation"),
    ]
    ct_round1_open = [
        ("hltv:11", "A Site", "site_A"),
        ("hltv:12", "A Site", "site_A"),
        ("hltv:13", "B Site", "site_B"),
        ("hltv:14", "B Site", "site_B"),
        ("hltv:15", "Top Mid", "mid"),
    ]
    ct_round2_freeze = [
        ("hltv:11", "A Site", "site_A"),
        ("hltv:12", "A Site", "site_A"),
        ("hltv:13", "B Site", "site_B"),
        ("hltv:14", "Market", "rotation"),
        ("hltv:15", "CT Spawn", "spawn"),
    ]
    ct_round2_open = [
        ("hltv:11", "A Main", "approach_A"),
        ("hltv:12", "A Main", "approach_A"),
        ("hltv:13", "B Site", "site_B"),
        ("hltv:14", "Top Mid", "mid"),
        ("hltv:15", "Market", "rotation"),
    ]

    for window_name, placements, round_num in (
        ("freeze_end", ct_round1_freeze, 1),
        ("opening_duel_response", ct_round1_open, 1),
        ("freeze_end", ct_round2_freeze, 2),
        ("opening_duel_response", ct_round2_open, 2),
    ):
        for player_token, raw_place_name, bucket in placements:
            add_player_window(
                match_date="2026-04-15",
                match_id="m1",
                map_partition="m1-map1",
                round_num=round_num,
                map_name="mirage",
                lineup_id=_lineup_id("vertex-ct"),
                lineup_index_value=1,
                clan_name="Vertex",
                team="CT",
                window_name=window_name,
                player_token=player_token,
                raw_place_name=raw_place_name,
                map_semantic_bucket=bucket,
            )

    for round_num in (1, 2):
        for window_name, placements in (
            ("freeze_end", [("hltv:1", "A Main", "approach_A")] * 5),
            ("opening_duel_response", [("hltv:1", "A Site", "site_A")] * 5),
        ):
            for index in range(5):
                player_token = f"hltv:{index + 1}"
                raw_place_name, bucket = placements[index][1], placements[index][2]
                add_player_window(
                    match_date="2026-04-15",
                    match_id="m1",
                    map_partition="m1-map1",
                    round_num=round_num,
                    map_name="mirage",
                    lineup_id=_lineup_id("nectar-t"),
                    lineup_index_value=2,
                    clan_name="Nectar",
                    team="T",
                    window_name=window_name,
                    player_token=player_token,
                    raw_place_name=raw_place_name,
                    map_semantic_bucket=bucket,
                )

    for index in range(5):
        add_player_window(
            match_date="2026-04-16",
            match_id="m2",
            map_partition="m2-map1",
            round_num=1,
            map_name="inferno",
            lineup_id=_lineup_id("mosaic-ct"),
            lineup_index_value=1,
            clan_name="Mosaic",
            team="CT",
            window_name="freeze_end",
            player_token=f"hltv:{31 + index}",
            raw_place_name="Market",
            map_semantic_bucket="rotation",
        )
        add_player_window(
            match_date="2026-04-16",
            match_id="m2",
            map_partition="m2-map1",
            round_num=1,
            map_name="inferno",
            lineup_id=_lineup_id("nimbus-t"),
            lineup_index_value=2,
            clan_name="Nimbus",
            team="T",
            window_name="freeze_end",
            player_token=f"hltv:{21 + index}",
            raw_place_name="Banana",
            map_semantic_bucket="approach_B",
        )

    return {
        "round_index": round_index,
        "lineup_index": lineup_index,
        "team_state_windows": pd.DataFrame(team_windows_rows),
        "player_state_windows": pd.DataFrame(player_windows_rows),
    }


def test_spatial_assets_materialize_expected_grid_and_mart_shapes() -> None:
    occupancy_grid, occupancy_report, spatial_mart, spatial_report = build_spatial_assets(_build_spatial_sources())

    assert list(occupancy_grid.columns) == SPATIAL_OCCUPANCY_GRID_COLUMNS
    assert list(spatial_mart.columns) == SPATIAL_MART_COLUMNS
    assert occupancy_report.row_count == len(occupancy_grid)
    assert spatial_report.row_count == len(spatial_mart)
    assert occupancy_grid["grid_row"].between(0, 6).all()
    assert occupancy_grid["grid_col"].between(0, GRID_COLUMN_COUNT - 1).all()
    assert "player_token" in occupancy_grid.columns
    assert occupancy_grid["phase_bucket"].isin({"freeze_end", "opening_duel_response"}).all()


def test_occupancy_grid_normalization_is_round_stable_and_map_specific() -> None:
    occupancy_grid, _, _, _ = build_spatial_assets(_build_spatial_sources())

    mirage_market = occupancy_grid.loc[
        (occupancy_grid["map_name"] == "mirage") & (occupancy_grid["grid_cell_label"] == "market")
    ]
    inferno_market = occupancy_grid.loc[
        (occupancy_grid["map_name"] == "inferno") & (occupancy_grid["grid_cell_label"] == "market")
    ]
    mirage_a_site = occupancy_grid.loc[
        (occupancy_grid["map_name"] == "mirage")
        & (occupancy_grid["grid_cell_label"] == "a site")
        & (occupancy_grid["team"] == "CT")
    ]

    assert mirage_a_site["grid_cell_id"].nunique() == 1
    assert mirage_a_site["grid_row"].nunique() == 1
    assert mirage_a_site["grid_col"].nunique() == 1
    assert mirage_market["grid_cell_id"].nunique() == 1
    assert inferno_market["grid_cell_id"].nunique() == 1
    assert mirage_market["grid_cell_id"].iloc[0] != inferno_market["grid_cell_id"].iloc[0]


def test_spatial_mart_derives_alive_conditioning_rotation_and_ct_push_metrics() -> None:
    _, _, spatial_mart, _ = build_spatial_assets(_build_spatial_sources())

    round1_site_a = spatial_mart.loc[
        (spatial_mart["match_id"] == "m1")
        & (spatial_mart["round_num"] == 1)
        & (spatial_mart["team"] == "CT")
        & (spatial_mart["phase_bucket"] == "freeze_end")
        & (spatial_mart["map_semantic_bucket"] == "site_A")
    ].iloc[0]
    round2_push = spatial_mart.loc[
        (spatial_mart["match_id"] == "m1")
        & (spatial_mart["round_num"] == 2)
        & (spatial_mart["team"] == "CT")
        & (spatial_mart["phase_bucket"] == "opening_duel_response")
        & (spatial_mart["map_semantic_bucket"] == "approach_A")
    ].iloc[0]
    round2_site_b = spatial_mart.loc[
        (spatial_mart["match_id"] == "m1")
        & (spatial_mart["round_num"] == 2)
        & (spatial_mart["team"] == "CT")
        & (spatial_mart["phase_bucket"] == "opening_duel_response")
        & (spatial_mart["map_semantic_bucket"] == "site_B")
    ].iloc[0]

    assert round1_site_a["alive_state_bucket"] == "enemy_alive_5"
    assert round2_push["alive_state_bucket"] == "enemy_alive_4"
    assert round2_push["rotation_bucket"] == "site_A_to_approach_A"
    assert round2_push["push_depth"] > round1_site_a["push_depth"]
    assert round2_push["multi_player_push_frequency"] > round1_site_a["multi_player_push_frequency"]
    assert round2_push["passive_hold_share"] < round1_site_a["passive_hold_share"]
    assert round1_site_a["ct_site_responsibility_share"] == 0.5
    assert round2_site_b["ct_site_responsibility_share"] == 1.0


def test_spatial_runner_materializes_incremental_outputs(tmp_path: Path) -> None:
    sources = _build_spatial_sources()
    base_asset_source = InMemoryExtractionSource(
        {
            "round_index": sources["round_index"],
            "lineup_index": sources["lineup_index"],
        }
    )
    window_asset_source = InMemoryExtractionSource(
        {
            "team_state_windows": sources["team_state_windows"],
            "player_state_windows": sources["player_state_windows"],
        }
    )
    output_dir = tmp_path / "output"
    runner = SpatialExtractionRunner(
        base_asset_source=base_asset_source,
        window_asset_source=window_asset_source,
        writer=CsvAssetWriter(output_dir),
    )

    result = runner.run(mode="incremental", partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15"]))

    assert result.assets["spatial_occupancy_grid"].row_count > 0
    assert result.assets["spatial_mart"].row_count > 0
    assert (output_dir / "spatial_occupancy_grid.csv").is_file()
    assert (output_dir / "spatial_mart.csv").is_file()


def test_spatial_cli_runner_reads_cached_assets_and_materializes_outputs(tmp_path: Path) -> None:
    sources = _build_spatial_sources()
    base_dir = tmp_path / "base"
    window_dir = tmp_path / "windows"
    output_dir = tmp_path / "output"
    base_dir.mkdir()
    window_dir.mkdir()

    sources["round_index"].to_csv(base_dir / "round_index.csv", index=False)
    sources["lineup_index"].to_csv(base_dir / "lineup_index.csv", index=False)
    sources["team_state_windows"].to_csv(window_dir / "team_state_windows.csv", index=False)
    sources["player_state_windows"].to_csv(window_dir / "player_state_windows.csv", index=False)

    exit_code = spatial_main(
        [
            "--base-asset-dir",
            str(base_dir),
            "--window-asset-dir",
            str(window_dir),
            "--output-dir",
            str(output_dir),
            "--mode",
            "incremental",
            "--match-date",
            "2026-04-15",
        ]
    )

    assert exit_code == 0
    occupancy_output = pd.read_csv(output_dir / "spatial_occupancy_grid.csv")
    spatial_output = pd.read_csv(output_dir / "spatial_mart.csv")
    assert set(occupancy_output["phase_bucket"]) == {"freeze_end", "opening_duel_response"}
    assert "player_token" in occupancy_output.columns
    assert "push_depth" in spatial_output.columns
