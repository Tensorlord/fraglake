from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.extraction import (  # noqa: E402
    CsvAssetWriter,
    InMemoryExtractionSource,
    PartitionFilter,
    build_lineup_index,
    build_round_index,
)
from cs2_tactics.state_window_runner import main as state_window_main  # noqa: E402
from cs2_tactics.state_windows import (  # noqa: E402
    PLAYER_STATE_WINDOW_COLUMNS,
    TEAM_STATE_WINDOW_COLUMNS,
    StateWindowExtractionRunner,
    build_state_window_assets,
    describe_state_window_dependencies,
)


def _build_state_window_sources() -> dict[str, pd.DataFrame]:
    match_metadata = pd.DataFrame(
        [
            {
                "match_id": "m1",
                "map_partition": "m1-map1",
                "match_date": "2026-04-15",
                "map_name": "mirage",
                "t_clan_name": "Nectar",
                "ct_clan_name": "Vertex",
            }
        ]
    )
    round_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "winning_side": "CT", "t_score_start": 0, "ct_score_start": 0},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "winning_side": "T", "t_score_start": 0, "ct_score_start": 1},
        ]
    )
    freeze_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "freeze_end_tick": 1000},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "freeze_end_tick": 5000},
        ]
    )
    bomb_plant_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "tick": 5536, "bomb_site": "Unknown", "bomb_plant_tick": None, "event_type": "plant_start"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "tick": 5600, "bomb_site": "B", "bomb_plant_tick": 5600, "event_type": "plant"},
        ]
    )
    bomb_defuses = pd.DataFrame(columns=["match_id", "map_partition", "round_num", "defuse_tick"])
    kill_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "kill_tick": 1300, "attacker_side": "CT", "victim_side": "CT"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "kill_tick": 1400, "attacker_side": "T", "victim_side": "CT"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "kill_tick": 5400, "attacker_side": "CT", "victim_side": "T"},
        ]
    )

    team_state_rows = []
    for team, clan_name, money_base, equipment_base in (("T", "Nectar", 18000, 24000), ("CT", "Vertex", 20000, 25000)):
        for round_num, ticks, alive_offset in (
            (1, [999, 1000, 1400, 3960, 3961], 0),
            (2, [4999, 5000, 5400, 5600, 8160, 8161], 1),
        ):
            for index, tick in enumerate(ticks):
                team_state_rows.append(
                    {
                        "match_id": "m1",
                        "map_partition": "m1-map1",
                        "round_num": round_num,
                        "tick": tick,
                        "clan_name": clan_name,
                        "team": team,
                        "alive_count": max(0, 5 - alive_offset - min(index, 2)),
                        "team_money": money_base - (index * 200),
                        "equipment_value": equipment_base - (index * 150),
                    }
                )

    player_state_rows = []
    t_players = [str(player_id) for player_id in range(1, 6)]
    ct_players = [str(player_id) for player_id in range(11, 16)]
    raw_places = {
        1: {1000: "A Main", 1400: "Top Mid", 3960: "A Site", 5000: "T Spawn", 5400: "B Main", 5600: "B Site", 8160: "Market"},
        11: {1000: "CT Spawn", 1400: "Window", 3960: "A Site", 5000: "B Site", 5400: "B Site", 5600: "Heaven", 8160: "Market"},
    }
    for team, clan_name, players, default_place in (
        ("T", "Nectar", t_players, "Top Mid"),
        ("CT", "Vertex", ct_players, "CT Spawn"),
    ):
        for round_num, ticks in ((1, [999, 1000, 1400, 3960, 3961]), (2, [4999, 5000, 5400, 5600, 8160, 8161])):
            for player_id in players:
                for tick in ticks:
                    player_state_rows.append(
                        {
                            "match_id": "m1",
                            "map_partition": "m1-map1",
                            "round_num": round_num,
                            "tick": tick,
                            "clan_name": clan_name,
                            "team": team,
                            "player_hltv_id": player_id,
                            "steam_id_64": "",
                            "player_last_place_name": raw_places.get(int(player_id), {}).get(tick, default_place),
                            "is_alive": tick not in {3961, 8161},
                            "is_active": True,
                        }
                    )

    base_tables = {
        "match_metadata": match_metadata,
        "round_events": round_events,
        "freeze_events": freeze_events,
        "bomb_plant_events": bomb_plant_events,
        "bomb_defuses": bomb_defuses,
        "kill_events": kill_events,
        "player_states": pd.DataFrame(player_state_rows),
    }
    round_index, _ = build_round_index(base_tables)
    lineup_index, _ = build_lineup_index(
        {
            "match_metadata": match_metadata,
            "player_states": pd.DataFrame(player_state_rows),
        }
    )

    return {
        "round_index": round_index,
        "lineup_index": lineup_index,
        "team_states": pd.DataFrame(team_state_rows),
        "player_states": pd.DataFrame(player_state_rows),
    }


def test_state_window_assets_materialize_expected_windows_and_shapes() -> None:
    team_windows, team_report, player_windows, player_report = build_state_window_assets(_build_state_window_sources())

    assert list(team_windows.columns) == TEAM_STATE_WINDOW_COLUMNS
    assert list(player_windows.columns) == PLAYER_STATE_WINDOW_COLUMNS
    assert set(team_windows["window_name"]) == {"freeze_end", "opening_duel_response", "postplant"}
    assert set(player_windows["window_name"]) == {"freeze_end", "opening_duel_response", "postplant"}
    assert set(team_windows["anchor_source"]) == {"round_index"}
    assert set(team_windows["state_source"]) == {"team_states"}
    assert set(player_windows["state_source"]) == {"player_states"}
    assert team_report.windows_materialized == 10
    assert player_report.windows_materialized == 50


def test_opening_duel_response_window_uses_first_non_team_kill_and_inclusive_bounds() -> None:
    sources = _build_state_window_sources()
    round_one = sources["round_index"].loc[sources["round_index"]["round_num"] == 1].iloc[0]
    team_windows, _, _, _ = build_state_window_assets(sources)

    assert int(round_one["first_kill_tick"]) == 1400
    assert pd.isna(round_one["plant_tick"])

    ct_opening = team_windows.loc[
        (team_windows["round_num"] == 1)
        & (team_windows["team"] == "CT")
        & (team_windows["window_name"] == "opening_duel_response")
    ].iloc[0]
    assert int(ct_opening["window_start_tick"]) == 1400
    assert int(ct_opening["window_end_tick"]) == 2680
    assert int(ct_opening["sampled_ticks"]) == 1
    assert int(ct_opening["team_money_start"]) == 19600
    assert int(ct_opening["team_money_end"]) == 19600
    assert ct_opening["context_first_kill_victim_side"] == "CT"


def test_postplant_windows_only_materialize_for_bomb_planted_rounds() -> None:
    team_windows, _, player_windows, _ = build_state_window_assets(_build_state_window_sources())

    assert team_windows.loc[team_windows["window_name"] == "postplant", "round_num"].tolist() == [2, 2]
    assert sorted(player_windows.loc[player_windows["window_name"] == "postplant", "round_num"].unique().tolist()) == [2]
    assert set(team_windows.loc[team_windows["window_name"] == "postplant", "context_bomb_site"]) == {"B"}


def test_dependency_guide_explains_cached_round_anchors_and_raw_state_scans() -> None:
    dependencies = {dependency.window_name: dependency for dependency in describe_state_window_dependencies()}

    assert dependencies["freeze_end"].anchor_source == "round_index.freeze_end_tick"
    assert dependencies["opening_duel_response"].anchor_source == "round_index.first_kill_tick"
    assert dependencies["postplant"].anchor_source == "round_index.plant_tick"
    assert dependencies["postplant"].raw_state_tables == ("team_states", "player_states")


def test_state_window_runner_materializes_incremental_outputs_from_cached_assets_and_raw_states(tmp_path: Path) -> None:
    sources = _build_state_window_sources()
    base_asset_source = InMemoryExtractionSource(
        {
            "round_index": sources["round_index"],
            "lineup_index": sources["lineup_index"],
        }
    )
    raw_state_source = InMemoryExtractionSource(
        {
            "team_states": sources["team_states"],
            "player_states": sources["player_states"],
        }
    )
    output_dir = tmp_path / "output"
    runner = StateWindowExtractionRunner(
        base_asset_source=base_asset_source,
        raw_state_source=raw_state_source,
        writer=CsvAssetWriter(output_dir),
    )

    result = runner.run(mode="incremental", partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15"]))

    assert result.assets["team_state_windows"].row_count == 10
    assert result.assets["player_state_windows"].row_count > 0
    assert (output_dir / "team_state_windows.csv").is_file()
    assert (output_dir / "player_state_windows.csv").is_file()


def test_state_window_cli_runner_reads_cached_assets_and_raw_state_tables(tmp_path: Path) -> None:
    sources = _build_state_window_sources()
    base_dir = tmp_path / "base"
    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "output"
    base_dir.mkdir()
    raw_dir.mkdir()

    sources["round_index"].to_csv(base_dir / "round_index.csv", index=False)
    sources["lineup_index"].to_csv(base_dir / "lineup_index.csv", index=False)
    sources["team_states"].to_csv(raw_dir / "team_states.csv", index=False)
    sources["player_states"].to_csv(raw_dir / "player_states.csv", index=False)

    exit_code = state_window_main(
        [
            "--base-asset-dir",
            str(base_dir),
            "--state-source-dir",
            str(raw_dir),
            "--output-dir",
            str(output_dir),
            "--mode",
            "incremental",
            "--match-date",
            "2026-04-15",
        ]
    )

    assert exit_code == 0
    team_output = pd.read_csv(output_dir / "team_state_windows.csv")
    player_output = pd.read_csv(output_dir / "player_state_windows.csv")
    assert set(team_output["window_name"]) == {"freeze_end", "opening_duel_response", "postplant"}
    assert set(player_output["window_name"]) == {"freeze_end", "opening_duel_response", "postplant"}
