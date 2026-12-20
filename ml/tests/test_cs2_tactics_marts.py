from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.mart_runner import main as mart_main  # noqa: E402
from cs2_tactics.marts import TacticsMartRunner, build_tactics_marts  # noqa: E402
from cs2_tactics.extraction import CsvAssetWriter, InMemoryExtractionSource, PartitionFilter  # noqa: E402
from cs2_tactics.semantic_contract import TACTICS_CONTRACT  # noqa: E402


def _player_rows(
    *,
    match_id: str,
    map_partition: str,
    round_num: int,
    clan_name: str,
    team: str,
    players: list[str],
    tick: int,
    place_name: str,
) -> list[dict[str, object]]:
    rows = []
    for player in players:
        rows.append(
            {
                "match_id": match_id,
                "map_partition": map_partition,
                "round_num": round_num,
                "clan_name": clan_name,
                "team": team,
                "player_hltv_id": player,
                "steam_id_64": "",
                "tick": tick,
                "player_last_place_name": place_name,
                "is_active": True,
            }
        )
    return rows


def _build_source_tables() -> dict[str, pd.DataFrame]:
    match_metadata = pd.DataFrame(
        [
            {
                "match_id": "m1",
                "map_partition": "m1-map1",
                "match_date": "2026-04-15",
                "map_name": "mirage",
                "t_clan_name": "Nectar",
                "ct_clan_name": "Vertex",
            },
            {
                "match_id": "m2",
                "map_partition": "m2-map1",
                "match_date": "2026-04-16",
                "map_name": "inferno",
                "t_clan_name": "Nimbus",
                "ct_clan_name": "Mosaic",
            },
        ]
    )
    round_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "winning_side": "CT", "t_score_start": 0, "ct_score_start": 0},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "winning_side": "CT", "t_score_start": 0, "ct_score_start": 1},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "winning_side": "T", "t_score_start": 1, "ct_score_start": 1},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "winning_side": "CT", "t_score_start": 3, "ct_score_start": 8},
        ]
    )
    freeze_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "freeze_end_tick": 10},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "freeze_end_tick": 40},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "freeze_end_tick": 140},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "freeze_end_tick": 100},
        ]
    )
    bomb_plant_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "tick": 66, "bomb_site": "Unknown", "bomb_plant_tick": None, "event_type": "plant_start"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "tick": 70, "bomb_site": "A", "bomb_plant_tick": 70, "event_type": "plant"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "tick": 166, "bomb_site": "Unknown", "bomb_plant_tick": None, "event_type": "plant_start"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "tick": 170, "bomb_site": "B", "bomb_plant_tick": 170, "event_type": "plant"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "tick": 112, "bomb_site": "Unknown", "bomb_plant_tick": None, "event_type": "plant_start"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "tick": 118, "bomb_site": "Unknown", "bomb_plant_tick": None, "event_type": "plant_aborted"},
        ]
    )
    bomb_defuses = pd.DataFrame(
        [{"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "defuse_tick": 100}]
    )
    kill_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "kill_tick": 20, "attacker_side": "CT", "victim_side": "T"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "kill_tick": 45, "attacker_side": "T", "victim_side": "CT"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "kill_tick": 95, "attacker_side": "CT", "victim_side": "T"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "kill_tick": 150, "attacker_side": "CT", "victim_side": "T"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "kill_tick": 110, "attacker_side": "CT", "victim_side": "T"},
        ]
    )

    nectar = ["1", "2", "3", "4", "5"]
    vertex = ["11", "12", "13", "14", "15"]
    nimbus = ["21", "22", "23", "24", "25"]
    mosaic = ["31", "32", "33", "34", "35"]

    player_states = []
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=1, clan_name="Nectar", team="T", players=nectar, tick=10, place_name="T Spawn"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=1, clan_name="Vertex", team="CT", players=vertex, tick=10, place_name="A Site"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Nectar", team="T", players=nectar, tick=40, place_name="T Spawn"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=vertex, tick=40, place_name="B Site"))
    for tick, player in zip((48, 50, 52, 55), nectar[:4]):
        player_states.extend(
            _player_rows(
                match_id="m1",
                map_partition="m1-map1",
                round_num=2,
                clan_name="Nectar",
                team="T",
                players=[player],
                tick=tick,
                place_name="A Site",
            )
        )
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=vertex[:3], tick=60, place_name="A Main"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=vertex[3:], tick=60, place_name="Mid"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=["11"], tick=75, place_name="A Main"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=["11"], tick=82, place_name="A Site"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=3, clan_name="Nectar", team="T", players=nectar, tick=140, place_name="B Main"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=3, clan_name="Vertex", team="CT", players=vertex, tick=140, place_name="CT Spawn"))
    player_states.extend(_player_rows(match_id="m2", map_partition="m2-map1", round_num=1, clan_name="Nimbus", team="T", players=nimbus, tick=100, place_name="T Spawn"))
    player_states.extend(_player_rows(match_id="m2", map_partition="m2-map1", round_num=1, clan_name="Mosaic", team="CT", players=mosaic, tick=100, place_name="A Site"))

    team_states = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "team": "T", "clan_name": "Nectar", "tick": 10, "team_money": 13000, "equipment_value": 15000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "team": "CT", "clan_name": "Vertex", "tick": 10, "team_money": 20000, "equipment_value": 24000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 40, "team_money": 15000, "equipment_value": 18000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "CT", "clan_name": "Vertex", "tick": 40, "team_money": 12000, "equipment_value": 14000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 46, "team_money": 15000, "equipment_value": 18000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "CT", "clan_name": "Vertex", "tick": 46, "team_money": 12000, "equipment_value": 14000, "alive_players": 4},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 72, "team_money": 15000, "equipment_value": 18000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "CT", "clan_name": "Vertex", "tick": 72, "team_money": 12000, "equipment_value": 14000, "alive_players": 4},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "T", "clan_name": "Nectar", "tick": 140, "team_money": 26000, "equipment_value": 30000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "tick": 140, "team_money": 11000, "equipment_value": 12000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "T", "clan_name": "Nectar", "tick": 172, "team_money": 26000, "equipment_value": 30000, "alive_players": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "tick": 172, "team_money": 11000, "equipment_value": 12000, "alive_players": 5},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "T", "clan_name": "Nimbus", "tick": 100, "team_money": 21000, "equipment_value": 24000, "alive_players": 5},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "CT", "clan_name": "Mosaic", "tick": 100, "team_money": 25000, "equipment_value": 28000, "alive_players": 5},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "T", "clan_name": "Nimbus", "tick": 110, "team_money": 21000, "equipment_value": 24000, "alive_players": 4},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "CT", "clan_name": "Mosaic", "tick": 110, "team_money": 25000, "equipment_value": 28000, "alive_players": 5},
        ]
    )
    economy_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "item_category": "rifle"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "item_category": "rifle"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "item_category": "utility"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "item_category": "utility"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "item_category": "utility"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "item_category": "pistol"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "item_category": "pistol"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "item_category": "pistol"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "item_category": "pistol"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "item_category": "pistol"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "T", "clan_name": "Nimbus", "item_category": "rifle"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "T", "clan_name": "Nimbus", "item_category": "rifle"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "T", "clan_name": "Nimbus", "item_category": "utility"},
        ]
    )
    grenade_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 52, "grenade_type": "smoke", "throw_origin": "A Main", "landing_place_name": "A Site"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 58, "grenade_type": "smoke", "throw_origin": "A Main", "landing_place_name": "A Site"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 54, "grenade_type": "flash", "throw_origin": "A Main", "landing_place_name": "A Site"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 76, "grenade_type": "he", "throw_origin": "A Site", "landing_place_name": "A Site"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "CT", "clan_name": "Vertex", "tick": 85, "grenade_type": "smoke", "throw_origin": "CT Spawn", "landing_place_name": "A Site"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "T", "clan_name": "Nectar", "tick": 175, "grenade_type": "molotov", "throw_origin": "B Main", "landing_place_name": "B Site"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "T", "clan_name": "Nimbus", "tick": 118, "grenade_type": "smoke", "throw_origin": "Mid", "landing_place_name": "A Site"},
        ]
    )

    return {
        "match_metadata": match_metadata,
        "round_events": round_events,
        "freeze_events": freeze_events,
        "bomb_plant_events": bomb_plant_events,
        "bomb_defuses": bomb_defuses,
        "kill_events": kill_events,
        "player_states": pd.DataFrame(player_states),
        "team_states": team_states,
        "economy_events": economy_events,
        "grenade_events": grenade_events,
    }


def test_mart_builders_match_contract_schema_and_econ_scenarios() -> None:
    marts, _ = build_tactics_marts(_build_source_tables())

    for asset_name in ("economy_mart", "tempo_decision_mart", "utility_mart", "postplant_mart"):
        assert list(marts[asset_name].columns) == [
            column["name"] for column in TACTICS_CONTRACT["assets"][asset_name]["columns"]
        ]

    round2_t = marts["economy_mart"].loc[
        (marts["economy_mart"]["match_id"] == "m1")
        & (marts["economy_mart"]["round_num"] == 2)
        & (marts["economy_mart"]["team"] == "T")
    ].iloc[0]
    assert round2_t["econ_scenario_bucket"] == "semi_buy"
    assert round2_t["scenario_rush"] == True
    assert round2_t["team_money"] == 15000
    assert round2_t["buy_composition"] == "rifle:2|utility:3"

    round3_ct = marts["economy_mart"].loc[
        (marts["economy_mart"]["match_id"] == "m1")
        & (marts["economy_mart"]["round_num"] == 3)
        & (marts["economy_mart"]["team"] == "CT")
    ].iloc[0]
    assert round3_ct["econ_scenario_bucket"] == "semi_buy"
    assert round3_ct["retake_decision_under_econ_scenario"] == "save"


def test_economy_snapshot_uses_first_team_state_at_or_after_freeze_end() -> None:
    tables = _build_source_tables()
    tables["freeze_events"].loc[
        (tables["freeze_events"]["match_id"] == "m1")
        & (tables["freeze_events"]["round_num"] == 2),
        "freeze_end_tick",
    ] = 42
    tables["team_states"].loc[
        (tables["team_states"]["match_id"] == "m1")
        & (tables["team_states"]["round_num"] == 2)
        & (tables["team_states"]["team"] == "T")
        & (tables["team_states"]["tick"] == 40),
        ["team_money", "equipment_value"],
    ] = [9000, 9000]

    marts, _ = build_tactics_marts(tables)
    round2_t = marts["economy_mart"].loc[
        (marts["economy_mart"]["match_id"] == "m1")
        & (marts["economy_mart"]["round_num"] == 2)
        & (marts["economy_mart"]["team"] == "T")
    ].iloc[0]

    assert round2_t["team_money"] == 15000
    assert round2_t["equipment_value"] == 18000
    assert round2_t["econ_scenario_bucket"] == "semi_buy"


def test_tempo_mart_captures_opening_loss_t_disadvantage_and_score_pressure() -> None:
    marts, _ = build_tactics_marts(_build_source_tables())
    tempo = marts["tempo_decision_mart"]

    round2_ct = tempo.loc[(tempo["match_id"] == "m1") & (tempo["round_num"] == 2) & (tempo["team"] == "CT")].iloc[0]
    assert round2_ct["scenario_opening_duel_loss_ct"] == True
    assert round2_ct["commit_after_opening_loss"] == "rotate"
    assert round2_ct["first_contact_seconds"] == 5.0

    pressure_t = tempo.loc[(tempo["match_id"] == "m2") & (tempo["round_num"] == 1) & (tempo["team"] == "T")].iloc[0]
    assert pressure_t["scenario_t_disadvantage_bucket"] == "minus_1"
    assert pressure_t["scenario_score_pressure"] == True
    assert pressure_t["score_pressure_delta"] == -5.0


def test_utility_and_postplant_marts_capture_counts_and_guardrails() -> None:
    marts, _ = build_tactics_marts(_build_source_tables())
    utility = marts["utility_mart"]
    postplant = marts["postplant_mart"]

    smoke_row = utility.loc[
        (utility["match_id"] == "m1")
        & (utility["round_num"] == 2)
        & (utility["team"] == "T")
        & (utility["grenade_type"] == "smoke")
    ].iloc[0]
    assert smoke_row["grenade_count"] == 2
    assert smoke_row["throw_origin_bucket"] == "approach_A"
    assert smoke_row["landing_bucket"] == "site_A"
    assert smoke_row["timing_window"] == "execute"

    ct_retake = postplant.loc[
        (postplant["match_id"] == "m1")
        & (postplant["round_num"] == 2)
        & (postplant["team"] == "CT")
    ].iloc[0]
    assert ct_retake["scenario_retake"] == True
    assert ct_retake["ct_reentry_seconds"] == 12.0
    assert ct_retake["retake_path_bucket"] == "approach_A"

    assert set(postplant["round_num"]) == {2, 3}
    assert not ((postplant["match_id"] == "m2") & (postplant["round_num"] == 1)).any()


def test_mart_runner_incremental_refresh_replaces_only_target_partitions(tmp_path: Path) -> None:
    runner = TacticsMartRunner(InMemoryExtractionSource(_build_source_tables()), CsvAssetWriter(tmp_path))

    full = runner.run(mode="full")
    assert full.assets["economy_mart"].row_count == 8
    assert full.assets["postplant_mart"].row_count == 4

    incremental_filter = PartitionFilter.from_values(match_dates=["2026-04-15"])
    first = runner.run(mode="incremental", partition_filter=incremental_filter)
    second = runner.run(mode="incremental", partition_filter=incremental_filter)

    economy_output = pd.read_csv(tmp_path / "economy_mart.csv")
    postplant_output = pd.read_csv(tmp_path / "postplant_mart.csv")
    assert first.assets["economy_mart"].row_count == 6
    assert second.assets["economy_mart"].row_count == 6
    assert len(economy_output) == 8
    assert len(postplant_output) == 4
    assert economy_output["match_id"].value_counts().to_dict() == {"m1": 6, "m2": 2}


def test_mart_cli_materializes_filtered_csv_outputs(tmp_path: Path) -> None:
    source_dir = tmp_path / "source"
    output_dir = tmp_path / "output"
    source_dir.mkdir()

    for table_name, frame in _build_source_tables().items():
        frame.to_csv(source_dir / f"{table_name}.csv", index=False)

    exit_code = mart_main(
        [
            "--source-dir",
            str(source_dir),
            "--output-dir",
            str(output_dir),
            "--mode",
            "incremental",
            "--match-date",
            "2026-04-15",
        ]
    )

    assert exit_code == 0
    economy_output = pd.read_csv(output_dir / "economy_mart.csv")
    postplant_output = pd.read_csv(output_dir / "postplant_mart.csv")
    assert set(economy_output["match_id"]) == {"m1"}
    assert set(postplant_output["round_num"]) == {2, 3}
