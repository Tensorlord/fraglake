from __future__ import annotations

from pathlib import Path
import sys

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.extraction import (  # noqa: E402
    CsvAssetWriter,
    ExtractionError,
    InMemoryExtractionSource,
    PartitionFilter,
    TacticsExtractionRunner,
    build_round_index,
)
from cs2_tactics.extraction_runner import main as extraction_main  # noqa: E402


def _build_source_tables(player_order_reversed: bool = False) -> dict[str, pd.DataFrame]:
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
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "winning_side": "T", "t_score_start": 0, "ct_score_start": 1},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "winning_side": "T", "t_score_start": 0, "ct_score_start": 0},
        ]
    )
    freeze_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "freeze_end_tick": 100},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "freeze_end_tick": 200},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "freeze_end_tick": 300},
        ]
    )
    bomb_plant_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "tick": 236, "bomb_site": "Unknown", "bomb_plant_tick": None, "event_type": "plant_start"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "tick": 240, "bomb_site": "A", "bomb_plant_tick": 240, "event_type": "plant"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "tick": 315, "bomb_site": "Unknown", "bomb_plant_tick": None, "event_type": "plant_aborted"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "tick": 320, "bomb_site": "B", "bomb_plant_tick": 320, "event_type": "plant"},
        ]
    )
    bomb_defuses = pd.DataFrame([{"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "defuse_tick": 280}])
    kill_events = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "kill_tick": 110, "attacker_side": "CT", "victim_side": "T"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "kill_tick": 115, "attacker_side": "CT", "victim_side": "CT"},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "kill_tick": 210, "attacker_side": "T", "victim_side": "CT"},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "kill_tick": 330, "attacker_side": "T", "victim_side": "CT"},
        ]
    )

    nectar_players = [
        {"player_hltv_id": "1", "steam_id_64": ""},
        {"player_hltv_id": "2", "steam_id_64": ""},
        {"player_hltv_id": "3", "steam_id_64": ""},
        {"player_hltv_id": "4", "steam_id_64": ""},
        {"player_hltv_id": "", "steam_id_64": "765"},
    ]
    if player_order_reversed:
        nectar_players = list(reversed(nectar_players))
    player_groups = [
        ("2026-04-15", "m1", "m1-map1", "mirage", "Nectar", "T", nectar_players),
        ("2026-04-15", "m1", "m1-map1", "mirage", "Vertex", "CT", [{"player_hltv_id": str(i), "steam_id_64": ""} for i in range(11, 16)]),
        ("2026-04-16", "m2", "m2-map1", "inferno", "Nimbus", "T", [{"player_hltv_id": str(i), "steam_id_64": ""} for i in range(21, 26)]),
        ("2026-04-16", "m2", "m2-map1", "inferno", "Mosaic", "CT", [{"player_hltv_id": str(i), "steam_id_64": ""} for i in range(31, 36)]),
    ]
    player_rows = []
    for match_date, match_id, map_partition, map_name, clan_name, team, players in player_groups:
        for player in players:
            player_rows.append(
                {
                    "match_date": match_date,
                    "match_id": match_id,
                    "map_partition": map_partition,
                    "map_name": map_name,
                    "clan_name": clan_name,
                    "team": team,
                    "player_hltv_id": player["player_hltv_id"],
                    "steam_id_64": player["steam_id_64"],
                    "is_active": True,
                }
            )

    return {
        "match_metadata": match_metadata,
        "round_events": round_events,
        "freeze_events": freeze_events,
        "bomb_plant_events": bomb_plant_events,
        "bomb_defuses": bomb_defuses,
        "kill_events": kill_events,
        "player_states": pd.DataFrame(player_rows),
    }


def test_incremental_requires_explicit_partition_scope(tmp_path: Path) -> None:
    runner = TacticsExtractionRunner(InMemoryExtractionSource(_build_source_tables()), CsvAssetWriter(tmp_path))

    with pytest.raises(ExtractionError, match="requires an explicit partition filter"):
        runner.run(mode="incremental")


def test_runner_materializes_full_then_incremental_partitions_idempotently(tmp_path: Path) -> None:
    runner = TacticsExtractionRunner(InMemoryExtractionSource(_build_source_tables()), CsvAssetWriter(tmp_path))

    full_result = runner.run(mode="full")
    assert full_result.assets["round_index"].row_count == 3
    assert full_result.assets["lineup_index"].row_count == 4

    incremental_filter = PartitionFilter.from_values(match_dates=["2026-04-15"])
    first_incremental = runner.run(mode="incremental", partition_filter=incremental_filter)
    second_incremental = runner.run(mode="incremental", partition_filter=incremental_filter)

    round_output = pd.read_csv(tmp_path / "round_index.csv")
    lineup_output = pd.read_csv(tmp_path / "lineup_index.csv")

    assert first_incremental.assets["round_index"].row_count == 2
    assert second_incremental.assets["round_index"].row_count == 2
    assert len(round_output) == 3
    assert len(lineup_output) == 4
    assert round_output["match_id"].value_counts().to_dict() == {"m1": 2, "m2": 1}
    assert lineup_output["match_id"].value_counts().to_dict() == {"m1": 2, "m2": 2}
    assert first_incremental.partition_filter.match_dates == ("2026-04-15",)


def test_lineup_identity_is_stable_when_player_order_changes(tmp_path: Path) -> None:
    forward_runner = TacticsExtractionRunner(
        InMemoryExtractionSource(_build_source_tables(player_order_reversed=False)),
        CsvAssetWriter(tmp_path / "forward"),
    )
    reversed_runner = TacticsExtractionRunner(
        InMemoryExtractionSource(_build_source_tables(player_order_reversed=True)),
        CsvAssetWriter(tmp_path / "reversed"),
    )

    forward_result = forward_runner.run(mode="full")
    reversed_result = reversed_runner.run(mode="full")

    forward_lineups = pd.read_csv(forward_result.assets["lineup_index"].output_path)
    reversed_lineups = pd.read_csv(reversed_result.assets["lineup_index"].output_path)

    forward_nectar = forward_lineups.loc[forward_lineups["clan_name"] == "Nectar"].iloc[0]
    reversed_nectar = reversed_lineups.loc[reversed_lineups["clan_name"] == "Nectar"].iloc[0]
    assert forward_nectar["lineup_id"] == reversed_nectar["lineup_id"]
    assert forward_nectar["player_tokens"] == reversed_nectar["player_tokens"]


def test_round_index_preserves_ct_and_t_clan_identity_without_side_leakage() -> None:
    round_index, report = build_round_index(_build_source_tables())

    assert report.to_dict()["rounds_missing_match_metadata"] == 0
    assert set(round_index["winning_side"]) == {"CT", "T"}
    assert round_index.loc[round_index["match_id"] == "m1", "t_clan_name"].unique().tolist() == ["Nectar"]
    assert round_index.loc[round_index["match_id"] == "m1", "ct_clan_name"].unique().tolist() == ["Vertex"]
    assert (round_index["t_clan_name"] != round_index["ct_clan_name"]).all()


def test_round_index_uses_completed_plant_events_and_aliases_bomb_plant_tick() -> None:
    round_index, _ = build_round_index(_build_source_tables())

    round_two = round_index.loc[(round_index["match_id"] == "m1") & (round_index["round_num"] == 2)].iloc[0]
    assert round_two["bomb_site"] == "A"
    assert int(round_two["plant_tick"]) == 240
    assert bool(round_two["bomb_planted"]) is True


def test_round_index_rejects_completed_plant_events_with_tick_mismatch() -> None:
    tables = _build_source_tables()
    tables["bomb_plant_events"].loc[
        tables["bomb_plant_events"]["event_type"] == "plant",
        "bomb_plant_tick",
    ] = [241, 321]

    with pytest.raises(ExtractionError, match="tick != bomb_plant_tick"):
        build_round_index(tables)


def test_round_index_completeness_checks_reject_duplicate_round_keys() -> None:
    tables = _build_source_tables()
    tables["round_events"] = pd.concat([tables["round_events"], tables["round_events"].iloc[[0]]], ignore_index=True)

    with pytest.raises(ExtractionError, match="duplicate_round_keys=1"):
        build_round_index(tables)


def test_cli_runner_materializes_outputs_from_csv_sources(tmp_path: Path) -> None:
    source_dir = tmp_path / "source"
    output_dir = tmp_path / "output"
    source_dir.mkdir()

    for table_name, frame in _build_source_tables().items():
        frame.to_csv(source_dir / f"{table_name}.csv", index=False)

    exit_code = extraction_main(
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
    round_output = pd.read_csv(output_dir / "round_index.csv")
    lineup_output = pd.read_csv(output_dir / "lineup_index.csv")
    assert set(round_output["match_id"]) == {"m1"}
    assert set(lineup_output["match_id"]) == {"m1"}
