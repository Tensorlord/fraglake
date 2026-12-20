from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cs2_tactics.extraction import ExtractionError, PartitionFilter  # noqa: E402
from cs2_tactics.pipeline import (  # noqa: E402
    PARITY_FILENAME,
    RUN_MANIFEST_FILENAME,
    VALIDATION_FILENAME,
    PipelinePaths,
    TacticsPipelineRunner,
    compare_pipeline_outputs,
)
from cs2_tactics.pipeline_runner import main as pipeline_main  # noqa: E402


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
                "is_alive": True,
            }
        )
    return rows


def _build_pipeline_source_tables() -> dict[str, pd.DataFrame]:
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

    player_states: list[dict[str, object]] = []
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=1, clan_name="Nectar", team="T", players=nectar, tick=10, place_name="T Spawn"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=1, clan_name="Nectar", team="T", players=nectar, tick=25, place_name="A Main"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=1, clan_name="Vertex", team="CT", players=vertex, tick=10, place_name="A Site"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=1, clan_name="Vertex", team="CT", players=vertex, tick=25, place_name="CT Spawn"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Nectar", team="T", players=nectar, tick=40, place_name="T Spawn"))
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
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Nectar", team="T", players=nectar, tick=75, place_name="A Site"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=vertex, tick=40, place_name="B Site"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=vertex[:3], tick=60, place_name="A Main"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=vertex[3:], tick=60, place_name="Mid"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=2, clan_name="Vertex", team="CT", players=["11"], tick=82, place_name="A Site"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=3, clan_name="Nectar", team="T", players=nectar, tick=140, place_name="B Main"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=3, clan_name="Nectar", team="T", players=nectar, tick=175, place_name="B Site"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=3, clan_name="Vertex", team="CT", players=vertex, tick=140, place_name="CT Spawn"))
    player_states.extend(_player_rows(match_id="m1", map_partition="m1-map1", round_num=3, clan_name="Vertex", team="CT", players=["11"], tick=182, place_name="B Main"))
    player_states.extend(_player_rows(match_id="m2", map_partition="m2-map1", round_num=1, clan_name="Nimbus", team="T", players=nimbus, tick=100, place_name="T Spawn"))
    player_states.extend(_player_rows(match_id="m2", map_partition="m2-map1", round_num=1, clan_name="Nimbus", team="T", players=nimbus, tick=118, place_name="Banana"))
    player_states.extend(_player_rows(match_id="m2", map_partition="m2-map1", round_num=1, clan_name="Mosaic", team="CT", players=mosaic, tick=100, place_name="A Site"))
    player_states.extend(_player_rows(match_id="m2", map_partition="m2-map1", round_num=1, clan_name="Mosaic", team="CT", players=mosaic, tick=118, place_name="Market"))

    team_states = pd.DataFrame(
        [
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "team": "T", "clan_name": "Nectar", "tick": 10, "team_money": 13000, "equipment_value": 15000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "team": "CT", "clan_name": "Vertex", "tick": 10, "team_money": 20000, "equipment_value": 24000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "team": "T", "clan_name": "Nectar", "tick": 25, "team_money": 13000, "equipment_value": 15000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 1, "team": "CT", "clan_name": "Vertex", "tick": 25, "team_money": 20000, "equipment_value": 24000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 40, "team_money": 15000, "equipment_value": 18000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "CT", "clan_name": "Vertex", "tick": 40, "team_money": 12000, "equipment_value": 14000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 46, "team_money": 15000, "equipment_value": 18000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "CT", "clan_name": "Vertex", "tick": 46, "team_money": 12000, "equipment_value": 14000, "alive_players": 4, "alive_count": 4},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "T", "clan_name": "Nectar", "tick": 72, "team_money": 15000, "equipment_value": 18000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 2, "team": "CT", "clan_name": "Vertex", "tick": 72, "team_money": 12000, "equipment_value": 14000, "alive_players": 4, "alive_count": 4},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "T", "clan_name": "Nectar", "tick": 140, "team_money": 26000, "equipment_value": 30000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "tick": 140, "team_money": 11000, "equipment_value": 12000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "T", "clan_name": "Nectar", "tick": 172, "team_money": 26000, "equipment_value": 30000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m1", "map_partition": "m1-map1", "round_num": 3, "team": "CT", "clan_name": "Vertex", "tick": 172, "team_money": 11000, "equipment_value": 12000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "T", "clan_name": "Nimbus", "tick": 100, "team_money": 21000, "equipment_value": 24000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "CT", "clan_name": "Mosaic", "tick": 100, "team_money": 25000, "equipment_value": 28000, "alive_players": 5, "alive_count": 5},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "T", "clan_name": "Nimbus", "tick": 110, "team_money": 21000, "equipment_value": 24000, "alive_players": 4, "alive_count": 4},
            {"match_id": "m2", "map_partition": "m2-map1", "round_num": 1, "team": "CT", "clan_name": "Mosaic", "tick": 110, "team_money": 25000, "equipment_value": 28000, "alive_players": 5, "alive_count": 5},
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


def _write_source_tables(source_dir: Path) -> None:
    source_dir.mkdir(parents=True, exist_ok=True)
    for table_name, frame in _build_pipeline_source_tables().items():
        frame.to_csv(source_dir / f"{table_name}.csv", index=False)


def test_pipeline_cli_materializes_reviewable_evidence(tmp_path: Path) -> None:
    source_dir = tmp_path / "source"
    output_root = tmp_path / "pipeline"
    _write_source_tables(source_dir)

    exit_code = pipeline_main(
        [
            "--source-dir",
            str(source_dir),
            "--output-root",
            str(output_root),
            "--mode",
            "full",
            "--skip-parity-check",
        ]
    )

    assert exit_code == 0
    validation = json.loads((output_root / "evidence" / VALIDATION_FILENAME).read_text(encoding="utf-8"))
    manifest = json.loads((output_root / "evidence" / RUN_MANIFEST_FILENAME).read_text(encoding="utf-8"))
    assert validation["status"] == "passed"
    assert manifest["mode"] == "full"


def test_pipeline_runner_incremental_refresh_preserves_older_partitions_and_writes_parity_evidence(tmp_path: Path) -> None:
    source_dir = tmp_path / "source"
    output_root = tmp_path / "pipeline"
    _write_source_tables(source_dir)
    runner = TacticsPipelineRunner(source_dir=source_dir, output_root=output_root)

    full_result = runner.run(mode="full", check_parity=False)
    pre_incremental_economy = pd.read_csv(full_result.paths.marts / "economy_mart.csv")
    pre_incremental_rounds = pd.read_csv(full_result.paths.base_assets / "round_index.csv")

    incremental_result = runner.run(
        mode="incremental",
        partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15"]),
    )

    assert incremental_result.parity_evidence_path is not None
    assert (output_root / "evidence" / PARITY_FILENAME).is_file()

    post_incremental_economy = pd.read_csv(output_root / "marts" / "economy_mart.csv")
    post_incremental_rounds = pd.read_csv(output_root / "base_assets" / "round_index.csv")
    preserved_economy = post_incremental_economy.loc[post_incremental_economy["match_date"] == "2026-04-16"].reset_index(drop=True)
    preserved_rounds = post_incremental_rounds.loc[post_incremental_rounds["match_date"] == "2026-04-16"].reset_index(drop=True)

    assert preserved_economy.equals(
        pre_incremental_economy.loc[pre_incremental_economy["match_date"] == "2026-04-16"].reset_index(drop=True)
    )
    assert preserved_rounds.equals(
        pre_incremental_rounds.loc[pre_incremental_rounds["match_date"] == "2026-04-16"].reset_index(drop=True)
    )


def test_compare_pipeline_outputs_detects_partition_drift(tmp_path: Path) -> None:
    source_dir = tmp_path / "source"
    reference_root = tmp_path / "reference"
    candidate_root = tmp_path / "candidate"
    _write_source_tables(source_dir)

    TacticsPipelineRunner(source_dir=source_dir, output_root=reference_root).run(mode="full", check_parity=False)
    TacticsPipelineRunner(source_dir=source_dir, output_root=candidate_root).run(mode="full", check_parity=False)

    candidate_economy = pd.read_csv(candidate_root / "marts" / "economy_mart.csv")
    candidate_economy.loc[
        (candidate_economy["match_date"] == "2026-04-15")
        & (candidate_economy["team"] == "T")
        & (candidate_economy["round_num"] == 2),
        "team_money",
    ] = 999
    candidate_economy.to_csv(candidate_root / "marts" / "economy_mart.csv", index=False)

    with pytest.raises(ExtractionError, match="Incremental parity check failed"):
        compare_pipeline_outputs(
            PipelinePaths.from_root(reference_root),
            PipelinePaths.from_root(candidate_root),
            PartitionFilter.from_values(match_dates=["2026-04-15"]),
        )


def test_pipeline_runner_fails_when_external_parity_reference_drifted(tmp_path: Path) -> None:
    source_dir = tmp_path / "source"
    reference_root = tmp_path / "reference"
    candidate_root = tmp_path / "candidate"
    _write_source_tables(source_dir)

    reference_runner = TacticsPipelineRunner(source_dir=source_dir, output_root=reference_root)
    candidate_runner = TacticsPipelineRunner(source_dir=source_dir, output_root=candidate_root)
    reference_runner.run(mode="full", check_parity=False)
    candidate_runner.run(mode="full", check_parity=False)

    reference_rounds = pd.read_csv(reference_root / "base_assets" / "round_index.csv")
    reference_rounds.loc[
        (reference_rounds["match_date"] == "2026-04-15")
        & (reference_rounds["round_num"] == 2),
        "winning_side",
    ] = "T"
    reference_rounds.to_csv(reference_root / "base_assets" / "round_index.csv", index=False)

    with pytest.raises(ExtractionError, match="Incremental parity check failed"):
        candidate_runner.run(
            mode="incremental",
            partition_filter=PartitionFilter.from_values(match_dates=["2026-04-15"]),
            parity_reference_root=reference_root,
        )


def test_validation_evidence_is_explicit_and_reviewable(tmp_path: Path) -> None:
    source_dir = tmp_path / "source"
    output_root = tmp_path / "pipeline"
    _write_source_tables(source_dir)

    result = TacticsPipelineRunner(source_dir=source_dir, output_root=output_root).run(mode="full", check_parity=False)
    evidence = json.loads(result.validation_evidence_path.read_text(encoding="utf-8"))

    assert evidence["status"] == "passed"
    assert evidence["row_counts"]["round_index"]["row_count"] == 4
    assert evidence["join_completeness"]["economy_mart_missing_round_team"] == 0
    assert evidence["null_rates"]["round_index"]["match_id"] == 0.0
    assert evidence["scenario_rule_samples"]["econ_scenario_bucket"]
    assert evidence["scenario_rule_samples"]["retake"]
