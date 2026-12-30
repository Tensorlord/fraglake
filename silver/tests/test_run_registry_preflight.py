"""A window run that writes fails before its first entity when an identity or round registry cannot be built.

Seam: the real runner on tiny local Delta tables. Every entity has a weaker rule for a missing registry, so
without the preflight such a run writes its tables and counts its dates as built.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable
from fake_lake_settings import fake_lake_settings

from silver.pipeline import duckdb_runner as runner
from silver.pipeline.duckdb_base_pipeline import RunRegistryError
from silver.pipeline.unfinished_windows import UNFINISHED_DATES_TABLE
from silver.pipeline.window_selection import read_unfinished_dates

from duckdb_golden_helpers import (
    build_bomb_events_bronze_table,
    build_damage_events_bronze_table,
    build_economy_events_bronze_table,
    build_kill_events_bronze_table,
    build_player_states_bronze_table,
    build_round_events_bronze_table,
    make_local_config,
    write_bronze_table,
)

DAY = date(2026, 4, 11)
ENTITIES = ["match_metadata", "kill_events", "player_states"]
# Round 1 runs from tick 100 to 900, round 2 from tick 1000 to 1900; T wins the first, CT the second.
ROUND_STARTS = [100, 1000]
EVENT_TICKS = [500, 1500]


def _set(table: pa.Table, **columns: List[Any]) -> pa.Table:
    """``table`` with the given columns replaced, or appended when it lacks them."""
    for name, values in columns.items():
        index = table.schema.get_field_index(name)
        if index < 0:
            table = table.append_column(name, pa.array(values))
        else:
            table = table.set_column(index, name, pa.array(values, type=table.schema.field(index).type))
    return table


def _row(**columns: Any) -> pa.Table:
    """One row of round 1 of the map, with the given columns."""
    key = {"match_id": 1, "map_partition": 1, "match_date": DAY, "round_num": 1}
    return pa.Table.from_pylist([{**key, "round_start_tick": ROUND_STARTS[0], "round_start_count": 1, **columns}])


def _bronze() -> Dict[str, pa.Table]:
    """Every bronze table a registry reads."""
    position = {"x": 1.0, "y": 2.0, "z": 3.0}
    return {
        "round_events": _set(
            build_round_events_bronze_table(),
            start_tick=ROUND_STARTS,
            end_tick=[900, 1900],
            winner_team=[2, 3],
            round_end_reason=[9, 8],
            ct_score=[0, 1],
            t_score=[1, 1],
            round_start_count=[1, 1],
            ct_clan_name=["ClanB", "ClanB"],
            t_clan_name=["ClanA", "ClanA"],
        ),
        # In the second kill the victim carries a clan that the pooled majority replaces with ClanA.
        "kill_events": _set(
            build_kill_events_bronze_table(),
            tick=EVENT_TICKS,
            round_num=[1, 2],
            round_start_tick=ROUND_STARTS,
            victim_clan_name=["ClanB", "Stale"],
        ),
        "player_states": _set(build_player_states_bronze_table(), tick=EVENT_TICKS, round_num=[1, 2]),
        "damage_events": build_damage_events_bronze_table(),
        "bomb_events": build_bomb_events_bronze_table(),
        "economy_events": build_economy_events_bronze_table(),
        "flash_events": _row(
            tick=200,
            flasher_steam_id=111,
            flashed_steam_id=222,
            flasher_name="killerA",
            flasher_clan_name="ClanA",
            flashed_name="killerB",
            flashed_clan_name="ClanB",
            flasher_pos=position,
            flashed_pos=position,
            flash_duration_raw=1.5,
        ),
        "grenade_events": _row(
            tick=200,
            projectile_id=1,
            thrower_steam_id=111,
            thrower_name="killerA",
            thrower_clan_name="ClanA",
            throw_position=position,
            explode_position={"x": 4.0, "y": 5.0, "z": 6.0},
        ),
        "weapon_fire_events": _row(
            tick=200,
            shooter_steam_id=111,
            weapon_type=303,
            shooter_name="killerA",
            shooter_clan_name="ClanA",
            shooter_view_x=0.0,
            shooter_view_y=0.0,
            ammo_in_clip=30,
            ammo_reserve=90,
            weapon_class=4,
        ),
        "event_index": _row(tick=200, event_id=1),
        "freeze_time_changed_events": _row(tick=200),
    }


def _land(bronze_root: Path, tables: Dict[str, pa.Table]) -> None:
    for name, table in tables.items():
        write_bronze_table(bronze_root, name, table)


def _run(
    monkeypatch,
    root: Path,
    *,
    clan_cleaning: bool = True,
    write_output: bool = True,
    window: Optional[date] = DAY,
) -> Dict[str, dict]:
    config = make_local_config(root / "bronze")
    config.data_quality.clan_name_cleaning["enabled"] = clan_cleaning
    monkeypatch.setattr(runner, "load_config", lambda _path: config)
    monkeypatch.setattr(runner, "create_duckdb_connection", lambda *a, **k: duckdb.connect(":memory:"))
    monkeypatch.setattr(runner, "initialize_duckdb_identity_resolution", lambda **kwargs: {"skipped": True})
    day = window.isoformat() if window else None
    return runner.run_pipeline_duckdb(
        config_path="unused",
        settings=fake_lake_settings(),
        entity_names=list(ENTITIES),
        write_output=write_output,
        output_path=(root / "silver").as_posix(),
        match_date_from=day,
        match_date_to=day,
    )


def _silver_rows(root: Path, table: str) -> List[Dict[str, Any]]:
    rows = DeltaTable(str(root / "silver" / table)).to_pyarrow_table().to_pylist()
    rows = [{k: v for k, v in row.items() if k != "transformation_timestamp"} for row in rows]
    return sorted(rows, key=lambda row: repr(sorted(row.items())))


def _without(name: str) -> Callable[[Dict[str, pa.Table]], None]:
    def change(tables: Dict[str, pa.Table]) -> None:
        del tables[name]

    return change


def _without_column(name: str, column: str) -> Callable[[Dict[str, pa.Table]], None]:
    def change(tables: Dict[str, pa.Table]) -> None:
        tables[name] = tables[name].drop_columns([column])

    return change


@pytest.mark.parametrize(
    "change, message",
    [
        pytest.param(_without("round_events"), "round instances: bronze_round_events_unavailable", id="no-rounds"),
        pytest.param(_without("kill_events"), "round instances: .*kill_events", id="no-restore-source"),
        pytest.param(_without("event_index"), "round instances: .*event_index", id="no-event-index"),
        pytest.param(_without("freeze_time_changed_events"), "round instances: .*freeze_events", id="no-freezes"),
        pytest.param(
            _without_column("event_index", "event_id"),
            "round instances: bronze_event_index_unavailable",
            id="no-event-id",
        ),
        pytest.param(
            _without_column("round_events", "ct_score"),
            "round numbering: bronze_round_events_missing_columns:ct_score",
            id="no-scores",
        ),
        pytest.param(_without("flash_events"), "clan majority: no votes of flash_events", id="voter-missing"),
        pytest.param(
            _without_column("flash_events", "flasher_clan_name"),
            "clan majority: no votes of flash_events",
            id="voter-without-clan",
        ),
        pytest.param(
            _without_column("flash_events", "flash_duration_raw"),
            "clan majority: no votes of flash_events .*vote_failed",
            id="vote-query-fails",
        ),
        pytest.param(_without_column("player_states", "team"), "team side evidence", id="no-sides"),
    ],
)
def test_a_registry_that_cannot_be_built_fails_the_run_before_any_table_is_written(
    tmp_path, monkeypatch, change, message
):
    tables = _bronze()
    change(tables)
    _land(tmp_path / "bronze", tables)

    with pytest.raises(RunRegistryError, match=message):
        _run(monkeypatch, tmp_path)

    silver = tmp_path / "silver"
    assert [path.name for path in silver.iterdir()] == [UNFINISHED_DATES_TABLE]
    # The dates stay recorded, so the window selection takes them again.
    assert read_unfinished_dates(duckdb.connect(":memory:"), str(silver / UNFINISHED_DATES_TABLE)) == [DAY]


def test_a_window_with_every_registry_writes_the_same_rows_as_without_the_preflight(tmp_path, monkeypatch):
    for root in (tmp_path / "with", tmp_path / "without"):
        _land(root / "bronze", _bronze())

    results = _run(monkeypatch, tmp_path / "with")
    monkeypatch.setattr(runner, "_require_run_registries", lambda **kwargs: None)
    _run(monkeypatch, tmp_path / "without")

    assert {result["status"] for result in results.values()} == {"success"}
    for table in ENTITIES:
        assert _silver_rows(tmp_path / "with", table) == _silver_rows(tmp_path / "without", table), table
    kills = sorted(_silver_rows(tmp_path / "with", "kill_events"), key=lambda row: row["tick"])
    assert [(row["round_num"], row["victim_clan_name"]) for row in kills] == [(1, "ClanB"), (2, "ClanA")]


def test_without_clan_cleaning_the_run_needs_no_clan_votes(tmp_path, monkeypatch):
    tables = _bronze()
    del tables["flash_events"]
    _land(tmp_path / "bronze", tables)

    results = _run(monkeypatch, tmp_path, clan_cleaning=False)

    assert {result["status"] for result in results.values()} == {"success"}


@pytest.mark.parametrize("options", [{"write_output": False}, {"window": None}], ids=["no-write", "no-window"])
def test_a_run_that_writes_no_window_does_not_require_the_registries(tmp_path, monkeypatch, options):
    tables = _bronze()
    del tables["flash_events"]
    _land(tmp_path / "bronze", tables)

    results = _run(monkeypatch, tmp_path, **options)

    assert {result["status"] for result in results.values()} == {"success"}
