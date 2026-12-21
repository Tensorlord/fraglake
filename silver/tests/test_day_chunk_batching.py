"""player_states, economy_events and player_event_states are computed per match_date.

Why: one transform query per match cost a fixed overhead per match. Rules under test:

* a day in one query gives exactly the rows that one query per match gives (the per-match side of each
  comparison is the pipeline run over a bronze table that holds that match alone);
* with window sources the day is queried in the run's copy of the bronze table, not copied into Python;
* the result of a day leaves the connection in batches of at most ``_RESULT_BATCH_ROWS`` rows, and a run
  commits its table once for the whole window, whatever the number of dates and batches.

The two matches of a fixture day share map numbers, rounds and ticks and disagree on clan majority and team
round time, so a step that forgets ``match_id`` changes the rows. Expected values and commit counts are
worked out from the fixtures and the rules, not read from the code.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Sequence

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY
from silver.pipeline.run_outputs import OutputTable
from silver.pipeline.window_sources import open_window_sources

from duckdb_golden_helpers import (
    build_economy_events_bronze_table,
    build_player_states_bronze_table,
    make_local_config,
    write_bronze_table,
)

DAY = date(2026, 4, 11)
NEXT_DAY = date(2026, 4, 12)
RUN_TIME_COLUMNS = {"transformation_timestamp"}
ENTITIES = ("economy_events", "player_states", "player_event_states")
# (match_id, majority clan of player 111, its minority clan)
MATCHES = ((1, "ClanA", "ClanC"), (2, "ClanC", "ClanA"))
# team round time of tick 100 per match: (value, source)
TEAM_ROUND_TIME = {1: (1.5, "round_start"), 2: (2.5, "freeze_end")}


def _set(table: pa.Table, **columns: Sequence[Any]) -> pa.Table:
    for name, values in columns.items():
        index = table.schema.get_field_index(name)
        table = table.set_column(index, name, pa.array(list(values), type=table.schema.field(index).type))
    return table


def _rows_of(table: pa.Table, indices: Sequence[int]) -> pa.Table:
    return table.take(pa.array(list(indices), type=pa.int64()))


def _economy_bronze(match_id: int, majority: str, minority: str) -> pa.Table:
    """The golden economy rows of one player, two more under the minority clan and a second copy of one of them."""
    golden = build_economy_events_bronze_table()
    base = _set(golden, player_clan_name=[majority] * golden.num_rows)
    other = _rows_of(base, [0, 1])
    # item type 303 passes the item filter; the golden rows hold filtered types too
    other = _set(other, tick=[5000, 5001], item_type=[303, 303], player_clan_name=[minority] * 2)
    duplicate = _set(_rows_of(other, [0]), game_time=[11.0])
    table = pa.concat_tables([base, other, duplicate])
    return _set(table, match_id=[match_id] * table.num_rows, match_date=[DAY] * table.num_rows)


def _player_states_bronze(match_id: int, majority: str, minority: str) -> pa.Table:
    """Player 111 at ticks 100..500 (tick 500 under the minority clan), player 222 at tick 200."""
    golden = build_player_states_bronze_table()
    table = pa.concat_tables([golden, _rows_of(golden, [0, 0, 0]), _rows_of(golden, [0])])
    table = _set(
        table,
        match_id=[match_id] * 6,
        match_date=[DAY] * 6,
        tick=[100, 200, 300, 400, 500, 100],
        clan_name=[majority, "ClanB", majority, majority, minority, majority],
        health=[100, 80, 100, 100, 100, 90],  # the last row has the dedup key of the first
    )
    table = table.append_column("round_time_from_freeze_end", pa.array([0.0] * 6, type=pa.float64()))
    return table.append_column("round_time_from_freeze_end_source", pa.array([""] * 6, type=pa.string()))


def _team_states_bronze(match_id: int) -> pa.Table:
    value, source = TEAM_ROUND_TIME[match_id]
    return pa.table(
        {
            "match_id": pa.array([match_id] * 2, pa.int64()),
            "map_partition": pa.array([1, 1], pa.int64()),
            "match_date": pa.array([DAY] * 2, pa.date32()),
            "round_num": pa.array([1, 1], pa.int64()),
            "tick": pa.array([100, 100], pa.int64()),
            "team": pa.array([2, 3], pa.int64()),
            "round_time_from_freeze_end": pa.array([value] * 2, pa.float64()),
            "round_time_from_freeze_end_source": pa.array([source] * 2, pa.string()),
        }
    )


def _player_event_states_bronze(match_id: int, majority: str, minority: str) -> pa.Table:
    """Two events of two players, one physical duplicate; both matches use the same event ids."""
    keys = [("E1", 100, 111), ("E1", 100, 222), ("E2", 300, 111), ("E2", 300, 222), ("E1", 100, 111)]
    n = len(keys)
    return pa.table(
        {
            "event_id": pa.array([k[0] for k in keys], pa.string()),
            "event_type": pa.array(["round_start"] * n, pa.string()),
            "event_subtype": pa.array([""] * n, pa.string()),
            "source_table": pa.array(["round_events"] * n, pa.string()),
            "match_id": pa.array([match_id] * n, pa.int64()),
            "map_partition": pa.array([1] * n, pa.int64()),
            "match_date": pa.array([DAY] * n, pa.date32()),
            "round_num": pa.array([1] * n, pa.int64()),
            "tick": pa.array([k[1] for k in keys], pa.int64()),
            "game_time": pa.array([k[1] / 64.0 for k in keys], pa.float64()),
            "steam_id_64": pa.array([k[2] for k in keys], pa.int64()),
            "player_name": pa.array([f"player{k[2]}" for k in keys], pa.string()),
            "team": pa.array([2 if k[2] == 111 else 3 for k in keys], pa.int64()),
            "health": pa.array([100, 100, 90, 80, 95], pa.int64()),
            "armor": pa.array([100] * n, pa.int64()),
            "money": pa.array([800 + match_id] * n, pa.int64()),
            "equipment_value": pa.array([1000] * n, pa.int64()),
            "inventory": pa.array(["[]"] * n, pa.string()),
        }
    )


_BRONZE_BUILDERS = {
    "economy_events": _economy_bronze,
    "player_states": _player_states_bronze,
    "player_event_states": _player_event_states_bronze,
}


def _write_bronze(root: Path, entity: str, matches) -> Path:
    tables = [_BRONZE_BUILDERS[entity](*match) for match in matches]
    write_bronze_table(root, entity, pa.concat_tables(tables))
    if entity == "player_states":
        teams = [_team_states_bronze(match_id) for match_id, _, _ in matches]
        write_bronze_table(root, "team_states", pa.concat_tables(teams))
    return root


def _rows(output_root: Path, entity: str) -> List[Dict[str, Any]]:
    table = DeltaTable(str(output_root / entity)).to_pyarrow_table()
    rows = [{k: v for k, v in row.items() if k not in RUN_TIME_COLUMNS} for row in table.to_pylist()]
    return sorted(rows, key=lambda row: repr(sorted(row.items())))


def _run(bronze_root: Path, entity: str, output_root: Path, *, mode: str = "delta", end: date = DAY):
    """Run ``entity`` over the window DAY..``end``; ``mode`` says where the bronze rows come from.

    "delta" reads the Delta table, "memory" and "parquet" read the window sources held in memory or spilled.
    """
    config = make_local_config(bronze_root)
    con = duckdb.connect(":memory:")
    window = {"match_date_start": DAY.isoformat(), "match_date_end": end.isoformat()}

    def run_pipeline():
        pipeline = DUCKDB_PIPELINE_REGISTRY[entity](con, config, **window)
        if mode != "delta":

            def copied_day(match_date_value):
                raise AssertionError(f"the day {match_date_value} was copied into Arrow")

            pipeline._load_day_source = copied_day
        pipeline.run(write_output=True, output_path=str(output_root))
        return pipeline

    if mode == "delta":
        return run_pipeline()
    with open_window_sources(
        con,
        paths=[f"{bronze_root.as_posix()}/{entity}/"],
        spill_directory=str(output_root.parent / f"spill_{output_root.name}"),
        memory_budget_bytes=1 if mode == "parquet" else 1 << 30,
        **window,
    ):
        return run_pipeline()


# ---------------------------------------------------------------------------
# Per day gives the rows of per match
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["delta", "memory", "parquet"])
@pytest.mark.parametrize("entity", ENTITIES)
def test_a_two_match_day_gives_the_rows_of_one_run_per_match(tmp_path, entity, mode):
    per_match: List[Dict[str, Any]] = []
    for match in MATCHES:
        root = _write_bronze(tmp_path / f"bronze_{match[0]}", entity, [match])
        out = tmp_path / f"out_{match[0]}"
        _run(root, entity, out, mode=mode)
        per_match.extend(_rows(out, entity))

    root = _write_bronze(tmp_path / "bronze_day", entity, MATCHES)
    pipeline = _run(root, entity, tmp_path / "out_day", mode=mode)
    per_day = _rows(tmp_path / "out_day", entity)

    assert per_day == sorted(per_match, key=lambda row: repr(sorted(row.items())))
    assert {row["match_id"] for row in per_day} == {1, 2}
    assert pipeline.stats["chunks_processed"] == 1  # one query for the date
    assert pipeline.stats["silver_record_count"] == len(per_day)


def test_each_match_of_a_day_takes_its_own_team_round_time(tmp_path):
    root = _write_bronze(tmp_path / "bronze", "player_states", MATCHES)
    pipeline = _run(root, "player_states", tmp_path / "out")
    rows = _rows(tmp_path / "out", "player_states")

    at_tick_100 = {
        row["match_id"]: (row["round_time_from_freeze_end"], row["round_time_from_freeze_end_source"])
        for row in rows
        if row["tick"] == 100
    }
    assert at_tick_100 == TEAM_ROUND_TIME
    # ticks 200..500 have no team snapshot: NULL, never the parser's 0.0
    assert {row["round_time_from_freeze_end"] for row in rows if row["tick"] != 100} == {None}
    assert pipeline.stats["team_round_time"]["rows_without_round_time"] == 8


@pytest.mark.parametrize(
    "entity, clan_column, player_column, player",
    [
        ("economy_events", "player_clan_name", "player_steam_id", 111),
        ("player_states", "clan_name", "steam_id_64", 111),
    ],
)
def test_the_clan_majority_of_a_day_is_taken_per_match(tmp_path, entity, clan_column, player_column, player):
    root = _write_bronze(tmp_path / "bronze", entity, MATCHES)
    _run(root, entity, tmp_path / "out")

    clans: Dict[int, set] = {}
    for row in _rows(tmp_path / "out", entity):
        if row[player_column] == player:
            clans.setdefault(row["match_id"], set()).add(row[clan_column])
    assert clans == {match_id: {majority} for match_id, majority, _ in MATCHES}


@pytest.mark.parametrize("mode", ["delta", "memory"])
def test_rows_without_a_match_id_are_left_out(tmp_path, mode):
    day = _economy_bronze(1, "ClanA", "ClanC")
    orphan = _set(_rows_of(day, [0]), match_id=[None], tick=[7000], item_type=[303])
    write_bronze_table(tmp_path / "bronze", "economy_events", pa.concat_tables([day, orphan]))

    _run(tmp_path / "bronze", "economy_events", tmp_path / "out", mode=mode)

    rows = _rows(tmp_path / "out", "economy_events")
    assert {row["match_id"] for row in rows} == {1}
    assert 7000 not in {row["tick"] for row in rows}


# ---------------------------------------------------------------------------
# The result of a day is streamed in bounded batches and committed once per run
# ---------------------------------------------------------------------------


def _economy_rows(match_id: int, day: date, count: int) -> pa.Table:
    """``count`` rows that survive every filter and have distinct dedup keys."""
    golden = build_economy_events_bronze_table()
    table = _rows_of(golden, [0] * count)
    return _set(
        table,
        match_id=[match_id] * count,
        match_date=[day] * count,
        tick=[1000 + i for i in range(count)],
        item_type=[303] * count,
    )


def _write_economy(root: Path, matches: Sequence[tuple]) -> Path:
    write_bronze_table(root, "economy_events", pa.concat_tables([_economy_rows(*m) for m in matches]))
    return root


def _keys(output_root: Path) -> List[tuple]:
    table = DeltaTable(str(output_root / "economy_events")).to_pyarrow_table()
    return sorted(zip(table.column("match_id").to_pylist(), table.column("tick").to_pylist()))


def _set_batch_rows(monkeypatch, rows: int) -> None:
    monkeypatch.setattr(DUCKDB_PIPELINE_REGISTRY["economy_events"], "_RESULT_BATCH_ROWS", rows)


# 7 rows on DAY (two matches) and 3 rows on NEXT_DAY
TWO_DAYS = ((1, DAY, 4), (2, DAY, 3), (3, NEXT_DAY, 3))
TWO_DAY_KEYS = sorted((match_id, 1000 + i) for match_id, _, count in TWO_DAYS for i in range(count))


@pytest.mark.parametrize("batch_rows", [1, 3, 4, 7, 1000])
def test_a_run_commits_its_table_once_and_the_rows_do_not_depend_on_the_bound(
    tmp_path, monkeypatch, batch_rows
):
    _set_batch_rows(monkeypatch, batch_rows)
    root = _write_economy(tmp_path / "bronze", TWO_DAYS)

    pipeline = _run(root, "economy_events", tmp_path / "out", end=NEXT_DAY)

    assert _keys(tmp_path / "out") == TWO_DAY_KEYS
    assert DeltaTable(str(tmp_path / "out" / "economy_events")).version() == 0
    assert pipeline.stats["chunks_processed"] == 2
    assert pipeline.stats["silver_record_count"] == 10


def test_a_run_replaces_its_window_in_one_commit_and_leaves_other_dates(tmp_path, monkeypatch):
    third_day = date(2026, 4, 14)
    earlier = _write_economy(tmp_path / "earlier", ((9, DAY, 2), (8, third_day, 2)))
    _run(earlier, "economy_events", tmp_path / "out", end=third_day)

    _set_batch_rows(monkeypatch, 3)
    root = _write_economy(tmp_path / "bronze", TWO_DAYS)
    _run(root, "economy_events", tmp_path / "out", end=NEXT_DAY)

    # match 9 is gone from DAY; 14 April is outside this run's window
    assert _keys(tmp_path / "out") == sorted(TWO_DAY_KEYS + [(8, 1000), (8, 1001)])
    assert DeltaTable(str(tmp_path / "out" / "economy_events")).version() == 1


def test_a_batch_that_cannot_be_kept_names_the_date_and_commits_nothing(tmp_path, monkeypatch):
    def failing_append(*_args, **_kwargs):
        raise OSError("no space left on device")

    monkeypatch.setattr(OutputTable, "append", failing_append)
    root = _write_economy(tmp_path / "bronze", TWO_DAYS)

    with pytest.raises(RuntimeError, match="match_date=2026-04-11"):
        _run(root, "economy_events", tmp_path / "out", end=NEXT_DAY)
    assert not (tmp_path / "out" / "economy_events").exists()


def test_the_default_bound_is_a_positive_row_count():
    for entity in ENTITIES:
        assert DUCKDB_PIPELINE_REGISTRY[entity]._RESULT_BATCH_ROWS >= 1
