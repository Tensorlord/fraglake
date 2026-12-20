"""Maps whose bronze holds two recordings under one map key are rejected as ``overlapping_recordings``.

Smoke round 1 finding B1: bronze ``round_events`` of 2397668/1, 2397516/2 and 2396913/1 hold the rounds of two
demos; decided rounds of different round numbers overlap in tick on maps without a tick base reset. The user chose an
automatic rule (2026-11-16): reject such a map and purge its rows like ``foreign_demo``.

Expected outcomes are written down from that rule, not taken from the code: rounds of one game follow each other, a
replayed round keeps its number, and the ticks of a split demo (two demo parts) restart, so a split demo is not two
games. The tests drive the real ``DuckDBRejectedMapsPipeline`` against tiny local Delta tables.
"""

from __future__ import annotations

import shutil
from datetime import date
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from duckdb_golden_helpers import make_local_config, write_bronze_table
from silver.pipeline.duckdb_entity_pipelines import DuckDBRejectedMapsPipeline
from silver.pipeline.rejected_maps_dq import (
    OVERLAPPING_RECORDINGS_REASON,
    build_dq_rejected_maps_select_sql,
)
from silver.pipeline.rejected_maps_purge import PURGED_REASONS

DAY = date(2026, 6, 1)
OTHER_DAY = date(2026, 6, 10)

# (round_num, start_tick, end_tick) of the rounds a bronze map holds.
Rounds = List[Tuple[int, int, int]]

SEQUENTIAL: Rounds = [(1, 100, 900), (2, 1000, 1900), (3, 2000, 2900)]
# Two demos under one key: round 2 of the second demo starts while round 3 of the first one is still running.
TWO_GAMES: Rounds = [(1, 100, 900), (2, 1000, 1900), (3, 2000, 2900), (1, 150, 950), (2, 2500, 3300)]
# Split demo: ticks restart in part two, so round 3 (part two) starts before round 2 (part one) ends.
SPLIT_DEMO: Rounds = [(1, 100, 900), (2, 1000, 1900), (3, 64, 800), (4, 900, 1700)]
# Restore: round 2 is played twice (same round number, the replay starts after the first run ended).
RESTORE: Rounds = [(1, 100, 900), (2, 1000, 1900), (2, 2000, 2800), (3, 2900, 3700)]
# Empty placeholder rows (end tick 0) lie anywhere and are no decided round.
PLACEHOLDER_INSIDE_ROUND: Rounds = [(1, 100, 900), (2, 500, 0)]

MapKey = Tuple[int, int]


def _bronze_round_events(maps: Dict[MapKey, Tuple[date, Rounds]]) -> pa.Table:
    rows = [
        {"match_id": match_id, "map_partition": partition, "match_date": day,
         "round_num": number, "start_tick": start, "end_tick": end}
        for (match_id, partition), (day, rounds) in maps.items()
        for number, start, end in rounds
    ]
    schema = pa.schema([
        ("match_id", pa.int64()), ("map_partition", pa.int64()), ("match_date", pa.date32()),
        ("round_num", pa.int64()), ("start_tick", pa.int64()), ("end_tick", pa.int64()),
    ])
    return pa.Table.from_pylist(rows, schema=schema)


def _silver_round_events(keys: List[Tuple[int, int, date]]) -> pa.Table:
    """One decided, clean silver round per map (what the clan and no-usable-round legs read)."""
    rows = [
        {"match_id": m, "map_partition": p, "match_date": d, "winner_team_id": 3, "round_end_reason_name": "CTWin",
         "ct_clan_name": "A", "t_clan_name": "B", "winner_clan_name": "A"}
        for m, p, d in keys
    ]
    return pa.Table.from_pylist(rows)


def _silver_match_metadata(keys: List[Tuple[int, int, date]], split: Set[MapKey]) -> pa.Table:
    return pa.table({
        "match_id": pa.array([k[0] for k in keys], pa.int64()),
        "map_partition": pa.array([k[1] for k in keys], pa.int64()),
        "match_date": pa.array([k[2] for k in keys], pa.date32()),
        "tick_base_reset": pa.array([(k[0], k[1]) in split for k in keys], pa.bool_()),
    })


def _silver_other(keys: List[Tuple[int, int, date]]) -> pa.Table:
    return pa.table({
        "match_id": pa.array([k[0] for k in keys], pa.int64()),
        "map_partition": pa.array([k[1] for k in keys], pa.int64()),
        "match_date": pa.array([k[2] for k in keys], pa.date32()),
    })


class _Lake:
    def __init__(self, root: Path):
        self.silver_root = root / "silver"
        self.bronze_root = root / "bronze"
        self.silver_root.mkdir()
        self.bronze_root.mkdir()
        self.config = make_local_config(self.bronze_root, self.silver_root)

    def build(self, bronze_maps: Dict[MapKey, Tuple[date, Rounds]], split: Set[MapKey] = frozenset(),
              without_metadata: Set[MapKey] = frozenset()) -> None:
        keys = [(m, p, d) for (m, p), (d, _) in bronze_maps.items()]
        write_bronze_table(self.bronze_root, "round_events", _bronze_round_events(bronze_maps))
        self._write("round_events", _silver_round_events(keys))
        self._write("team_states", _silver_other(keys))
        self._write("match_metadata", _silver_match_metadata(
            [k for k in keys if (k[0], k[1]) not in without_metadata], split))

    def _write(self, name: str, table: pa.Table) -> None:
        write_deltalake(str(self.silver_root / name), table, mode="overwrite", partition_by=["match_date"])

    def keys(self, name: str) -> Set[MapKey]:
        table = DeltaTable(str(self.silver_root / name)).to_pyarrow_table()
        return {(int(r["match_id"]), r["map_partition"]) for r in table.to_pylist()}

    def verdicts(self) -> Set[Tuple[int, int, str]]:
        table = DeltaTable(str(self.silver_root / "dq_rejected_maps")).to_pyarrow_table()
        return {(int(r["match_id"]), r["map_partition"], r["rejection_reason"]) for r in table.to_pylist()}

    def run(self, start: Optional[str] = "2026-06-01", end: Optional[str] = "2026-06-02") -> DuckDBRejectedMapsPipeline:
        pipeline = DuckDBRejectedMapsPipeline(
            duckdb.connect(":memory:"), self.config, match_date_start=start, match_date_end=end
        )
        pipeline.run(write_output=True)
        return pipeline


@pytest.fixture()
def lake(tmp_path: Path) -> _Lake:
    return _Lake(tmp_path)


def _populate(lake: _Lake, **kwargs) -> None:
    lake.build(
        {
            (1, 1): (DAY, SEQUENTIAL),
            (2, 1): (DAY, TWO_GAMES),
            (3, 2): (DAY, SPLIT_DEMO),
            (4, 1): (DAY, RESTORE),
            (5, 1): (DAY, PLACEHOLDER_INSIDE_ROUND),
        },
        split={(3, 2)},
        **kwargs,
    )


def test_reason_is_a_purged_reason():
    assert OVERLAPPING_RECORDINGS_REASON == "overlapping_recordings"
    assert OVERLAPPING_RECORDINGS_REASON in PURGED_REASONS


def test_only_the_map_with_two_games_is_rejected(lake):
    _populate(lake)

    lake.run()

    assert lake.verdicts() == {(2, 1, "overlapping_recordings")}


def test_rows_of_the_rejected_map_are_removed_from_every_other_silver_table(lake):
    _populate(lake)

    lake.run()

    for table in ("round_events", "match_metadata", "team_states"):
        assert lake.keys(table) == {(1, 1), (3, 2), (4, 1), (5, 1)}, table


def test_split_demo_is_not_rejected_although_its_rounds_overlap_in_tick(lake):
    _populate(lake)

    lake.run()

    assert (3, 2) in lake.keys("match_metadata")
    assert not {v for v in lake.verdicts() if v[:2] == (3, 2)}


def test_the_tick_base_flag_of_match_metadata_decides_between_split_demo_and_two_games(lake):
    # the same bronze rounds as the split demo, but the map has no tick base reset: two games
    lake.build({(3, 2): (DAY, SPLIT_DEMO)}, split=set())

    lake.run()

    assert lake.verdicts() == {(3, 2, "overlapping_recordings")}


def test_map_without_a_match_metadata_row_is_not_judged(lake):
    _populate(lake, without_metadata={(2, 1)})

    lake.run()

    assert not lake.verdicts()


def test_map_of_a_date_outside_the_window_is_left_for_its_own_window(lake):
    lake.build({(2, 1): (OTHER_DAY, TWO_GAMES), (1, 1): (DAY, SEQUENTIAL)})

    lake.run()

    assert not lake.verdicts()
    assert (2, 1) in lake.keys("round_events")


def test_run_without_a_window_judges_every_date(lake):
    lake.build({(2, 1): (OTHER_DAY, TWO_GAMES), (1, 1): (DAY, SEQUENTIAL)})

    lake.run(start=None, end=None)

    assert lake.verdicts() == {(2, 1, "overlapping_recordings")}


def test_run_without_readable_bronze_skips_the_check(lake):
    _populate(lake)
    shutil.rmtree(lake.bronze_root / "round_events")

    pipeline = lake.run()

    assert not lake.verdicts()
    assert pipeline.stats["recording_overlap"]["checked"] is False
    assert (2, 1) in lake.keys("round_events")


def test_checked_run_reports_it(lake):
    _populate(lake)

    pipeline = lake.run()

    assert pipeline.stats["recording_overlap"]["checked"] is True


def test_sql_has_the_overlap_leg_only_with_both_inputs():
    views = {"round_events": "r"}
    assert "overlapping_recordings" not in build_dq_rejected_maps_select_sql(source_views=views)
    assert "overlapping_recordings" not in build_dq_rejected_maps_select_sql(
        source_views=views, bronze_round_events_view="b")
    assert "overlapping_recordings" in build_dq_rejected_maps_select_sql(
        source_views=views, bronze_round_events_view="b", match_metadata_view="m")
