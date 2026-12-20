"""Maps whose bronze holds round rows but no state rows are rejected as ``no_state_tables``.

Smoke round 2 finding 4: bronze of 2392240/1 holds ``round_events`` and ``kill_events`` but no ``team_states`` and no
``player_states``; gold built player rows for it but no team rows and no map outcome. The user chose a rule
(2026-11-18): silver rejects a map whose bronze has no state tables and purges its rows like ``foreign_demo``.

Expected outcomes are written down from that rule, not taken from the code: only the complete absence of both state
tables from bronze rejects a map; state rows for some rounds only, or for one of the two tables only, do not. The tests
drive the real ``DuckDBRejectedMapsPipeline`` against tiny local Delta tables.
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
from silver.pipeline.rejected_maps_dq import NO_STATE_TABLES_REASON, build_dq_rejected_maps_select_sql
from silver.pipeline.rejected_maps_purge import PURGED_REASONS

DAY = date(2026, 6, 1)
OTHER_DAY = date(2026, 6, 10)

MapKey = Tuple[int, int]
Key = Tuple[int, int, date]  # match_id, map_partition, match_date

WITH_STATES: Key = (1, 1, DAY)
WITHOUT_STATES: Key = (2, 1, DAY)
ONLY_TEAM_STATES: Key = (3, 1, DAY)
ONLY_PLAYER_STATES: Key = (4, 1, DAY)
SOME_ROUNDS_EMPTY: Key = (5, 2, DAY)  # state rows for round 1 only, silver holds rounds 1..3
BO1_PARTITION_ZERO: Key = (6, 1, DAY)  # bronze numbers a single-map demo 0, silver 1


def _keys_table(
    keys: List[Key],
    extra: Optional[Dict[str, list]] = None,
    partition_overrides: Optional[Dict[MapKey, int]] = None,
) -> pa.Table:
    overrides = partition_overrides or {}
    columns = {
        "match_id": pa.array([k[0] for k in keys], pa.int64()),
        "map_partition": pa.array([overrides.get((k[0], k[1]), k[1]) for k in keys], pa.int64()),
        "match_date": pa.array([k[2] for k in keys], pa.date32()),
    }
    for name, values in (extra or {}).items():
        columns[name] = pa.array(values)
    return pa.table(columns)


def _silver_round_events(keys: List[Key], rounds: int = 3) -> pa.Table:
    """Decided, clean silver rounds (what the clan and no-usable-round legs read)."""
    rows = [
        {"match_id": m, "map_partition": p, "match_date": d, "round_num": number, "winner_team_id": 3,
         "round_end_reason_name": "CTWin", "ct_clan_name": "A", "t_clan_name": "B", "winner_clan_name": "A"}
        for m, p, d in keys
        for number in range(1, rounds + 1)
    ]
    return pa.Table.from_pylist(rows)


class _Lake:
    def __init__(self, root: Path):
        self.silver_root = root / "silver"
        self.bronze_root = root / "bronze"
        self.silver_root.mkdir()
        self.bronze_root.mkdir()
        self.config = make_local_config(self.bronze_root, self.silver_root)

    def build(
        self,
        maps: List[Key],
        team_states: List[Key],
        player_states: List[Key],
        bronze_partition_overrides: Optional[Dict[MapKey, int]] = None,
    ) -> None:
        self._silver("round_events", _silver_round_events(maps))
        self._silver("team_states", _keys_table(maps))
        self._silver("match_metadata", _keys_table(maps, {"tick_base_reset": [False] * len(maps)}))
        write_bronze_table(
            self.bronze_root, "team_states",
            _keys_table(team_states, {"round_num": [1] * len(team_states)}, bronze_partition_overrides))
        write_bronze_table(
            self.bronze_root, "player_states",
            _keys_table(player_states, {"round_num": [1] * len(player_states)}, bronze_partition_overrides))

    def _silver(self, name: str, table: pa.Table) -> None:
        write_deltalake(str(self.silver_root / name), table, mode="overwrite", partition_by=["match_date"])

    def silver_keys(self, name: str) -> Set[MapKey]:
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


def _populate(lake: _Lake) -> None:
    maps = [WITH_STATES, WITHOUT_STATES, ONLY_TEAM_STATES, ONLY_PLAYER_STATES, SOME_ROUNDS_EMPTY]
    lake.build(
        maps,
        team_states=[WITH_STATES, ONLY_TEAM_STATES, SOME_ROUNDS_EMPTY],
        player_states=[WITH_STATES, ONLY_PLAYER_STATES, SOME_ROUNDS_EMPTY],
    )


def test_reason_is_a_purged_reason():
    assert NO_STATE_TABLES_REASON == "no_state_tables"
    assert NO_STATE_TABLES_REASON in PURGED_REASONS


def test_only_the_map_without_any_state_row_is_rejected(lake):
    _populate(lake)

    lake.run()

    assert lake.verdicts() == {(2, 1, "no_state_tables")}


def test_map_with_state_rows_for_some_rounds_only_is_not_rejected(lake):
    # silver holds rounds 1..3 of map (5, 2); bronze state rows exist for round 1 only
    _populate(lake)

    lake.run()

    assert (5, 2) in lake.silver_keys("round_events")
    assert not {v for v in lake.verdicts() if v[:2] == (5, 2)}


def test_map_with_only_one_of_the_two_state_tables_is_not_rejected(lake):
    _populate(lake)

    lake.run()

    assert not {v for v in lake.verdicts() if v[:2] in {(3, 1), (4, 1)}}


def test_rows_of_the_rejected_map_are_removed_from_every_other_silver_table(lake):
    _populate(lake)

    lake.run()

    for table in ("round_events", "match_metadata", "team_states"):
        assert (2, 1) not in lake.silver_keys(table), table
    assert {(1, 1), (3, 1), (4, 1), (5, 2)} <= lake.silver_keys("round_events")


def test_bronze_partition_zero_matches_silver_partition_one(lake):
    # a single-map demo is partition 0 in bronze and 1 in silver; it has state rows, so it is not rejected
    lake.build(
        [BO1_PARTITION_ZERO, WITHOUT_STATES],
        team_states=[BO1_PARTITION_ZERO],
        player_states=[BO1_PARTITION_ZERO],
        bronze_partition_overrides={(6, 1): 0},
    )

    lake.run()

    assert lake.verdicts() == {(2, 1, "no_state_tables")}


def test_map_of_a_date_outside_the_window_is_left_for_its_own_window(lake):
    other = (2, 1, OTHER_DAY)
    lake.build([WITH_STATES, other], team_states=[WITH_STATES], player_states=[WITH_STATES])

    lake.run()

    assert not lake.verdicts()
    assert (2, 1) in lake.silver_keys("round_events")


def test_state_rows_of_another_date_do_not_count_for_the_window(lake):
    # bronze state rows of map (2, 1) exist on the other date only; the map of DAY has none in its window
    other = (2, 1, OTHER_DAY)
    lake.build([WITH_STATES, WITHOUT_STATES], team_states=[WITH_STATES, other], player_states=[WITH_STATES, other])

    lake.run()

    assert lake.verdicts() == {(2, 1, "no_state_tables")}


def test_run_without_a_window_judges_every_date(lake):
    other = (2, 1, OTHER_DAY)
    lake.build([WITH_STATES, other], team_states=[WITH_STATES], player_states=[WITH_STATES])

    lake.run(start=None, end=None)

    assert lake.verdicts() == {(2, 1, "no_state_tables")}


def test_run_with_unreadable_bronze_state_table_skips_the_check(lake):
    _populate(lake)
    shutil.rmtree(lake.bronze_root / "player_states")

    pipeline = lake.run()

    assert not lake.verdicts()
    assert pipeline.stats["state_tables"]["checked"] is False
    assert (2, 1) in lake.silver_keys("round_events")


def test_window_without_any_bronze_state_row_is_not_judged(lake):
    # bronze state rows exist for another date only: the window has none, which does not say the maps lost them
    lake.build([WITH_STATES, WITHOUT_STATES], team_states=[(9, 1, OTHER_DAY)], player_states=[(9, 1, OTHER_DAY)])

    pipeline = lake.run()

    assert not lake.verdicts()
    assert pipeline.stats["state_tables"]["checked"] is False
    assert {(1, 1), (2, 1)} <= lake.silver_keys("round_events")


def test_checked_run_reports_it(lake):
    _populate(lake)

    pipeline = lake.run()

    assert pipeline.stats["state_tables"]["checked"] is True


def test_sql_has_the_leg_only_with_both_inputs_and_round_events():
    views = {"round_events": "r"}
    assert "no_state_tables" not in build_dq_rejected_maps_select_sql(source_views=views)
    assert "no_state_tables" not in build_dq_rejected_maps_select_sql(
        source_views=views, bronze_team_states_view="t")
    assert "no_state_tables" in build_dq_rejected_maps_select_sql(
        source_views=views, bronze_team_states_view="t", bronze_player_states_view="p")
    assert "no_state_tables" not in build_dq_rejected_maps_select_sql(
        source_views={"kill_events": "k"}, bronze_team_states_view="t", bronze_player_states_view="p")
