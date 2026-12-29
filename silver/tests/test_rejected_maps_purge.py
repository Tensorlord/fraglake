"""Rejected maps with unusable rows are removed from every silver table.

Decision of the epic (user, 2026-11-04): a map rejected as ``partition_out_of_range`` or
``no_usable_round`` keeps one row in ``dq_rejected_maps`` and nothing in the other silver tables; a map
rejected as ``blank_clan_identity`` keeps its rows. ``no_usable_round`` is a map whose only round rows
have no winner and the round-end reason ``StillInProgress``, or a map with event rows and no round row
(spec story 1: every bronze map is in silver or listed with a rejection reason).
A map listed in the config as ``manually_rejected_maps`` gets its listed verdict: ``foreign_demo`` is purged the
same way; ``mislabelled_map_name`` (user decision of 2026-12-03: maps the HLTV per-map K-D matching
found mislabelled) keeps its rows and gold excludes it, and so does ``mislabelled_player_side`` (user decision
of 2026-12-05: 2395342/1 of 2026-06-21, where bronze labels one player with the opposing side from round 10).
``unresolved_player`` marks a map of a held match and purges nothing (user decision of 2026-12-21: a held match
is published and marked).

A window run judges the rows it still holds, so the rows of a purged map are left out of the one commit of
each table; a table the run does not write is purged afterwards. Both give the same rows.

The tests drive the real ``DuckDBRejectedMapsPipeline`` against tiny local Delta tables. Expected rows
are written down here from that decision, not taken from the code under test.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import re

import duckdb
import pyarrow as pa
import pytest
import yaml
from deltalake import DeltaTable, write_deltalake

from duckdb_golden_helpers import make_local_config
from silver.pipeline.duckdb_entity_pipelines import DuckDBRejectedMapsPipeline
from silver.pipeline.rejected_maps_purge import (
    PURGED_SILVER_TABLES,
    maps_predicate,
    purged_map_keys,
    rows_kept,
)
from silver.pipeline.run_outputs import open_run_outputs

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "silver" / "pipeline" / "config.yaml"
GOLD_KEYS_MODEL = REPO_ROOT / "gold" / "models" / "marts" / "gold" / "gold_rejected_maps_keys.sql"
DDL_PATH = REPO_ROOT / "silver" / "silver_schema.sql"

D1 = date(2026, 6, 1)
D2 = date(2026, 6, 2)
D_OUTSIDE = date(2026, 6, 10)

DECIDED = ("CTWin", 3)
EMPTY = ("StillInProgress", 0)

# (match_id, map_partition, match_date, [(round_end_reason_name, winner_team_id), ...], blank_clan)
MapSpec = Tuple[int, int, date, List[Tuple[str, int]], bool]


def _round_events(maps: List[MapSpec]) -> pa.Table:
    rows = []
    for match_id, partition, day, rounds, blank in maps:
        for number, (reason, winner) in enumerate(rounds, start=1):
            rows.append(
                {
                    "match_id": match_id,
                    "map_partition": partition,
                    "match_date": day,
                    "round_num": number,
                    "ct_clan_name": "" if blank else "ClanA",
                    "t_clan_name": "ClanB",
                    "winner_clan_name": "ClanB",
                    "winner_team_id": winner,
                    "round_end_reason_name": reason,
                    "map_incomplete": False,
                }
            )
    schema = pa.schema(
        [
            ("match_id", pa.int64()),
            ("map_partition", pa.int64()),
            ("match_date", pa.date32()),
            ("round_num", pa.int64()),
            ("ct_clan_name", pa.string()),
            ("t_clan_name", pa.string()),
            ("winner_clan_name", pa.string()),
            ("winner_team_id", pa.int64()),
            ("round_end_reason_name", pa.string()),
            ("map_incomplete", pa.bool_()),  # read by gold's shared exclusion model
        ]
    )
    return pa.Table.from_pylist(rows, schema=schema)


def _other_table(maps: List[MapSpec]) -> pa.Table:
    """A table that is not a rejected-maps source: one row per map and round."""
    return pa.table(
        {
            "match_id": pa.array([m[0] for m in maps], pa.int64()),
            "map_partition": pa.array([m[1] for m in maps], pa.int64()),
            "match_date": pa.array([m[2] for m in maps], pa.date32()),
            "payload": [f"{m[0]}:{m[1]}" for m in maps],
        }
    )


class _Lake:
    def __init__(self, root: Path):
        self.silver_root = root / "silver"
        self.bronze_root = root / "bronze"
        self.silver_root.mkdir()
        self.bronze_root.mkdir()
        self.config = make_local_config(self.bronze_root, self.silver_root)

    def write(self, name: str, table: pa.Table) -> None:
        write_deltalake(str(self.silver_root / name), table, mode="overwrite", partition_by=["match_date"])

    def keys(self, name: str) -> Set[Tuple[int, int]]:
        table = DeltaTable(str(self.silver_root / name)).to_pyarrow_table()
        return {(r["match_id"], r["map_partition"]) for r in table.to_pylist()}

    def verdicts(self) -> Set[Tuple[int, int, str]]:
        table = DeltaTable(str(self.silver_root / "dq_rejected_maps")).to_pyarrow_table()
        return {(int(r["match_id"]), r["map_partition"], r["rejection_reason"]) for r in table.to_pylist()}

    def list_manually_rejected(self, entries: List[dict]) -> None:
        self.config.get_entity_config("dq_rejected_maps").data_quality["manually_rejected_maps"] = entries

    def run(self, start: Optional[str], end: Optional[str]) -> DuckDBRejectedMapsPipeline:
        pipeline = DuckDBRejectedMapsPipeline(
            duckdb.connect(":memory:"), self.config, match_date_start=start, match_date_end=end
        )
        pipeline.run(write_output=True)
        return pipeline


@pytest.fixture()
def lake(tmp_path: Path) -> _Lake:
    return _Lake(tmp_path)


CLEAN = (1, 1, D1, [DECIDED, DECIDED], False)
OUT_OF_RANGE = (2, 80, D1, [DECIDED], False)
ONLY_PLACEHOLDER = (3, 1, D2, [EMPTY], False)
BLANK_CLAN = (4, 1, D2, [DECIDED], True)
PLACEHOLDER_AND_DECIDED = (5, 1, D2, [EMPTY, DECIDED], False)
OUTSIDE_WINDOW_OUT_OF_RANGE = (6, 80, D_OUTSIDE, [DECIDED], False)
ALL_MAPS = [CLEAN, OUT_OF_RANGE, ONLY_PLACEHOLDER, BLANK_CLAN, PLACEHOLDER_AND_DECIDED, OUTSIDE_WINDOW_OUT_OF_RANGE]


def _populate(lake: _Lake) -> None:
    lake.write("round_events", _round_events(ALL_MAPS))
    lake.write("match_metadata", _other_table(ALL_MAPS))
    lake.write("team_states", _other_table(ALL_MAPS))


def test_map_with_only_placeholder_rounds_is_rejected_as_no_usable_round(lake):
    _populate(lake)

    lake.run("2026-06-01", "2026-06-02")

    assert (3, 1, "no_usable_round") in lake.verdicts()


def test_map_with_a_decided_round_next_to_a_placeholder_is_not_rejected(lake):
    _populate(lake)

    lake.run("2026-06-01", "2026-06-02")

    assert not {v for v in lake.verdicts() if v[0] == 5}


def test_rows_of_out_of_range_and_no_usable_round_maps_are_removed_from_every_other_table(lake):
    _populate(lake)

    lake.run("2026-06-01", "2026-06-02")

    for table in ("round_events", "match_metadata", "team_states"):
        remaining = lake.keys(table)
        assert (2, 80) not in remaining, table
        assert (3, 1) not in remaining, table
    # the only trace of the two maps is the verdict row
    assert {(2, 80, "partition_out_of_range"), (3, 1, "no_usable_round")} <= lake.verdicts()


ORPHAN_EVENTS = (7, 1, D1, [], False)  # event rows and metadata, no round row at all


def _kill_events(maps: List[MapSpec]) -> pa.Table:
    """Clean kill rows (every clan filled in) for the given maps, with the columns the detection reads."""
    n = len(maps)
    return pa.table(
        {
            "match_id": pa.array([m[0] for m in maps], pa.int64()),
            "map_partition": pa.array([m[1] for m in maps], pa.int64()),
            "match_date": pa.array([m[2] for m in maps], pa.date32()),
            "killer_clan_name": ["ClanA"] * n,
            "victim_clan_name": ["ClanB"] * n,
            "killer_steam_id": pa.array([1] * n, pa.int64()),
            "victim_steam_id": pa.array([2] * n, pa.int64()),
            "killer_team_id": pa.array([2] * n, pa.int64()),
            "victim_team_id": pa.array([3] * n, pa.int64()),
            "is_suicide": [False] * n,
            "is_team_kill": [False] * n,
            "weapon": ["ak47"] * n,
        }
    )


def test_map_with_event_rows_and_no_round_row_is_rejected_and_purged_from_every_table(lake):
    maps = [CLEAN, ORPHAN_EVENTS]
    lake.write("round_events", _round_events([CLEAN]))
    lake.write("kill_events", _kill_events(maps))
    lake.write("match_metadata", _other_table(maps))

    lake.run("2026-06-01", "2026-06-02")

    assert lake.verdicts() == {(7, 1, "no_usable_round")}
    for table in ("kill_events", "match_metadata"):
        assert lake.keys(table) == {(1, 1)}, table  # the map with a round row stays, the orphan is gone
    assert lake.keys("round_events") == {(1, 1)}


def _foreign(match_id: int, partition: int, day: date) -> dict:
    return {
        "match_id": match_id,
        "map_partition": partition,
        "match_date": day.isoformat(),
        "rejection_reason": "foreign_demo",
        "reason": "demo of another match",
    }


def _mislabelled(match_id: int, partition: int, day: date, verdict: str = "mislabelled_map_name") -> dict:
    return {**_foreign(match_id, partition, day), "rejection_reason": verdict, "reason": "checked by hand"}


def _gold_rejected_keys(lake: _Lake) -> Set[Tuple[int, int]]:
    """The key set of gold's shared exclusion model, run over this lake's silver tables."""
    query = GOLD_KEYS_MODEL.read_text(encoding="utf-8").split("#}", maxsplit=1)[1]
    query = re.sub(r"\{\{\s*config\([^}]+\)\s*\}\}", "", query)
    for table in ("dq_rejected_maps", "round_events"):
        path = (lake.silver_root / table).as_posix()
        query = query.replace("{{ source('silver', '%s') }}" % table, f"delta_scan('{path}')")
    con = duckdb.connect(":memory:")
    return {(int(m), p) for m, p in con.execute(query).fetchall()}


def test_listed_map_is_rejected_as_foreign_demo_and_purged_from_every_table(lake):
    _populate(lake)
    lake.list_manually_rejected([_foreign(1, 1, D1)])

    lake.run("2026-06-01", "2026-06-02")

    assert (1, 1, "foreign_demo") in lake.verdicts()
    for table in ("round_events", "match_metadata", "team_states"):
        assert (1, 1) not in lake.keys(table), table


def test_unlisted_map_is_not_rejected_as_foreign_demo(lake):
    _populate(lake)
    lake.list_manually_rejected([_foreign(1, 1, D1)])

    lake.run("2026-06-01", "2026-06-02")

    assert {v for v in lake.verdicts() if v[2] == "foreign_demo"} == {(1, 1, "foreign_demo")}
    for table in ("round_events", "match_metadata", "team_states"):
        assert {(5, 1), (4, 1)} <= lake.keys(table), table


def test_listed_entry_with_another_date_or_partition_matches_nothing(lake):
    _populate(lake)
    lake.list_manually_rejected([_foreign(1, 1, D2), _foreign(1, 2, D1)])

    lake.run("2026-06-01", "2026-06-02")

    assert not {v for v in lake.verdicts() if v[2] == "foreign_demo"}
    assert (1, 1) in lake.keys("round_events")


def test_listed_map_of_a_date_outside_the_window_is_left_for_its_own_window(lake):
    _populate(lake)
    lake.list_manually_rejected([_foreign(6, 80, D_OUTSIDE)])

    lake.run("2026-06-01", "2026-06-02")

    assert not {v for v in lake.verdicts() if v[2] == "foreign_demo"}
    assert (6, 80) in lake.keys("round_events")


@pytest.mark.parametrize("verdict", ["mislabelled_map_name", "mislabelled_player_side"])
def test_listed_mislabelled_map_keeps_its_rows_and_gold_excludes_it(lake, verdict):
    _populate(lake)
    lake.list_manually_rejected([_mislabelled(1, 1, D1, verdict)])

    pipeline = lake.run("2026-06-01", "2026-06-02")

    assert (1, 1, verdict) in lake.verdicts()
    for table in ("round_events", "match_metadata", "team_states"):
        assert (1, 1) in lake.keys(table), table
    assert pipeline.stats["purged_maps"] == 2  # the out-of-range and the placeholder map only
    assert (1, 1) in _gold_rejected_keys(lake)
    assert (5, 1) not in _gold_rejected_keys(lake)


# The 11 maps of the task, at their silver match_date; the checked-in config_local.yaml lists them.
HLTV_KD_MISLABELLED_MAPS = [
    (2392569, 2, date(2026, 3, 28)),
    (2392719, 4, date(2026, 3, 29)),
    (2392341, 2, date(2026, 4, 1)),
    (2393061, 2, date(2026, 4, 5)),
    (2393303, 2, date(2026, 4, 21)),
    (2393589, 2, date(2026, 4, 29)),
    (2393825, 3, date(2026, 5, 10)),
    (2395783, 1, date(2026, 7, 17)),
    (2396723, 1, date(2026, 8, 26)),
    (2397376, 2, date(2026, 8, 30)),
    (2397550, 3, date(2026, 9, 4)),
]


def test_the_11_hltv_kd_mislabelled_maps_are_excluded_from_gold_and_keep_their_silver_rows(lake):
    listed = [(m, p, day, [DECIDED, DECIDED], False) for m, p, day in HLTV_KD_MISLABELLED_MAPS]
    control = (2392569, 1, date(2026, 3, 28), [DECIDED, DECIDED], False)  # another map of a listed match
    maps = listed + [control]
    lake.write("round_events", _round_events(maps))
    lake.write("match_metadata", _other_table(maps))
    lake.write("team_states", _other_table(maps))

    pipeline = lake.run("2026-03-01", "2026-09-30")  # the checked-in list, no override

    expected = {(m, p) for m, p, _ in HLTV_KD_MISLABELLED_MAPS}
    assert lake.verdicts() == {(m, p, "mislabelled_map_name") for m, p in expected}
    assert _gold_rejected_keys(lake) == expected
    for table in ("round_events", "match_metadata", "team_states"):
        assert lake.keys(table) == expected | {(2392569, 1)}, table
    assert pipeline.stats["purged_maps"] == 0


def test_the_mislabelled_player_side_map_2395342_1_is_excluded_from_gold_and_keeps_its_silver_rows(lake):
    day = date(2026, 6, 21)
    listed = (2395342, 1, day, [DECIDED, DECIDED], False)
    control = (2395342, 2, day, [DECIDED, DECIDED], False)  # another map of the same match
    maps = [listed, control]
    lake.write("round_events", _round_events(maps))
    lake.write("match_metadata", _other_table(maps))
    lake.write("team_states", _other_table(maps))

    pipeline = lake.run("2026-06-21", "2026-06-21")  # the checked-in list, no override

    assert lake.verdicts() == {(2395342, 1, "mislabelled_player_side")}
    assert _gold_rejected_keys(lake) == {(2395342, 1)}
    for table in ("round_events", "match_metadata", "team_states"):
        assert lake.keys(table) == {(2395342, 1), (2395342, 2)}, table
    assert pipeline.stats["purged_maps"] == 0


def test_blank_clan_map_keeps_its_rows(lake):
    _populate(lake)

    lake.run("2026-06-01", "2026-06-02")

    assert (4, 1, "blank_clan_identity") in lake.verdicts()
    for table in ("round_events", "match_metadata", "team_states"):
        assert (4, 1) in lake.keys(table), table


def test_clean_maps_and_maps_outside_the_window_are_untouched(lake):
    _populate(lake)

    lake.run("2026-06-01", "2026-06-02")

    for table in ("round_events", "match_metadata", "team_states"):
        remaining = lake.keys(table)
        assert {(1, 1), (5, 1), (4, 1)} <= remaining, table
        assert (6, 80) in remaining, table  # a map of a date outside the window is not this run's business
    assert not {v for v in lake.verdicts() if v[0] == 6}


def test_purge_reports_what_it_removed(lake):
    _populate(lake)

    pipeline = lake.run("2026-06-01", "2026-06-02")

    assert pipeline.stats["purged_maps"] == 2
    assert pipeline.stats["purged_rows_by_table"]["match_metadata"] == 2
    assert pipeline.stats["purged_rows_by_table"]["round_events"] == 2  # one round of map 2, one placeholder of map 3


def test_wide_table_with_map_partition_beyond_the_statistics_columns_is_purged(lake):
    # delta-rs refuses a delete predicate on a column outside the first 32 (statistics) columns; the silver
    # event tables are wide, so the purge must work on a table whose map_partition is its 40th column.
    wide = _other_table(ALL_MAPS)
    filler = {f"c{number:02d}": pa.array([number] * wide.num_rows, pa.int64()) for number in range(38)}
    columns = {"match_id": wide["match_id"], **filler, "map_partition": wide["map_partition"], "match_date": wide["match_date"]}
    lake.write("round_events", _round_events(ALL_MAPS))
    lake.write("player_event_states", pa.table(columns))

    pipeline = lake.run("2026-06-01", "2026-06-02")

    assert pipeline.stats["purged_rows_by_table"]["player_event_states"] == 2
    assert (2, 80) not in lake.keys("player_event_states")
    assert (3, 1) not in lake.keys("player_event_states")
    assert {(1, 1), (4, 1), (5, 1), (6, 80)} <= lake.keys("player_event_states")


def test_second_purge_of_the_same_maps_changes_nothing(lake):
    _populate(lake)
    lake.run("2026-06-01", "2026-06-02")
    version_before = DeltaTable(str(lake.silver_root / "match_metadata")).version()

    lake.run("2026-06-01", "2026-06-02")

    assert DeltaTable(str(lake.silver_root / "match_metadata")).version() == version_before


def test_partition_whose_rows_all_belong_to_purged_maps_is_emptied(lake):
    lake.write("round_events", _round_events([OUT_OF_RANGE]))
    lake.write("match_metadata", _other_table([OUT_OF_RANGE]))

    lake.run(None, None)

    assert lake.keys("match_metadata") == set()
    assert lake.keys("round_events") == set()


def test_tables_not_written_yet_are_skipped(lake):
    lake.write("round_events", _round_events([OUT_OF_RANGE]))

    pipeline = lake.run(None, None)

    assert pipeline.stats["purged_rows_by_table"] == {"round_events": 1}
    assert lake.verdicts() == {(2, 80, "partition_out_of_range")}


def test_retried_partition_rewrite_keeps_the_rows_of_the_clean_maps(lake, monkeypatch):
    # The rewrite streams the kept rows into delta-rs. A transient failure after the stream was consumed (a
    # dropped upload, a commit conflict) is retried; the retry must stream the rows again, not the used-up
    # reader, which would commit an overwrite of the date with no rows.
    import deltalake

    _populate(lake)
    real_write = deltalake.write_deltalake
    failures: List[str] = []

    def write_that_fails_once_after_reading_the_stream(path, data, **kwargs):
        # The run's commits stream too; only a rewrite of a purged table is failed.
        purged = Path(str(path).rstrip("/")).name in PURGED_SILVER_TABLES
        if isinstance(data, pa.RecordBatchReader) and purged and not failures:
            data.read_all()
            failures.append(str(path))
            raise OSError("connection reset during upload")
        return real_write(path, data, **kwargs)

    monkeypatch.setattr(deltalake, "write_deltalake", write_that_fails_once_after_reading_the_stream)

    lake.run("2026-06-01", "2026-06-02")

    assert len(failures) == 1
    for table in ("round_events", "match_metadata", "team_states"):
        remaining = lake.keys(table)
        assert {(1, 1), (4, 1), (5, 1)} <= remaining, table
        assert (2, 80) not in remaining and (3, 1) not in remaining, table


def _table_state(path: Path) -> Tuple[int, Set[Tuple[int, int]]]:
    table = DeltaTable(str(path))
    return table.version(), {(r["match_id"], r["map_partition"]) for r in table.to_pyarrow_table().to_pylist()}


def test_run_with_an_output_path_purges_that_prefix_and_leaves_the_configured_prefix_alone(lake, tmp_path):
    # run_silver_window.sh writes a scratch run to --output while the config names the real silver prefix.
    # The verdict is detected from, and the purge deletes in, the prefix the run wrote to.
    _populate(lake)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    for name, table in (
        ("round_events", _round_events(ALL_MAPS)),
        ("match_metadata", _other_table(ALL_MAPS)),
        ("team_states", _other_table(ALL_MAPS)),
    ):
        write_deltalake(str(scratch / name), table, mode="overwrite", partition_by=["match_date"])
    configured_before = {name: _table_state(lake.silver_root / name) for name in ("round_events", "match_metadata", "team_states")}
    assert not (lake.silver_root / "dq_rejected_maps").exists()

    pipeline = DuckDBRejectedMapsPipeline(
        duckdb.connect(":memory:"), lake.config, match_date_start="2026-06-01", match_date_end="2026-06-02"
    )
    pipeline.run(write_output=True, output_path=str(scratch))

    for name, before in configured_before.items():
        assert _table_state(lake.silver_root / name) == before, f"configured prefix changed: {name}"
    assert not (lake.silver_root / "dq_rejected_maps").exists()
    verdicts = DeltaTable(str(scratch / "dq_rejected_maps")).to_pyarrow_table().to_pylist()
    assert {(int(r["match_id"]), r["map_partition"], r["rejection_reason"]) for r in verdicts} == {
        (2, 80, "partition_out_of_range"),
        (3, 1, "no_usable_round"),
        (4, 1, "blank_clan_identity"),
    }
    for name in configured_before:
        _, remaining = _table_state(scratch / name)
        assert (2, 80) not in remaining and (3, 1) not in remaining, name
        assert {(1, 1), (4, 1), (5, 1)} <= remaining, name
    assert pipeline.stats["purged_rows_by_table"]["match_metadata"] == 2


def test_purge_table_list_is_the_set_of_silver_tables_of_the_pipeline_config():
    entities = set(yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))["entities"])
    tables = (entities - {"bomb_events", "dq_rejected_maps"}) | {
        "bomb_pickup_drop_events",
        "bomb_plant_events",
        "bomb_defuses",
    }
    assert set(PURGED_SILVER_TABLES) == tables
    assert len(PURGED_SILVER_TABLES) == len(set(PURGED_SILVER_TABLES))


def test_reference_ddl_declares_every_silver_table_of_the_pipeline():
    ddl = DDL_PATH.read_text(encoding="utf-8")
    declared = re.findall(r"^CREATE TABLE main\.silver\.(\w+) \(", ddl, re.MULTILINE)

    # Besides the purged tables: the rejected maps themselves, the two records of deferred matches and the
    # record of the dates of unfinished window runs, whose rows are no rows of a map.
    assert sorted(declared) == sorted(
        (
            *PURGED_SILVER_TABLES,
            "dq_rejected_maps",
            "deferred_match_maps",
            "deferred_match_history",
            "unfinished_window_dates",
        )
    )


def test_only_the_unusable_reasons_select_maps_for_the_purge():
    rows = [
        {"match_id": 1, "map_partition": 80, "match_date": D1, "rejection_reason": "partition_out_of_range"},
        {"match_id": 2, "map_partition": 1, "match_date": D1, "rejection_reason": "no_usable_round"},
        {"match_id": 3, "map_partition": 1, "match_date": D1, "rejection_reason": "blank_clan_identity"},
        {"match_id": 4, "map_partition": 1, "match_date": D1, "rejection_reason": "foreign_demo"},
        {"match_id": 5, "map_partition": 1, "match_date": D1, "rejection_reason": "mislabelled_map_name"},
        {"match_id": 6, "map_partition": 1, "match_date": D1, "rejection_reason": "mislabelled_player_side"},
        {"match_id": 7, "map_partition": 1, "match_date": D1, "rejection_reason": "unresolved_player"},
        # a held match: the mark neither saves its unusable map nor takes its other map along
        {"match_id": 2, "map_partition": 1, "match_date": D1, "rejection_reason": "unresolved_player"},
        {"match_id": 2, "map_partition": 2, "match_date": D1, "rejection_reason": "unresolved_player"},
    ]
    assert purged_map_keys(rows) == [(1, 80, D1), (2, 1, D1), (4, 1, D1)]


@pytest.mark.parametrize(
    "match_id, expected",
    [
        (2392620, "(match_id = 2392620 AND map_partition = 80)"),
        ("M'1", "(match_id = 'M''1' AND map_partition = 80)"),
    ],
)
def test_maps_predicate_quotes_string_ids_and_leaves_numbers(match_id, expected):
    assert maps_predicate([(match_id, 80, D1)]) == expected


# ---------------------------------------------------------------------------
# A window run: the rows of purged maps are never written
# ---------------------------------------------------------------------------


def _run_holding(lake: _Lake, tables: Dict[str, pa.Table], start: str = "2026-06-01", end: str = "2026-06-02"):
    """A window run as the runner makes it: ``tables`` are held by the run and committed after the verdicts."""
    with open_run_outputs(match_date_start=start, match_date_end=end) as outputs:
        for name, table in tables.items():
            path = lake.config.get_silver_table_path(name)
            outputs.table(path, owner=name, partition_by=["match_date"]).append(table)
        pipeline = DuckDBRejectedMapsPipeline(
            duckdb.connect(":memory:"),
            lake.config,
            match_date_start=start,
            match_date_end=end,
            run_outputs=outputs,
        )
        pipeline.run(write_output=True)
        outputs.commit().raise_first()
    return pipeline


def _window_tables(maps: List[MapSpec]) -> Dict[str, pa.Table]:
    return {"round_events": _round_events(maps), "match_metadata": _other_table(maps), "team_states": _other_table(maps)}


def _sorted_rows(lake: _Lake, name: str) -> List[str]:
    rows = DeltaTable(str(lake.silver_root / name)).to_pyarrow_table().to_pylist()
    return sorted(repr(sorted(row.items())) for row in rows)


def _version(lake: _Lake, name: str) -> int:
    return DeltaTable(str(lake.silver_root / name)).version()


WINDOW_MAPS = [CLEAN, OUT_OF_RANGE, ONLY_PLACEHOLDER, BLANK_CLAN, PLACEHOLDER_AND_DECIDED]
KEPT_OF_WINDOW = {(1, 1), (4, 1), (5, 1)}


def test_a_window_run_writes_the_rows_of_write_then_purge_with_one_commit_per_table(lake, tmp_path):
    (tmp_path / "purged").mkdir()
    purged = _Lake(tmp_path / "purged")
    built = _window_tables(WINDOW_MAPS)
    for name, table in built.items():
        purged.write(name, table)
    purged.run("2026-06-01", "2026-06-02")

    pipeline = _run_holding(lake, _window_tables(WINDOW_MAPS))

    for name in built:
        assert _version(lake, name) == 0, name
        assert lake.keys(name) == KEPT_OF_WINDOW, name
        assert _sorted_rows(lake, name) == _sorted_rows(purged, name), name
    assert lake.verdicts() == purged.verdicts()
    assert pipeline.stats["purged_maps"] == 2
    assert pipeline.stats["purged_rows_by_table"] == {"round_events": 2, "match_metadata": 2, "team_states": 2}


def test_a_window_run_replaces_what_the_window_held_in_one_commit(lake):
    for name, table in _window_tables(ALL_MAPS).items():
        lake.write(name, table)  # an earlier build, before the maps were rejected

    _run_holding(lake, _window_tables(WINDOW_MAPS))

    for name in ("round_events", "match_metadata", "team_states"):
        assert _version(lake, name) == 1, name
        assert lake.keys(name) == KEPT_OF_WINDOW | {(6, 80)}, name  # (6, 80) is outside the window


@pytest.mark.parametrize("built_before", [False, True], ids=["new-table", "existing-table"])
def test_a_date_whose_maps_are_all_rejected_ends_empty(lake, built_before):
    if built_before:
        lake.write("match_metadata", _other_table([CLEAN]))

    _run_holding(lake, _window_tables([OUT_OF_RANGE]))

    assert lake.keys("match_metadata") == set()
    assert _version(lake, "match_metadata") == (1 if built_before else 0)


def test_a_table_the_run_does_not_write_is_still_purged(lake):
    lake.write("team_states", _other_table(WINDOW_MAPS))  # for example the table of an entity that failed
    held = _window_tables(WINDOW_MAPS)
    del held["team_states"]

    pipeline = _run_holding(lake, held)

    assert lake.keys("team_states") == KEPT_OF_WINDOW
    assert _version(lake, "match_metadata") == 0
    assert pipeline.stats["purged_rows_by_table"] == {"round_events": 2, "match_metadata": 2, "team_states": 2}


def test_rows_kept_are_the_rows_outside_the_maps_of_the_keys():
    rows = [(1, 1, D1), (1, 2, D1), (1, 1, D2), (2, 80, D1), (2, 1, D1), (3, 1, D1)]
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([r[0] for r in rows], pa.int64()),
            pa.array([r[1] for r in rows], pa.int64()),
            pa.array([r[2] for r in rows], pa.date32()),
        ],
        names=["match_id", "map_partition", "match_date"],
    )

    mask = rows_kept([(2, 80, D1), (1, 1, D1)], batch)

    kept = [row for row, keep in zip(rows, mask.to_pylist()) if keep]
    assert kept == [(1, 2, D1), (1, 1, D2), (2, 1, D1), (3, 1, D1)]
