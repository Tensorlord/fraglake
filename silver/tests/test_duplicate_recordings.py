"""Maps whose demo is also filed under another map key are rejected as ``duplicate_recording``.

Expected outcomes are written down from the task, not taken from the code: two map keys with the same kill
sequence in bronze hold one game; the key whose demo clans do not carry its HLTV teams goes; when both carry them,
the later carrier goes; of two partitions of one match, the one whose map name the kill layout rejects goes; when
that evidence cannot decide, both stay and the run says so. A map name that the kill layout rejects is reported,
duplicate or not; a map that is not rejected as a duplicate gets the ``mislabelled_map_name`` verdict, which keeps its
silver rows. A map rejected as a duplicate carries only ``duplicate_recording``.

The tests drive the real ``DuckDBRejectedMapsPipeline`` against tiny local Delta tables. A "game" is a number that
fixes the ticks and victims of its kills; a "layout" is the region of the map where they happen.
"""

from __future__ import annotations

import logging
import shutil
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import List, Optional, Set, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from duckdb_golden_helpers import make_local_config, write_bronze_table
from silver.pipeline.duckdb_entity_pipelines import DuckDBRejectedMapsPipeline
from silver.pipeline.duplicate_recordings import RecordedMap, choose_duplicate_keys, group_keys_by_game
from silver.pipeline.map_layout import LAYOUT_COLUMNS, map_layout_sql
from silver.pipeline.rejected_maps_dq import (
    DUPLICATE_RECORDING_REASON,
    MISLABELLED_MAP_NAME_REASON,
    build_dq_rejected_maps_select_sql,
)
from silver.pipeline.rejected_maps_purge import PURGED_REASONS, purged_map_keys

DUPLICATE = "duplicate_recording"
MISLABELLED = "mislabelled_map_name"

DAY = date(2026, 6, 1)
LATER_DAY = date(2026, 6, 10)
BOTH_DAYS = (DAY.isoformat(), LATER_DAY.isoformat())

# Where the kills of a layout happen: two regions far apart, as two maps of the game are.
LAYOUT_ORIGINS = {"a": (0.0, 0.0), "b": (8000.0, -6000.0)}
OWN_CLANS = ("Alpha", "Bravo")


@pytest.fixture(autouse=True)
def _shared_package(monkeypatch):
    monkeypatch.setenv("CS_IDENTITY_PACKAGE_PATH", str(Path(__file__).resolve().parents[2] / "pipeline"))


@dataclass(frozen=True)
class Demo:
    """The demo bronze holds under one map key."""

    match_id: int
    partition: int = 1
    game: int = 1
    day: date = DAY
    teams: Tuple[str, str] = ("Alpha", "Bravo")  # the HLTV teams of the match it is filed under
    clans: Tuple[str, str] = OWN_CLANS  # the clan names the demo carries
    map_name: str = "unknown"
    layout: str = "a"
    kills: int = 60
    ingest_date: date = date(2026, 6, 12)

    @property
    def silver_key(self) -> Tuple[int, int]:
        return (self.match_id, 1 if self.partition == 0 else self.partition)


def _foreign(match_id: int = 200, **changes) -> Demo:
    """Match "Gamma vs Delta" holding the demo of Alpha vs Bravo."""
    return Demo(match_id, teams=("Gamma", "Delta"), **changes)


def _references() -> List[Demo]:
    """Twenty ordinary maps per name, which give each name its reference layout."""
    return [
        Demo(1000 + 100 * index + number, game=1000 + 100 * index + number, map_name=f"de_{layout}", layout=layout)
        for index, layout in enumerate(sorted(LAYOUT_ORIGINS))
        for number in range(20)
    ]


def _kill_rows(demo: Demo) -> List[dict]:
    x, y = LAYOUT_ORIGINS[demo.layout]
    return [
        {
            "match_id": demo.match_id,
            "map_partition": demo.partition,
            "ingest_date": demo.ingest_date,
            "match_date": demo.day,
            "tick": 100000 * demo.game + 64 * index,
            "victim_steam_id": 76561198000000000 + 100 * demo.game + index % 10,
            "killer_clan_name": demo.clans[index % 2],
            "victim_clan_name": demo.clans[(index + 1) % 2],
            "team1_name": demo.teams[0],
            "team2_name": demo.teams[1],
            "map_name": demo.map_name,
            "round_num": 1 + index // 7,
            "victim_pos": {"x": x + 10.0 * index, "y": y + 10.0 * index, "z": 0.0},
        }
        for index in range(demo.kills)
    ]


KILL_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()), ("map_partition", pa.int64()), ("ingest_date", pa.date32()),
        ("match_date", pa.date32()), ("tick", pa.int64()), ("victim_steam_id", pa.int64()),
        ("killer_clan_name", pa.string()), ("victim_clan_name", pa.string()), ("team1_name", pa.string()),
        ("team2_name", pa.string()), ("map_name", pa.string()), ("round_num", pa.int64()),
        ("victim_pos", pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])),
    ]
)


class _Lake:
    def __init__(self, root: Path):
        self.silver_root = root / "silver"
        self.bronze_root = root / "bronze"
        self.silver_root.mkdir()
        self.bronze_root.mkdir()
        self.config = make_local_config(self.bronze_root, self.silver_root)

    def build(self, *demos: Demo) -> None:
        rows = [row for demo in demos for row in _kill_rows(demo)]
        write_bronze_table(self.bronze_root, "kill_events", pa.Table.from_pylist(rows, schema=KILL_SCHEMA))
        keys = sorted({(*demo.silver_key, demo.day) for demo in demos})
        base = [{"match_id": m, "map_partition": p, "match_date": d} for m, p, d in keys]
        # one decided, clean round per map
        self._write(
            "round_events",
            [
                {**row, "winner_team_id": 3, "round_end_reason_name": "CTWin", "ct_clan_name": "A",
                 "t_clan_name": "B", "winner_clan_name": "A"}
                for row in base
            ],
        )
        self._write("team_states", base)
        self._write("match_metadata", base)

    def _write(self, name: str, rows: List[dict]) -> None:
        write_deltalake(
            str(self.silver_root / name), pa.Table.from_pylist(rows), mode="overwrite", partition_by=["match_date"]
        )

    def keys(self, name: str) -> Set[Tuple[int, int]]:
        table = DeltaTable(str(self.silver_root / name)).to_pyarrow_table()
        return {(int(r["match_id"]), r["map_partition"]) for r in table.to_pylist()}

    def verdicts(self) -> Set[Tuple[int, int, str]]:
        table = DeltaTable(str(self.silver_root / "dq_rejected_maps")).to_pyarrow_table()
        return {(int(r["match_id"]), r["map_partition"], r["rejection_reason"]) for r in table.to_pylist()}

    def rejected(self) -> Set[Tuple[int, int]]:
        """The keys rejected as duplicate recordings."""
        verdicts = self.verdicts()
        assert {reason for _, _, reason in verdicts} <= {DUPLICATE, MISLABELLED}
        return {(match_id, partition) for match_id, partition, reason in verdicts if reason == DUPLICATE}

    def run(self, window: Tuple[Optional[str], Optional[str]] = BOTH_DAYS) -> DuckDBRejectedMapsPipeline:
        pipeline = DuckDBRejectedMapsPipeline(
            duckdb.connect(":memory:"), self.config, match_date_start=window[0], match_date_end=window[1]
        )
        pipeline.run(write_output=True)
        return pipeline


@pytest.fixture()
def lake(tmp_path: Path) -> _Lake:
    return _Lake(tmp_path)


def _report(pipeline: DuckDBRejectedMapsPipeline) -> dict:
    report = pipeline.stats["duplicate_recordings"]
    assert report["checked"] is True, report
    return report


def test_reason_is_a_purged_reason():
    assert DUPLICATE_RECORDING_REASON == DUPLICATE
    assert DUPLICATE_RECORDING_REASON in PURGED_REASONS


def test_mislabelled_map_name_is_a_reason_that_keeps_the_rows():
    assert MISLABELLED_MAP_NAME_REASON == MISLABELLED
    assert MISLABELLED_MAP_NAME_REASON not in PURGED_REASONS
    verdicts = [
        {"match_id": "700", "map_partition": 1, "match_date": DAY, "rejection_reason": MISLABELLED},
        {"match_id": "200", "map_partition": 1, "match_date": DAY, "rejection_reason": DUPLICATE},
    ]
    assert purged_map_keys(verdicts) == [("200", 1, DAY)]


# --- Which key goes ------------------------------------------------------------


@pytest.mark.parametrize(
    "genuine_day, foreign_day",
    [pytest.param(DAY, LATER_DAY, id="copy_dated_later"), pytest.param(LATER_DAY, DAY, id="copy_dated_earlier")],
)
def test_the_key_whose_clans_do_not_carry_its_teams_is_rejected(lake, genuine_day, foreign_day):
    lake.build(Demo(100, day=genuine_day), _foreign(day=foreign_day))

    report = _report(lake.run())

    assert lake.rejected() == {(200, 1)}
    assert report["duplicates"] == [{"keys": [(100, 1), (200, 1)], "rejected": [(200, 1)], "undecided": []}]


def test_a_copy_carrying_one_of_two_teams_goes_when_the_other_carries_both(lake):
    lake.build(Demo(100), Demo(200, teams=("Alpha", "Delta")))

    lake.run()

    assert lake.rejected() == {(200, 1)}


def test_team_affixes_do_not_make_a_demo_foreign(lake):
    lake.build(
        Demo(100, teams=("Alpha", "Bravo"), clans=("Team Alpha", "Bravo Esports"), day=LATER_DAY),
        _foreign(clans=("Team Alpha", "Bravo Esports")),
    )

    lake.run()

    assert lake.rejected() == {(200, 1)}


@pytest.mark.parametrize(
    "first, second, rejected",
    [
        pytest.param(Demo(300, day=DAY), Demo(301, day=LATER_DAY), (301, 1), id="later_date"),
        pytest.param(Demo(300, day=LATER_DAY), Demo(301, day=DAY), (300, 1), id="date_before_match_id"),
        pytest.param(Demo(300), Demo(301), (301, 1), id="same_date_higher_match_id"),
    ],
)
def test_when_both_matches_carry_both_teams_the_later_carrier_is_rejected(lake, first, second, rejected):
    lake.build(first, second)

    lake.run()

    assert lake.rejected() == {rejected}


@pytest.mark.parametrize("mislabelled", [1, 2])
def test_of_two_partitions_of_a_match_the_one_with_the_wrong_map_name_is_rejected(lake, mislabelled):
    names = {1: "de_a", 2: "de_a", mislabelled: "de_b"}
    lake.build(*_references(), *(Demo(400, partition=p, map_name=names[p], layout="a") for p in (1, 2)))

    report = _report(lake.run())

    # The rejected partition is both a duplicate and mislabelled: it carries the duplicate verdict only.
    assert lake.verdicts() == {(400, mislabelled, DUPLICATE)}
    assert [(m["match_id"], m["map_partition"], m["map_name"], m["layout_map_name"])
            for m in report["mislabelled_maps"]] == [(400, mislabelled, "de_b", "de_a")]


def test_foreign_copy_and_mislabelled_copy_of_one_game_are_both_rejected(lake):
    lake.build(
        *_references(),
        Demo(400, partition=1, map_name="de_a"),
        Demo(400, partition=2, map_name="de_b"),
        _foreign(map_name="de_a"),
    )

    lake.run()

    assert lake.verdicts() == {(400, 2, DUPLICATE), (200, 1, DUPLICATE)}


def test_the_kept_key_of_a_duplicate_game_whose_name_is_rejected_is_mislabelled(lake):
    lake.build(*_references(), Demo(100, map_name="de_b"), _foreign(map_name="de_b"))

    lake.run()

    assert lake.verdicts() == {(200, 1, DUPLICATE), (100, 1, MISLABELLED)}
    assert lake.keys("round_events") == {demo.silver_key for demo in _references()} | {(100, 1)}


@pytest.mark.parametrize(
    "demos",
    [
        pytest.param([Demo(400, partition=1), Demo(400, partition=2)], id="two_partitions_without_map_evidence"),
        pytest.param(
            [_foreign(500), Demo(600, teams=("Epsilon", "Zeta"))], id="no_match_carries_a_team"
        ),
    ],
)
def test_without_deciding_evidence_both_stay_and_the_run_says_so(lake, demos, caplog):
    lake.build(*demos)

    with caplog.at_level(logging.WARNING):
        report = _report(lake.run())

    keys = [demo.silver_key for demo in demos]
    assert lake.rejected() == set()
    assert report["duplicates"] == [{"keys": keys, "rejected": [], "undecided": keys}]
    assert "UNDECIDED duplicate recording" in caplog.text


# --- What is the same game ----------------------------------------------------


def test_different_games_are_not_duplicates(lake):
    lake.build(Demo(100, game=1), _foreign(game=2))

    report = _report(lake.run())

    assert lake.rejected() == set()
    assert report["duplicates"] == []


def test_two_ingest_copies_of_one_map_are_no_duplicate(lake):
    lake.build(Demo(100, ingest_date=date(2026, 6, 2)), Demo(100, ingest_date=date(2026, 6, 20)))

    report = _report(lake.run())

    assert report["duplicates"] == []


def test_bronze_partition_0_is_map_1(lake):
    lake.build(Demo(100), _foreign(partition=0))

    lake.run()

    assert lake.rejected() == {(200, 1)}


def test_partitions_0_and_1_of_a_match_are_one_map(lake):
    lake.build(Demo(100, partition=0, ingest_date=date(2026, 6, 2)), Demo(100, partition=1))

    report = _report(lake.run())

    assert report["duplicates"] == []


# --- Date windows, purge, report ----------------------------------------------


def test_the_two_keys_of_a_game_may_lie_in_different_windows(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))

    lake.run((LATER_DAY.isoformat(), LATER_DAY.isoformat()))

    assert lake.rejected() == {(200, 1)}


def test_a_rejected_key_outside_the_window_is_left_for_its_own_window(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))

    lake.run((DAY.isoformat(), DAY.isoformat()))

    assert lake.rejected() == set()
    assert (200, 1) in lake.keys("round_events")


def test_a_game_outside_the_window_is_not_reported(lake):
    lake.build(Demo(100), _foreign(), Demo(900, game=9, day=LATER_DAY))

    report = _report(lake.run((LATER_DAY.isoformat(), LATER_DAY.isoformat())))

    assert report["duplicates"] == []


def test_run_without_a_window_judges_every_date(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))

    lake.run((None, None))

    assert lake.rejected() == {(200, 1)}


def test_rows_of_the_rejected_map_are_removed_from_every_other_silver_table(lake):
    lake.build(Demo(100), _foreign())

    lake.run()

    for table in ("round_events", "match_metadata", "team_states"):
        assert lake.keys(table) == {(100, 1)}, table


def test_a_mislabelled_map_that_is_no_duplicate_gets_its_reason_and_keeps_its_rows(lake, caplog):
    lake.build(*_references(), Demo(700, map_name="de_b", layout="a"))

    with caplog.at_level(logging.WARNING):
        report = _report(lake.run())

    assert lake.verdicts() == {(700, 1, MISLABELLED)}
    for table in ("round_events", "match_metadata", "team_states"):
        assert (700, 1) in lake.keys(table), table
    assert report["mislabelled_maps"] == [
        {"match_id": 700, "map_partition": 1, "map_name": "de_b", "layout_map_name": "de_a"}
    ]
    assert "MISLABELLED map name: match 700 map 1" in caplog.text


def test_a_mislabelled_map_outside_the_window_is_not_judged_and_its_verdict_is_left_alone(lake):
    lake.build(*_references(), Demo(700, map_name="de_b", layout="a", day=LATER_DAY))

    lake.run((LATER_DAY.isoformat(), LATER_DAY.isoformat()))
    report = _report(lake.run((DAY.isoformat(), DAY.isoformat())))

    assert report["mislabelled_maps"] == []
    assert lake.verdicts() == {(700, 1, MISLABELLED)}


def test_a_mislabelled_map_outside_the_window_gets_no_verdict(lake):
    lake.build(*_references(), Demo(700, map_name="de_b", layout="a", day=LATER_DAY))

    lake.run((DAY.isoformat(), DAY.isoformat()))

    assert lake.verdicts() == set()


@pytest.mark.parametrize(
    "suspect",
    [
        pytest.param(Demo(700, map_name="de_b", layout="a", kills=59), id="too_few_kills"),
        pytest.param(Demo(700, map_name="unknown", layout="a"), id="no_name"),
        pytest.param(Demo(700, map_name="de_c", layout="a"), id="name_with_no_reference"),
    ],
)
def test_a_map_the_layout_cannot_judge_gets_no_verdict(lake, suspect):
    lake.build(*_references(), suspect)

    report = _report(lake.run())

    assert lake.verdicts() == set()
    assert report["mislabelled_maps"] == []


def test_run_without_readable_bronze_skips_the_check(lake):
    lake.build(Demo(100), _foreign())
    shutil.rmtree(lake.bronze_root / "kill_events")

    pipeline = lake.run()

    assert lake.verdicts() == set()
    assert pipeline.stats["duplicate_recordings"]["checked"] is False
    assert (200, 1) in lake.keys("round_events")


def test_sql_has_the_duplicate_leg_only_with_the_rejected_keys():
    views = {"round_events": "r"}
    assert "duplicate_recording" not in build_dq_rejected_maps_select_sql(source_views=views)
    assert "duplicate_recording" in build_dq_rejected_maps_select_sql(source_views=views, duplicate_keys_view="d")


def test_sql_has_the_mislabelled_leg_only_with_the_mislabelled_keys():
    views = {"round_events": "r"}
    assert MISLABELLED not in build_dq_rejected_maps_select_sql(source_views=views)
    assert MISLABELLED in build_dq_rejected_maps_select_sql(source_views=views, mislabelled_keys_view="m")


# --- The decision and the grouping on their own -------------------------------


def _recorded(match_id, partition=1, day=DAY, teams=2, name_rejected=False):
    return RecordedMap(match_id, partition, day, teams, name_rejected)


def test_a_partition_with_a_rejected_name_stays_when_it_is_the_only_one_of_its_match():
    verdict = choose_duplicate_keys([_recorded(1, name_rejected=True), _recorded(2, day=LATER_DAY)])

    assert verdict.rejected == ((2, 1),)
    assert verdict.undecided == ()


def test_matches_that_each_carry_one_team_stay_undecided():
    verdict = choose_duplicate_keys([_recorded(1, teams=1), _recorded(2, day=LATER_DAY, teams=1)])

    assert verdict.rejected == ()
    assert verdict.undecided == ((1, 1), (2, 1))


def test_keys_linked_through_different_sequences_form_one_game():
    pairs = [("x", (1, 1)), ("x", (2, 1)), ("y", (2, 1)), ("y", (3, 1)), ("z", (4, 1)), ("w", (5, 1)), ("w", (6, 1))]

    assert group_keys_by_game(pairs) == [((1, 1), (2, 1), (3, 1)), ((5, 1), (6, 1))]


# --- The kill-layout check of the map name ------------------------------------


def _judged(*demos: Demo, extra_rows: Tuple[dict, ...] = ()) -> dict:
    kill_rows = [row for demo in demos for row in _kill_rows(demo)]
    rows = [
        {**row, "victim_x": row["victim_pos"]["x"], "victim_y": row["victim_pos"]["y"]}
        for row in [*kill_rows, *extra_rows]
    ]
    table = pa.Table.from_pylist([{column: row[column] for column in LAYOUT_COLUMNS} for row in rows])
    con = duckdb.connect(":memory:")
    con.register("kills", table)
    result = con.execute(f"SELECT match_id, name_rejected FROM ({map_layout_sql('kills')}) AS layout").fetchall()
    return dict(result)


SUSPECT = Demo(700, map_name="de_b", layout="a")


def test_a_name_far_from_its_own_layout_and_close_to_another_is_rejected():
    judged = _judged(*_references(), SUSPECT)

    assert judged.pop(700) is True
    assert set(judged.values()) == {False}


@pytest.mark.parametrize(
    "suspect",
    [
        pytest.param(Demo(700, map_name="de_b", layout="a", kills=59), id="too_few_kills"),
        pytest.param(Demo(700, map_name="unknown", layout="a"), id="no_name"),
        pytest.param(Demo(700, map_name="de_c", layout="a"), id="name_with_no_reference"),
    ],
)
def test_a_map_the_layout_cannot_judge_is_left_out(suspect):
    assert 700 not in _judged(*_references(), suspect)


def test_warm_up_kills_do_not_count():
    warm_up = tuple({**row, "round_num": 0} for row in _kill_rows(Demo(700, game=2, layout="b", kills=300)))

    judged = _judged(*_references(), Demo(700, map_name="de_a", layout="a"), extra_rows=warm_up)

    assert judged[700] is False


def test_a_name_with_too_few_maps_is_no_reference():
    references = [demo for demo in _references() if not (demo.map_name == "de_a" and demo.match_id == 1000)]

    judged = _judged(*references, SUSPECT)

    assert judged[700] is False
