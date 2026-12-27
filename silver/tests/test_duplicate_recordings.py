"""Maps whose demo is also filed under another map key are rejected as ``duplicate_recording``.

Expected outcomes are written down from the task, not taken from the code: two map keys with the same kill
sequence in bronze hold one game; the key whose demo clans do not carry its HLTV teams goes; when both carry them,
the later carrier goes; of two partitions of one match, the one whose map name the kill layout rejects goes; when
that evidence cannot decide, both stay and the run says so. A map name that the kill layout rejects is reported,
duplicate or not; a map that is not rejected as a duplicate gets the ``mislabelled_map_name`` verdict, which keeps its
silver rows. A map rejected as a duplicate carries only ``duplicate_recording``.

The maps are compared through the stored signature table (``map_kill_signatures``): a window run computes the
signatures of its dates from bronze and compares them with the stored ones of every other date, so no run reads all
of bronze once the table exists. A stored date whose bronze files are not the ones its rows were computed from is
computed from bronze again, and a date bronze no longer lists is dropped. The tests below pin that the verdicts do
not depend on which dates were stored by earlier runs, that a rerun does not duplicate signatures, and that one
command rebuilds the table.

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

from duckdb_golden_helpers import PIPELINE_DIR, make_local_config, write_bronze_table
from fake_lake_settings import FAKE_LAKE_ENVIRONMENT
from silver.pipeline.delta_snapshots import partition_files
from silver.pipeline.duckdb_entity_pipelines import DuckDBRejectedMapsPipeline
from silver.pipeline.duplicate_recordings import (
    RecordedMap,
    choose_duplicate_keys,
    find_duplicate_recordings,
    group_keys_by_game,
)
from silver.pipeline.map_kill_signatures import (
    SIGNATURE_SCHEMA,
    SIGNATURE_TABLE_NAME,
    compute_map_signatures,
    load_kill_sequences_sql,
    refresh_map_signatures,
)
from silver.pipeline.map_layout import LAYOUT_COLUMNS, map_layout_features_sql, map_layout_judgement_sql, map_layout_sql
from silver.pipeline.rejected_maps_dq import (
    DUPLICATE_RECORDING_REASON,
    MISLABELLED_MAP_NAME_REASON,
    build_dq_rejected_maps_select_sql,
)
from silver.pipeline.rejected_maps_purge import PURGED_REASONS, purged_map_keys
from silver.pipeline.window_sources import open_window_sources, scan_delta_window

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


def _kill_table(demos) -> pa.Table:
    return pa.Table.from_pylist([row for demo in demos for row in _kill_rows(demo)], schema=KILL_SCHEMA)


class _Lake:
    def __init__(self, root: Path):
        self.silver_root = root / "silver"
        self.bronze_root = root / "bronze"
        self.silver_root.mkdir()
        self.bronze_root.mkdir()
        self.config = make_local_config(self.bronze_root, self.silver_root)
        self._demos: List[Demo] = []

    def add(self, *demos: Demo) -> None:
        """Bronze and silver as they are after more demos arrived: the stored signatures stay as they are."""
        self.build(*self._demos, *demos)

    @property
    def kill_path(self) -> str:
        return self.config.get_bronze_table_path("kill_events")

    def _write_kills(self, before: List[Demo], after: List[Demo]) -> None:
        """Write the files of the dates whose demos changed, as a landing does; other dates keep their files."""
        if not before:
            write_bronze_table(self.bronze_root, "kill_events", _kill_table(after))
            return
        for day in sorted({demo.day for demo in (*before, *after)}):
            of_day = [demo for demo in after if demo.day == day]
            if of_day != [demo for demo in before if demo.day == day]:
                self.write_kill_date(day, of_day)

    def write_kill_date(self, day: date, demos: List[Demo]) -> None:
        """Replace the bronze kill rows of ``day``: new files even when the rows are the same."""
        write_deltalake(
            str(self.bronze_root / "kill_events"), _kill_table(demos), mode="overwrite",
            predicate=f"match_date = '{day.isoformat()}'", partition_by=["match_date"],
        )

    def build(self, *demos: Demo) -> None:
        before, self._demos = self._demos, list(demos)
        self._write_kills(before, self._demos)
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

    def signatures(self) -> List[dict]:
        """The rows of the signature table, in key order."""
        table = DeltaTable(str(self.silver_root / SIGNATURE_TABLE_NAME)).to_pyarrow_table()
        return sorted(table.to_pylist(), key=lambda row: (row["match_id"], row["map_partition"]))

    def run(
        self, window: Tuple[Optional[str], Optional[str]] = BOTH_DAYS, con=None
    ) -> DuckDBRejectedMapsPipeline:
        pipeline = DuckDBRejectedMapsPipeline(
            con or duckdb.connect(":memory:"), self.config, match_date_start=window[0], match_date_end=window[1]
        )
        pipeline.run(write_output=True)
        return pipeline

    def run_on_its_copy_of_bronze(
        self, window: Tuple[str, str], reader=scan_delta_window
    ) -> DuckDBRejectedMapsPipeline:
        """A window run as the runner makes it: it holds its own copy of the bronze rows of the window."""
        con = duckdb.connect(":memory:")
        with open_window_sources(
            con, match_date_start=window[0], match_date_end=window[1], reader=reader, snapshot_paths=[self.kill_path]
        ):
            return self.run(window, con=con)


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


# --- The signature table -------------------------------------------------------

DAY_ONLY = (DAY.isoformat(), DAY.isoformat())
LATER_DAY_ONLY = (LATER_DAY.isoformat(), LATER_DAY.isoformat())


@pytest.mark.parametrize(
    "stored_demo, new_demo, rejected_in_silver",
    [
        pytest.param(Demo(100, day=DAY), _foreign(day=LATER_DAY), {(200, 1)}, id="copy_arrives_after_the_genuine_map"),
        pytest.param(_foreign(day=DAY), Demo(100, day=LATER_DAY), set(), id="genuine_map_arrives_after_the_copy"),
    ],
)
def test_a_window_is_compared_with_the_signatures_that_earlier_runs_stored(
    lake, stored_demo, new_demo, rejected_in_silver
):
    lake.build(stored_demo)
    lake.run(DAY_ONLY)
    lake.add(new_demo)

    report = _report(lake.run(LATER_DAY_ONLY))

    # The copy is judged whichever date it lies on; its verdict row is written by the run of its own date.
    assert report["duplicates"] == [{"keys": [(100, 1), (200, 1)], "rejected": [(200, 1)], "undecided": []}]
    assert lake.rejected() == rejected_in_silver
    assert report["signatures_rebuilt"] is None
    assert report["signature_dates_read"] == 1


def _lake_kill_reads(monkeypatch) -> List[Optional[Set[date]]]:
    """The dates of every read of bronze kill rows from the lake for the signatures."""
    reads: List[Optional[Set[date]]] = []
    read_bronze_kills = DuckDBRejectedMapsPipeline._read_bronze_kills

    def spy(bronze_table, dates):
        reads.append(dates)
        return read_bronze_kills(bronze_table, dates)

    monkeypatch.setattr(DuckDBRejectedMapsPipeline, "_read_bronze_kills", staticmethod(spy))
    return reads


def test_a_window_run_takes_the_kill_rows_of_its_dates_from_its_copy_of_bronze(lake, monkeypatch):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))
    lake.run()  # builds the signature table from the lake
    from_the_lake = lake.signatures()
    lake.add()
    reads = _lake_kill_reads(monkeypatch)

    lake.run_on_its_copy_of_bronze(LATER_DAY_ONLY)

    assert reads == []
    assert lake.signatures() == from_the_lake
    assert lake.rejected() == {(200, 1)}


def test_an_unseen_date_outside_the_window_is_read_from_the_lake_beside_the_copy(lake, monkeypatch):
    lake.build(Demo(100, day=DAY))
    lake.run(DAY_ONLY)
    lake.add(_foreign(day=LATER_DAY))
    reads = _lake_kill_reads(monkeypatch)

    report = _report(lake.run_on_its_copy_of_bronze(DAY_ONLY))

    assert reads == [{LATER_DAY}]
    assert report["duplicates"] == [{"keys": [(100, 1), (200, 1)], "rejected": [(200, 1)], "undecided": []}]
    assert [row["match_id"] for row in lake.signatures()] == [100]


def test_a_window_run_reads_the_bronze_kill_rows_of_its_own_dates_only(lake, monkeypatch):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))
    lake.run()
    lake.add()  # the first run purged the copy's rows; the date is built again from bronze before it is rerun
    reads = _lake_kill_reads(monkeypatch)

    lake.run(LATER_DAY_ONLY)

    assert reads == [{LATER_DAY}]
    assert lake.rejected() == {(200, 1)}


def test_a_bronze_date_that_no_run_stored_yet_is_compared_but_not_stored(lake):
    lake.build(Demo(100, day=DAY))
    lake.run(DAY_ONLY)
    lake.add(_foreign(day=LATER_DAY))

    report = _report(lake.run(DAY_ONLY))

    assert report["duplicates"] == [{"keys": [(100, 1), (200, 1)], "rejected": [(200, 1)], "undecided": []}]
    assert report["signature_dates_read"] == 2
    assert {row["match_date"] for row in lake.signatures()} == {DAY}


def test_the_first_run_builds_the_signature_table_of_all_dates(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))

    report = _report(lake.run(DAY_ONLY))

    assert report["signatures_rebuilt"] is not None
    assert [(row["match_id"], row["match_date"]) for row in lake.signatures()] == [(100, DAY), (200, LATER_DAY)]


def test_rerunning_a_window_replaces_its_signatures_and_adds_none(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))
    lake.run()
    stored = lake.signatures()

    lake.run(DAY_ONLY)
    lake.run(DAY_ONLY)

    assert len(stored) == 2
    assert lake.signatures() == stored


def test_the_signatures_of_a_window_follow_the_bronze_of_the_window(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))
    lake.run()
    before = lake.signatures()

    lake.build(Demo(100, game=7, day=DAY), _foreign(day=LATER_DAY))
    lake.run(DAY_ONLY)
    after = lake.signatures()

    assert [row["match_id"] for row in after] == [100, 200]
    assert after[0]["kill_sequences"] != before[0]["kill_sequences"]
    assert after[1] == before[1]


def test_a_stored_table_computed_by_another_definition_is_built_again(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))
    lake.run()
    path = str(lake.silver_root / SIGNATURE_TABLE_NAME)
    stale = DeltaTable(path).to_pyarrow_table()
    stale = stale.set_column(
        stale.schema.get_field_index("definition"), "definition", pa.array(["other"] * stale.num_rows)
    )
    write_deltalake(path, stale, mode="overwrite", partition_by=["match_date"], schema_mode="overwrite")

    report = _report(lake.run(DAY_ONLY))

    assert "another definition" in report["signatures_rebuilt"]
    assert {row["definition"] for row in lake.signatures()} != {"other"}
    assert report["duplicates"] == [{"keys": [(100, 1), (200, 1)], "rejected": [(200, 1)], "undecided": []}]


def _compact_with_a_second_file(lake, demo: Demo) -> None:
    """Add ``demo`` to its date of the stored table as a second file, then compact the two files into one.

    A compaction writes default file statistics, whatever the run that wrote the files chose.
    """
    path = str(lake.silver_root / SIGNATURE_TABLE_NAME)
    digests = {row["match_date"]: row["bronze_files_digest"] for row in lake.signatures()}
    added = _signatures(demo)
    added = added.set_column(
        added.schema.get_field_index("bronze_files_digest"), "bronze_files_digest",
        pa.array([digests[demo.day]], pa.string()),
    )
    write_deltalake(path, added, mode="append")
    assert DeltaTable(path).optimize.compact()["numFilesRemoved"] == 2


@pytest.mark.parametrize("compacted", [False, True], ids=["as_written", "compacted"])
def test_a_stored_map_without_clan_names_is_compared(lake, compacted):
    """Every map of the later date lacks clan names, so its file holds only empty ``clan_names`` lists."""
    lake.build(Demo(200, day=LATER_DAY, clans=(None, None)))
    lake.run(LATER_DAY_ONLY)
    if compacted:
        _compact_with_a_second_file(lake, Demo(300, game=3, day=LATER_DAY, clans=(None, None)))
    lake.add(Demo(100, day=DAY))

    report = _report(lake.run(DAY_ONLY))

    # the key whose demo clans do not carry its HLTV teams goes
    assert report["duplicates"] == [{"keys": [(100, 1), (200, 1)], "rejected": [(200, 1)], "undecided": []}]


@pytest.mark.parametrize("compacted", [False, True], ids=["as_written", "compacted"])
def test_the_empty_lists_of_stored_signatures_are_compared_as_empty(lake, compacted):
    """19 kills give no kill sequence: both list columns of the date's file are empty in every row."""
    lake.build(Demo(200, day=LATER_DAY, clans=(None, None), kills=19))
    lake.run(LATER_DAY_ONLY)
    if compacted:
        _compact_with_a_second_file(lake, Demo(300, day=LATER_DAY, clans=(None, None), kills=19))
    con = duckdb.connect(":memory:")

    refresh_map_signatures(
        con,
        "all_maps",
        kill_sequences_sql=load_kill_sequences_sql(),
        bronze_files=partition_files(DeltaTable(lake.kill_path)),
        read_kills=lambda dates: pytest.fail("the stored date is used as it is"),
        stored=DeltaTable(str(lake.silver_root / SIGNATURE_TABLE_NAME)).to_pyarrow_table(),
        window=(DAY, DAY),
    )

    rows = con.execute("SELECT clan_names, kill_sequences FROM all_maps").fetchall()
    assert rows == [([], [])] * (2 if compacted else 1)


def test_a_run_without_a_window_replaces_the_whole_table(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))
    lake.run()
    lake.build(Demo(100, day=DAY))

    lake.run((None, None))

    assert [row["match_id"] for row in lake.signatures()] == [100]


def test_the_rebuild_command_builds_the_table_the_runs_keep(lake):
    lake.build(Demo(100, day=DAY))
    lake.run(DAY_ONLY)
    lake.add(_foreign(day=LATER_DAY), Demo(300, game=3, day=LATER_DAY))
    lake.run(LATER_DAY_ONLY)
    kept = lake.signatures()
    shutil.rmtree(lake.silver_root / SIGNATURE_TABLE_NAME)

    maps = DuckDBRejectedMapsPipeline(duckdb.connect(":memory:"), lake.config).rebuild_map_signatures(
        lake.silver_root.as_posix()
    )

    assert maps == 3
    assert lake.signatures() == kept


def test_the_rebuild_command_replaces_a_stored_table(lake):
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))
    lake.run()
    lake.build(Demo(100, day=DAY))

    DuckDBRejectedMapsPipeline(duckdb.connect(":memory:"), lake.config).rebuild_map_signatures(
        lake.silver_root.as_posix()
    )

    assert [row["match_id"] for row in lake.signatures()] == [100]


def test_the_rebuild_command_line_names_the_missing_lake_settings(monkeypatch, capsys):
    from silver.pipeline.rebuild_map_kill_signatures import MISSING_SETTINGS_EXIT_CODE, main

    for name in ("ENDPOINT_URL", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "BUCKET", "REGION"):
        monkeypatch.delenv(f"OVH_S3_{name}", raising=False)

    assert main([]) == MISSING_SETTINGS_EXIT_CODE
    assert "OVH_S3_BUCKET" in capsys.readouterr().err


@pytest.mark.parametrize(
    "arguments, bronze",
    [
        pytest.param([], "s3://example-lake-bucket/bronze", id="default_config"),
        pytest.param(
            ["--config", str(PIPELINE_DIR / "config_local.yaml")],
            "s3a://example-legacy-lake-bucket/bronze",
            id="given_config_as_it_is",
        ),
    ],
)
def test_the_rebuild_command_line_locates_bronze(monkeypatch, arguments, bronze):
    from silver.pipeline import rebuild_map_kill_signatures as command

    built = {}

    class Pipeline:
        def __init__(self, con, config, lake_settings):
            built["bronze"] = config.bronze.base_path

        def rebuild_map_signatures(self, output_path):
            built["output"] = output_path
            return 0

    for name, value in FAKE_LAKE_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(command, "create_duckdb_connection", lambda *args, **kwargs: None)
    monkeypatch.setattr(command, "DuckDBRejectedMapsPipeline", Pipeline)

    assert command.main(arguments) == 0
    assert built == {"bronze": bronze, "output": "s3://example-lake-bucket/silver"}


def _signatures(*demos: Demo) -> pa.Table:
    return compute_map_signatures(duckdb.connect(":memory:"), _kill_table(demos), load_kill_sequences_sql())


def test_the_signatures_are_read_before_the_kill_rows_are_released():
    signatures = _signatures(Demo(100), _foreign())

    assert isinstance(signatures, pa.Table)
    assert signatures.column("match_id").to_pylist() == [100, 200]


def test_a_signature_holds_the_evidence_of_the_rules():
    both_partitions = (
        Demo(100, partition=0, game=1, ingest_date=date(2026, 6, 2), map_name="de_a", clans=("Bravo", "Alpha")),
        Demo(100, partition=1, game=2, ingest_date=date(2026, 6, 3), map_name="de_a"),
    )

    signatures = _signatures(*both_partitions).to_pylist()

    assert len(signatures) == 1  # partitions 0 and 1 are one map key
    signature = signatures[0]
    assert (signature["match_id"], signature["map_partition"], signature["match_date"]) == (100, 1, DAY)
    assert (signature["team1_name"], signature["team2_name"]) == ("Alpha", "Bravo")
    assert signature["clan_names"] == ["Alpha", "Bravo"]
    assert len(signature["kill_sequences"]) == 2  # two ingest copies of different games
    assert signature["map_name"] == "de_a"
    assert signature["x10"] is not None and signature["y90"] is not None


@pytest.mark.parametrize(
    "kills, sequences, judged",
    [
        pytest.param(60, 1, True, id="enough_kills_for_both"),
        pytest.param(30, 1, False, id="kill_sequence_without_layout"),
        pytest.param(19, 0, False, id="too_few_kills_for_either"),
    ],
)
def test_a_signature_keeps_only_what_the_kills_support(kills, sequences, judged):
    signature = _signatures(Demo(100, map_name="de_a", kills=kills)).to_pylist()[0]

    assert len(signature["kill_sequences"]) == sequences
    assert (signature["x10"] is not None) is judged
    assert signature["map_name"] == ("de_a" if judged else None)


def test_the_signature_table_is_partitioned_by_date_and_holds_the_schema_columns(lake):
    lake.build(Demo(100), _foreign())
    lake.run()

    table = DeltaTable(str(lake.silver_root / SIGNATURE_TABLE_NAME))

    assert table.metadata().partition_columns == ["match_date"]
    assert sorted(table.to_pyarrow_table().column_names) == sorted(SIGNATURE_SCHEMA.names)


def test_the_comparison_runs_on_any_relation_of_signatures():
    con = duckdb.connect(":memory:")
    con.register("run_signatures", _signatures(*_references(), Demo(100, map_name="de_a"), _foreign(map_name="de_b")))

    report = find_duplicate_recordings(con, "run_signatures", "rejected", "mislabelled")

    assert report["duplicates"] == [{"keys": [(100, 1), (200, 1)], "rejected": [(200, 1)], "undecided": []}]
    assert con.execute("SELECT match_id, map_partition FROM rejected").fetchall() == [("200", 1)]
    assert con.execute("SELECT match_id, map_partition FROM mislabelled").fetchall() == []
    assert [(m["match_id"], m["layout_map_name"]) for m in report["mislabelled_maps"]] == [(200, "de_a")]


# --- Stored dates whose bronze changed ----------------------------------------


def test_a_copy_and_its_genuine_map_added_to_two_stored_dates_reject_the_copy(lake):
    """Two runs in date order, as one selection of two dates that are not neighbours makes them."""
    lake.build(Demo(500, game=5, day=LATER_DAY))
    lake.run(LATER_DAY_ONLY)
    lake.add(_foreign(day=DAY), Demo(100, day=LATER_DAY))

    lake.run(DAY_ONLY)
    lake.run(LATER_DAY_ONLY)

    assert lake.rejected() == {(200, 1)}
    assert lake.keys("round_events") == {(100, 1), (500, 1)}


def test_the_later_carrier_is_rejected_when_its_window_runs_before_the_earlier_one(lake):
    lake.build(Demo(500, game=5, day=DAY))
    lake.run(DAY_ONLY)
    lake.add(Demo(100, day=DAY), Demo(101, day=LATER_DAY))

    lake.run(LATER_DAY_ONLY)

    assert lake.rejected() == {(101, 1)}


@pytest.mark.parametrize(
    "replacement",
    [
        pytest.param([Demo(100, game=7, day=DAY)], id="the_map_holds_another_game_now"),
        pytest.param([Demo(500, game=5, day=DAY)], id="the_map_is_gone"),
    ],
)
def test_a_map_that_left_bronze_rejects_no_other_map(lake, replacement):
    lake.build(Demo(100, day=DAY))
    lake.run(DAY_ONLY)
    lake.build(*replacement, _foreign(day=LATER_DAY))

    report = _report(lake.run(LATER_DAY_ONLY))

    assert report["duplicates"] == []
    assert lake.rejected() == set()
    assert (200, 1) in lake.keys("round_events")


def test_stored_rows_of_a_date_bronze_no_longer_lists_are_dropped(lake):
    lake.build(Demo(100, day=DAY), Demo(500, game=5, day=LATER_DAY))
    lake.run()
    lake.build(_foreign(day=LATER_DAY), Demo(500, game=5, day=LATER_DAY))

    lake.run(LATER_DAY_ONLY)

    assert lake.rejected() == set()
    assert [(row["match_id"], row["match_date"]) for row in lake.signatures()] == [
        (200, LATER_DAY),
        (500, LATER_DAY),
    ]


@pytest.mark.parametrize(
    "game", [pytest.param(7, id="other_rows"), pytest.param(1, id="same_rows_in_other_files")]
)
def test_a_stored_date_with_other_bronze_files_is_read_once_and_stored_again(lake, monkeypatch, game):
    """A compaction or another rewrite of the files changes no row: it is computed once more all the same."""
    other = Demo(500, game=5, day=LATER_DAY)
    lake.build(Demo(100, day=DAY), other)
    lake.run()
    before = lake.signatures()
    lake.write_kill_date(DAY, [Demo(100, game=game, day=DAY)])
    reads = _lake_kill_reads(monkeypatch)

    first = _report(lake.run(LATER_DAY_ONLY))
    second = _report(lake.run(LATER_DAY_ONLY))

    assert reads == [{DAY, LATER_DAY}, {LATER_DAY}]
    assert (first["signature_dates_read"], second["signature_dates_read"]) == (2, 1)
    assert first["signatures_rebuilt"] is None
    after = lake.signatures()
    assert [row["match_id"] for row in after] == [100, 500]
    assert after[0]["bronze_files_digest"] != before[0]["bronze_files_digest"]
    assert (after[0]["kill_sequences"] == before[0]["kill_sequences"]) is (game == 1)
    assert after[1] == before[1]


def test_a_corrected_map_of_the_window_is_not_compared_with_its_stored_rows(lake):
    """The former game of the corrected map now lies under another match: the two maps are different games."""
    lake.build(Demo(100, game=1, day=DAY))
    lake.run()

    lake.build(Demo(100, game=7, day=DAY), Demo(300, game=1, day=DAY))
    lake.run(DAY_ONLY)

    assert lake.rejected() == set()


def test_a_table_that_does_not_say_which_bronze_files_it_came_from_is_built_again(lake, monkeypatch):
    """The table of an earlier release, without the column: the first window run replaces it by itself."""
    lake.build(Demo(100, day=DAY), _foreign(day=LATER_DAY))
    lake.run()
    path = str(lake.silver_root / SIGNATURE_TABLE_NAME)
    older = DeltaTable(path).to_pyarrow_table().drop_columns(["bronze_files_digest"])
    write_deltalake(path, older, mode="overwrite", partition_by=["match_date"], schema_mode="overwrite")
    reads = _lake_kill_reads(monkeypatch)

    first = _report(lake.run(DAY_ONLY))
    second = _report(lake.run(DAY_ONLY))

    assert "lack columns" in first["signatures_rebuilt"]
    assert second["signatures_rebuilt"] is None
    assert reads == [None, {DAY}]
    assert [row["match_id"] for row in lake.signatures()] == [100, 200]
    assert all(row["bronze_files_digest"] for row in lake.signatures())


def test_bronze_that_changes_while_a_run_copies_it_is_computed_again(lake, monkeypatch):
    """The stored files must not be newer than the stored rows, or the change would never be seen."""
    other = Demo(500, game=5, day=LATER_DAY)
    lake.build(Demo(100, day=DAY), other)
    lake.run()

    def land_then_scan(cursor, path, predicate):
        if path == lake.kill_path:
            lake.build(Demo(100, game=7, day=DAY), other)
        return scan_delta_window(cursor, path, predicate)

    lake.run_on_its_copy_of_bronze(DAY_ONLY, reader=land_then_scan)
    reads = _lake_kill_reads(monkeypatch)
    lake.run(LATER_DAY_ONLY)

    assert reads == [{DAY, LATER_DAY}]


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


def test_judging_stored_features_equals_judging_the_kills():
    demos = (*_references(), SUSPECT)
    rows = [
        {**row, "victim_x": row["victim_pos"]["x"], "victim_y": row["victim_pos"]["y"]}
        for demo in demos
        for row in _kill_rows(demo)
    ]
    kills = pa.Table.from_pylist([{column: row[column] for column in LAYOUT_COLUMNS} for row in rows])
    con = duckdb.connect(":memory:")
    con.register("kills", kills)
    # a table, as the stored signatures are: the judgement reads the features more than once, a reader gives them once
    con.register("features", con.execute(map_layout_features_sql("kills")).arrow().read_all())

    from_kills = con.execute(f"SELECT * FROM ({map_layout_sql('kills')}) ORDER BY match_id").fetchall()
    from_features = con.execute(f"SELECT * FROM ({map_layout_judgement_sql('features')}) ORDER BY match_id").fetchall()

    assert from_features == from_kills
    assert len(from_kills) == len(demos)
