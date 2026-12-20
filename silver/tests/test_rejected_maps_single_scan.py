"""dq_rejected_maps reads the window of each silver source table once.

Why: every ``delta_scan`` of a silver table loads its Delta snapshot (2.5-8 s over S3) and the
detection used to bind the 10 source tables 56 times per window. With a date window each source
is read once into a local temp table that holds the columns the detection needs; the detection
SQL then runs on local tables only. The result must be the one the view-based read gives.

Expected rejections are written down from the rules (blank clan on an eligible row, map
partition outside 1..5 after 0 -> 1, a map whose rounds are all unfinished placeholders, a map with
event rows but no round row at all), not taken from the code under test.
"""

from __future__ import annotations

import shutil
from datetime import date, datetime
from pathlib import Path
from typing import List, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import write_deltalake

from duckdb_golden_helpers import make_local_config
from silver.pipeline.duckdb_entity_pipelines import DuckDBRejectedMapsPipeline
from silver.pipeline.rejected_maps_dq import detection_columns

D1, D2, D_OUT = date(2026, 6, 1), date(2026, 6, 2), date(2026, 6, 10)

BLANK = "blank_clan_identity"
OUT_OF_RANGE = "partition_out_of_range"
NO_ROUND = "no_usable_round"

Row = Tuple[str, int, date, str]


def _round_events() -> pa.Table:
    # (match_id, map_partition, match_date, ct_clan, winner_team_id, round_end_reason)
    rows = [
        ("M1", 1, D1, "A", 2, "TWin"),          # clean
        ("M2", 1, D1, "", 2, "TWin"),           # blank ct clan on a decided round -> blank_clan_identity
        ("M3", 0, D1, "A", 2, "TWin"),          # partition 0 is partition 1: clean
        ("M4", 7, D2, "A", 2, "TWin"),          # partition 7 -> partition_out_of_range
        ("M5", 1, D2, "", 0, "StillInProgress"),  # only unfinished placeholders -> no_usable_round
        ("M6", 1, D_OUT, "", 2, "TWin"),        # blank clan, but outside the window
    ]
    return pa.table(
        {
            "match_id": [r[0] for r in rows],
            "map_partition": pa.array([r[1] for r in rows], pa.int64()),
            "match_date": pa.array([r[2] for r in rows], pa.date32()),
            "ct_clan_name": [r[3] for r in rows],
            "t_clan_name": ["B"] * len(rows),
            "winner_clan_name": ["B"] * len(rows),
            "winner_team_id": pa.array([r[4] for r in rows], pa.int64()),
            "round_end_reason_name": [r[5] for r in rows],
        }
    )


def _kill_events(drop: Tuple[str, ...] = ()) -> pa.Table:
    # (match_id, killer_clan, victim_clan, is_suicide)
    rows = [
        ("M1", "A", "B", False),   # clean
        ("M1", "", "", True),      # blank, but a suicide: not eligible, not flagged
        ("M7", "A", "", False),    # eligible kill with a blank victim clan -> blank_clan_identity
    ]
    n = len(rows)
    columns = {
        "match_id": [r[0] for r in rows],
        "map_partition": pa.array([1] * n, pa.int64()),
        "match_date": pa.array([D1] * n, pa.date32()),
        "killer_clan_name": [r[1] for r in rows],
        "victim_clan_name": [r[2] for r in rows],
        "killer_steam_id": pa.array([1, 1, 1], pa.int64()),
        "victim_steam_id": pa.array([2, 1, 2], pa.int64()),
        "killer_team_id": pa.array([2, 2, 2], pa.int64()),
        "victim_team_id": pa.array([3, 3, 3], pa.int64()),
        "is_suicide": [r[3] for r in rows],
        "is_team_kill": [False] * n,
        "weapon": ["ak47"] * n,
    }
    for name in drop:
        del columns[name]
    return pa.table(columns)


def _flash_events() -> pa.Table:
    # in the window and outside it, with a partition outside 1..5 only inside the window
    return pa.table(
        {
            "match_id": ["M1", "M8"],
            "map_partition": pa.array([1, 6], pa.int64()),
            "match_date": pa.array([D1, D1], pa.date32()),
            "flasher_clan_name": ["A", "A"],
            "flashed_clan_name": ["B", "B"],
            "flasher_steam_id": pa.array([1, 1], pa.int64()),
            "flasher_team_id": pa.array([2, 2], pa.int64()),
            "flashed_steam_id": pa.array([2, 2], pa.int64()),
            "flashed_team_id": pa.array([3, 3], pa.int64()),
        }
    )


EXPECTED_WINDOW: List[Row] = sorted(
    [
        ("M2", 1, D1, BLANK),
        ("M4", 7, D2, OUT_OF_RANGE),
        ("M5", 1, D2, NO_ROUND),
        ("M7", 1, D1, BLANK),
        ("M7", 1, D1, NO_ROUND),  # kill rows, no round row: no_usable_round
        ("M8", 6, D1, OUT_OF_RANGE),
        ("M8", 6, D1, NO_ROUND),  # flash rows, no round row: no_usable_round
    ]
)


class _RecordingConnection:
    """Forwards to a DuckDB connection and records the SQL text of every statement."""

    def __init__(self, con):
        self._con = con
        self.statements: List[str] = []

    def execute(self, query, *args, **kwargs):
        self.statements.append(str(query))
        return self._con.execute(query, *args, **kwargs)

    def cursor(self):
        # The window reads run on one cursor per source (in parallel); they share the statement log.
        parent = self

        class _Cursor:
            def __init__(self, cursor):
                self._cursor = cursor

            def execute(self, query, *args, **kwargs):
                parent.statements.append(str(query))
                return self._cursor.execute(query, *args, **kwargs)

        return _Cursor(self._con.cursor())

    def __getattr__(self, name):
        return getattr(self._con, name)


class _Lake:
    def __init__(self, root: Path):
        self.silver_root = root / "silver"
        self.bronze_root = root / "bronze"
        self.silver_root.mkdir()
        self.bronze_root.mkdir()
        self.config = make_local_config(self.bronze_root, self.silver_root)

    def write(self, name: str, table: pa.Table) -> None:
        write_deltalake(
            str(self.silver_root / name),
            table,
            mode="overwrite",
            schema_mode="overwrite",
            partition_by=["match_date"] if "match_date" in table.column_names else None,
        )

    def pipeline(self, start="2026-06-01", end="2026-06-02", recording=False):
        con = duckdb.connect(":memory:")
        if recording:
            con = _RecordingConnection(con)
        return DuckDBRejectedMapsPipeline(con, self.config, match_date_start=start, match_date_end=end)


def _detect(pipeline: DuckDBRejectedMapsPipeline) -> List[Row]:
    pipeline.read_bronze()
    rows = pipeline.con.execute(pipeline._build_transform_sql("")).fetchall()
    return sorted((r[0], r[1], r[2], r[3]) for r in rows)


@pytest.fixture()
def lake(tmp_path: Path) -> _Lake:
    lake = _Lake(tmp_path)
    lake.write("round_events", _round_events())
    lake.write("kill_events", _kill_events())
    lake.write("flash_events", _flash_events())
    return lake


def test_window_detection_matches_the_rules(lake):
    assert _detect(lake.pipeline()) == EXPECTED_WINDOW


def test_map_with_event_rows_and_no_round_row_is_rejected_and_a_map_with_round_rows_is_not(lake):
    rows = _detect(lake.pipeline())
    no_round = {(r[0], r[1]) for r in rows if r[3] == NO_ROUND}
    # M7 (kill rows only) and M8 (flash rows only) have no round row; M1 has events and a decided round,
    # M5 has only placeholder rounds (rejected for that), M2 has a decided round and a blank clan only.
    assert no_round == {("M5", 1), ("M7", 1), ("M8", 6)}


def test_event_rows_outside_the_window_do_not_reject_a_map(lake):
    lake.write("flash_events", pa.table({
        "match_id": ["M1", "M9"],
        "map_partition": pa.array([1, 1], pa.int64()),
        "match_date": pa.array([D1, D_OUT], pa.date32()),
        "flasher_clan_name": ["A", "A"], "flashed_clan_name": ["B", "B"],
        "flasher_steam_id": pa.array([1, 1], pa.int64()), "flasher_team_id": pa.array([2, 2], pa.int64()),
        "flashed_steam_id": pa.array([2, 2], pa.int64()), "flashed_team_id": pa.array([3, 3], pa.int64()),
    }))
    assert not [r for r in _detect(lake.pipeline()) if r[0] == "M9"]
    assert ("M9", 1, D_OUT, NO_ROUND) in _detect(lake.pipeline(start=None, end=None))


def test_window_detection_equals_the_view_based_read(lake, monkeypatch):
    materialized = _detect(lake.pipeline())
    reference = lake.pipeline()
    monkeypatch.setattr(
        reference, "_materialize_source_window", lambda name: (_ for _ in ()).throw(ValueError("view route"))
    )
    assert _detect(reference) == materialized


def test_run_without_a_window_still_reads_the_whole_table(lake):
    rows = _detect(lake.pipeline(start=None, end=None))
    assert rows == sorted(EXPECTED_WINDOW + [("M6", 1, D_OUT, BLANK)])


def test_each_silver_source_is_bound_once_and_detection_reads_no_delta(lake):
    pipeline = lake.pipeline(recording=True)
    _detect(pipeline)
    existing = ("/round_events/", "/kill_events/", "/flash_events/")
    scanning = [
        s for s in pipeline.con.statements
        if "delta_scan(" in s and any(t in s for t in existing) and "_dq_rejmaps_recording_" not in s
    ]
    # 3 of the 10 source tables exist: 3 reads. The detection (26 legs in the view-based read) binds none.
    assert len(scanning) == 3
    assert sum(s.count("delta_scan(") for s in scanning) == 3
    # The overlapping-recordings check reads bronze round_events and silver match_metadata at most once each;
    # this lake has no bronze round_events, so its first read fails and the check is skipped.
    recording = [s for s in pipeline.con.statements if "delta_scan(" in s and "_dq_rejmaps_recording_" in s]
    assert len(recording) <= 2 and all(s.count("delta_scan(") == 1 for s in recording)
    assert pipeline.stats["recording_overlap"]["checked"] is False
    detection = [s for s in pipeline.con.statements if "blank_identity_rows" in s]
    assert len(detection) == 1 and "delta_scan" not in detection[0]


def test_sources_that_do_not_exist_are_skipped_as_before(lake):
    pipeline = lake.pipeline()
    pipeline.read_bronze()
    assert sorted(pipeline._source_views) == ["flash_events", "kill_events", "round_events"]
    assert "bomb_defuses" in pipeline.stats["skipped_sources"]
    assert pipeline.stats["source_table_counts"] == {
        "round_events": 5,  # M6 lies outside the window
        "kill_events": 3,
        "flash_events": 2,
    }


def test_temp_tables_are_released_after_the_run(lake):
    pipeline = lake.pipeline()
    pipeline.run(write_output=False)
    left = pipeline.con.execute(
        "SELECT count(*) FROM duckdb_tables() WHERE table_name LIKE '_dq_rejmaps_src_%'"
    ).fetchone()[0]
    assert left == 0


def test_a_source_missing_a_needed_column_still_fails_the_run(lake):
    lake.write("kill_events", _kill_events(drop=("weapon",)))
    with pytest.raises(Exception, match="weapon"):
        lake.pipeline().run(write_output=False)


def test_source_with_only_match_datetime_is_read_through_the_view(lake):
    table = _round_events().drop_columns(["match_date"]).append_column(
        "match_datetime",
        pa.array([datetime(2026, 6, 1, 12), datetime(2026, 6, 1, 12), datetime(2026, 6, 1, 12),
                  datetime(2026, 6, 2, 12), datetime(2026, 6, 2, 12), datetime(2026, 6, 10, 12)],
                 pa.timestamp("us", tz="UTC")),
    )
    shutil.rmtree(lake.silver_root / "round_events")
    lake.write("round_events", table)
    rows = _detect(lake.pipeline())
    assert [r for r in rows if r[0] in ("M2", "M4", "M5")] == [r for r in EXPECTED_WINDOW if r[0] in ("M2", "M4", "M5")]


def test_detection_columns_are_the_keys_and_what_the_legs_read():
    assert detection_columns("flash_events") == (
        "match_id", "map_partition", "match_date",
        "flasher_clan_name", "flasher_steam_id", "flasher_team_id",
        "flashed_clan_name", "flashed_steam_id", "flashed_team_id",
    )
    assert detection_columns("round_events") == (
        "match_id", "map_partition", "match_date", "winner_team_id", "round_end_reason_name",
        "ct_clan_name", "t_clan_name", "winner_clan_name",
    )
    assert detection_columns("bomb_defuses") == (
        "match_id", "map_partition", "match_date", "player_clan_name", "event_type",
        "player_steam_id", "player_team_id",
    )
