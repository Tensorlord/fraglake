"""Seam 1 tests: silver.dq_rejected_maps is refreshed on every window run.

Spec (docs/planning/silver-data-integrity-spec.md, story 5 and the rejected-maps
decision): the rejected-maps table is part of every window run and is
overwritten for the window even when the result is empty. Acceptance: a run with
no rejections clears earlier rejections of those dates; new windows get checked.

The tests drive the real ``DuckDBRejectedMapsPipeline`` against tiny local Delta
tables (silver sources plus a pre-existing ``dq_rejected_maps``) and read the
written table back. Expected rows are written down here from the spec rules, not
taken from the code under test.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path
from typing import List, Optional, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from duckdb_golden_helpers import make_local_config
from silver.pipeline.duckdb_entity_pipelines import DuckDBRejectedMapsPipeline
from silver.pipeline.duckdb_runner import _resolve_entity_run_order

REPO_ROOT = Path(__file__).resolve().parents[2]
ENTRYPOINT_PATH = REPO_ROOT / "silver" / "docker" / "run_silver_window.sh"
DDL_PATH = REPO_ROOT / "silver" / "silver_schema.sql"
DELTA_TYPE_BY_DDL_TYPE = {"BIGINT": "long", "DATE": "date", "STRING": "string"}

REJECTION_REASON = "blank_clan_identity"

REJECTED_SCHEMA = pa.schema(
    [
        ("match_id", pa.string()),
        ("map_partition", pa.int64()),
        ("match_date", pa.date32()),
        ("rejection_reason", pa.string()),
    ]
)

Row = Tuple[str, int, date, str]


def _round_events_table(maps: List[Tuple[str, date, bool]]) -> pa.Table:
    """Silver round_events with one decided round per map.

    ``maps`` is (match_id, match_date, has_blank_clan). A blank ct_clan_name on a
    decided round is the minimal blank-clan-identity case in the spec.
    """
    return pa.table(
        {
            "match_id": [m[0] for m in maps],
            "map_partition": pa.array([1] * len(maps), pa.int64()),
            "match_date": pa.array([m[1] for m in maps], pa.date32()),
            "ct_clan_name": ["" if m[2] else "ClanA" for m in maps],
            "t_clan_name": ["ClanB"] * len(maps),
            "winner_clan_name": ["ClanB"] * len(maps),
            "winner_team_id": pa.array([2] * len(maps), pa.int64()),
            "round_end_reason_name": ["TWin"] * len(maps),
        }
    )


def _rejected_table(rows: List[Row]) -> pa.Table:
    return pa.table(
        {
            "match_id": [r[0] for r in rows],
            "map_partition": pa.array([r[1] for r in rows], pa.int64()),
            "match_date": pa.array([r[2] for r in rows], pa.date32()),
            "rejection_reason": [r[3] for r in rows],
        },
        schema=REJECTED_SCHEMA,
    )


class _Lake:
    """A local silver root with source tables and an optional rejected-maps table."""

    def __init__(self, root: Path):
        self.silver_root = root / "silver"
        self.bronze_root = root / "bronze"
        self.silver_root.mkdir()
        self.bronze_root.mkdir()
        self.config = make_local_config(self.bronze_root, self.silver_root)

    def write_round_events(self, maps: List[Tuple[str, date, bool]]) -> None:
        write_deltalake(
            str(self.silver_root / "round_events"),
            _round_events_table(maps),
            mode="overwrite",
            partition_by=["match_date"],
        )

    def write_rejected(self, rows: List[Row]) -> None:
        write_deltalake(
            str(self.silver_root / "dq_rejected_maps"),
            _rejected_table(rows),
            mode="overwrite",
            partition_by=["match_date"],
        )

    def rejected_rows(self) -> Optional[List[Row]]:
        """Rows of dq_rejected_maps, or None when the table does not exist."""
        path = str(self.silver_root / "dq_rejected_maps")
        if not DeltaTable.is_deltatable(path):
            return None
        table = DeltaTable(path).to_pyarrow_table()
        return sorted(
            (r["match_id"], r["map_partition"], r["match_date"], r["rejection_reason"])
            for r in table.to_pylist()
        )

    def run(self, start: Optional[str], end: Optional[str]) -> DuckDBRejectedMapsPipeline:
        con = duckdb.connect(":memory:")
        pipeline = DuckDBRejectedMapsPipeline(
            con, self.config, match_date_start=start, match_date_end=end
        )
        pipeline.run(write_output=True)
        return pipeline


@pytest.fixture()
def lake(tmp_path: Path) -> _Lake:
    return _Lake(tmp_path)


D1 = date(2026, 6, 1)
D2 = date(2026, 6, 2)
D_OUTSIDE = date(2026, 6, 10)


def test_run_without_rejections_clears_earlier_rejections_of_the_window_dates(lake):
    # All maps in the window are clean now; the table still holds an old rejection
    # for each window date and one for a date outside the window.
    lake.write_round_events([("M1", D1, False), ("M2", D2, False)])
    lake.write_rejected(
        [
            ("OLD1", 1, D1, REJECTION_REASON),
            ("OLD2", 1, D2, REJECTION_REASON),
            ("KEEP", 1, D_OUTSIDE, REJECTION_REASON),
        ]
    )

    lake.run("2026-06-01", "2026-06-02")

    assert lake.rejected_rows() == [("KEEP", 1, D_OUTSIDE, REJECTION_REASON)]


def test_window_dates_without_current_rejection_are_cleared_when_other_dates_reject(lake):
    # Only M2 on D2 is rejected now. The stale rows on D1 and D2 must go; the
    # stale row outside the window stays.
    lake.write_round_events([("M1", D1, False), ("M2", D2, True)])
    lake.write_rejected(
        [
            ("OLD1", 1, D1, REJECTION_REASON),
            ("OLD2", 1, D2, REJECTION_REASON),
            ("KEEP", 1, D_OUTSIDE, REJECTION_REASON),
        ]
    )

    lake.run("2026-06-01", "2026-06-02")

    assert lake.rejected_rows() == [
        ("KEEP", 1, D_OUTSIDE, REJECTION_REASON),
        ("M2", 1, D2, REJECTION_REASON),
    ]


def test_new_window_with_no_existing_table_gets_checked(lake):
    lake.write_round_events([("M1", D1, True), ("M2", D2, False)])
    assert lake.rejected_rows() is None

    lake.run("2026-06-01", "2026-06-02")

    assert lake.rejected_rows() == [("M1", 1, D1, REJECTION_REASON)]


def test_empty_result_on_first_run_still_creates_the_table(lake):
    lake.write_round_events([("M1", D1, False)])
    assert lake.rejected_rows() is None

    lake.run("2026-06-01", "2026-06-01")

    assert lake.rejected_rows() == []


def test_written_table_matches_the_reference_ddl(lake):
    # Silver sources carry match_id as a 64-bit integer (the type the bronze landing writes); the
    # rejected-maps table takes it from them.
    sources = _round_events_table([("1", D1, True)])
    sources = sources.set_column(0, "match_id", pa.array([1], pa.int64()))
    write_deltalake(str(lake.silver_root / "round_events"), sources, partition_by=["match_date"])

    lake.run("2026-06-01", "2026-06-01")

    table = DeltaTable(str(lake.silver_root / "dq_rejected_maps"))
    written = [(column.name, column.type.type) for column in table.schema().fields]
    ddl = DDL_PATH.read_text(encoding="utf-8")
    declared = re.search(
        r"^CREATE TABLE main\.silver\.dq_rejected_maps \((?P<columns>.*?)\)\nUSING delta\n"
        r"PARTITIONED BY \((?P<partition>\w+)\)",
        ddl,
        re.MULTILINE | re.DOTALL,
    )
    assert declared, "dq_rejected_maps is not declared in silver_schema.sql"
    columns = [tuple(line.split()) for line in declared["columns"].split(",")]
    assert written == [(name, DELTA_TYPE_BY_DDL_TYPE[sql_type]) for name, sql_type in columns]
    assert table.metadata().partition_columns == [declared["partition"]]


def test_rerun_of_same_window_is_idempotent(lake):
    lake.write_round_events([("M1", D1, True)])

    lake.run("2026-06-01", "2026-06-01")
    lake.run("2026-06-01", "2026-06-01")

    assert lake.rejected_rows() == [("M1", 1, D1, REJECTION_REASON)]


def test_window_without_end_date_refreshes_from_start_date_onward(lake):
    lake.write_round_events([("M1", D1, False), ("M2", D_OUTSIDE, False)])
    lake.write_rejected(
        [
            ("BEFORE", 1, date(2026, 5, 30), REJECTION_REASON),
            ("OLD1", 1, D1, REJECTION_REASON),
            ("OLD_LATE", 1, D_OUTSIDE, REJECTION_REASON),
        ]
    )

    lake.run("2026-06-01", None)

    assert lake.rejected_rows() == [("BEFORE", 1, date(2026, 5, 30), REJECTION_REASON)]


def test_full_snapshot_run_replaces_the_whole_table(lake):
    lake.write_round_events([("M1", D1, True)])
    lake.write_rejected(
        [
            ("OLD1", 1, D1, REJECTION_REASON),
            ("OLD_LATE", 1, D_OUTSIDE, REJECTION_REASON),
        ]
    )

    lake.run(None, None)

    assert lake.rejected_rows() == [("M1", 1, D1, REJECTION_REASON)]


def test_run_with_no_readable_silver_source_fails_and_keeps_existing_rejections(lake):
    # No silver event table exists at all: the check cannot be performed, and an
    # empty result must not be mistaken for "no rejections".
    lake.write_rejected([("OLD1", 1, D1, REJECTION_REASON)])

    with pytest.raises(RuntimeError, match="no silver source"):
        lake.run("2026-06-01", "2026-06-01")

    assert lake.rejected_rows() == [("OLD1", 1, D1, REJECTION_REASON)]


# ---------------------------------------------------------------------------
# Window entrypoint: every window run includes the rejected-maps entity, and the
# runner places it after all the other entities.
# ---------------------------------------------------------------------------

def _entrypoint_entities() -> List[str]:
    text = ENTRYPOINT_PATH.read_text(encoding="utf-8")
    match = re.search(r'^ENTITIES="(?P<body>(?:[^"\\]|\\.)*)"', text, re.MULTILINE | re.DOTALL)
    assert match, "ENTITIES assignment not found in run_silver_window.sh"
    return match.group("body").replace("\\\n", " ").split()


def test_window_entrypoint_runs_rejected_maps_entity():
    assert "dq_rejected_maps" in _entrypoint_entities()


def test_rejected_maps_runs_after_every_other_entity_of_the_window_run():
    requested = _entrypoint_entities()
    enabled = ["match_metadata", *requested]

    # the run builds economy_events from the bronze authority first; the other entities read its silver table
    ordered = _resolve_entity_run_order(
        requested, enabled, write_output=True, authority_producer="economy_events"
    )

    assert ordered[-1] == "dq_rejected_maps"
    assert ordered.count("dq_rejected_maps") == 1
