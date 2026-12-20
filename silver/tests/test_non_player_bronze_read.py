"""Non-player detection reads bronze days that hold parquet files typed ``string_view``.

Bronze ``player_event_states`` of 2026-07-19 holds one file written by another writer, with
``event_type`` typed ``string_view`` while the other files and the Delta schema use ``string``.
The non-player pre-pass reads the boundary rows of the day (``event_type`` in the four boundary
events). Pushed into the parquet scan, that filter raised ``ArrowNotImplementedError`` (no
``greater_equal`` kernel for ``string_view``) in the silver image (pyarrow 24, deltalake 1.5.1),
so the day failed. Bronze is not rewritten: the read must accept both file types.

Expected values follow the detection rule of ``test_non_player_detection`` (spec
``docs/planning/silver-boundary-rows-spec.md`` S1): an id with no kill that never moves more
than 64 units between freeze end and round end is a non-player. The day is a 5+5 map in which
everybody moves, written as a ``string`` file, plus a second file, typed ``string_view`` or
``string``, holding the boundary rows of an idle sixth id (a non-player) and one non-boundary
row of a seventh id. The seventh id appears at no boundary event, so it is not an id of the map
and not a non-player. Both file types give the same answer: the sixth id only.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from silver.pipeline.duckdb_entity_pipelines import DUCKDB_PIPELINE_REGISTRY

from duckdb_golden_helpers import make_local_config

DAY = date(2026, 7, 19)
MATCH = 2395755
MAP = 1
T_SIDE, CT_SIDE = 2, 3
T_IDS = [76561198000000001, 76561198000000002, 76561198000000003, 76561198000000004, 76561198000000005]
CT_IDS = [76561198000000011, 76561198000000012, 76561198000000013, 76561198000000014, 76561198000000015]
IDLE_ID = 76561198000000099
OFF_BOUNDARY_ID = 76561198000000077
ROUNDS = (1, 2, 3)
RIFLE = 301

POSITION_TYPE = pa.struct([("x", pa.float64()), ("y", pa.float64()), ("z", pa.float64())])
KILL_SCHEMA = pa.schema(
    [
        ("match_date", pa.date32()),
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("killer_steam_id", pa.int64()),
        ("weapon_type", pa.int64()),
    ]
)


def _boundary_schema(text_type: pa.DataType) -> pa.Schema:
    return pa.schema(
        [
            ("match_date", pa.date32()),
            ("match_id", pa.int64()),
            ("map_partition", pa.int64()),
            ("round_num", pa.int64()),
            ("event_type", text_type),
            ("tick", pa.int64()),
            ("steam_id_64", pa.int64()),
            ("team", pa.int64()),
            ("position", POSITION_TYPE),
        ]
    )


def _rows(steam_id, side, *, moved):
    """Freeze-end and round-end rows of one id; ``moved`` units of x between the two."""
    rows = []
    for round_num in ROUNDS:
        tick = round_num * 1000
        rows.append((round_num, "freeze_time_end", tick, steam_id, side, 10.0))
        rows.append((round_num, "round_end", tick + 500, steam_id, side, 10.0 + moved))
    return rows


def _player_event_states(rows, text_type: pa.DataType) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "match_date": DAY,
                "match_id": MATCH,
                "map_partition": MAP,
                "round_num": round_num,
                "event_type": event_type,
                "tick": tick,
                "steam_id_64": steam_id,
                "team": side,
                "position": {"x": x, "y": 20.0, "z": 0.0},
            }
            for round_num, event_type, tick, steam_id, side, x in rows
        ],
        schema=_boundary_schema(text_type),
    )


def _valid_map_rows():
    rows = []
    for steam_id in T_IDS:
        rows += _rows(steam_id, T_SIDE, moved=100.0)
    for steam_id in CT_IDS:
        rows += _rows(steam_id, CT_SIDE, moved=100.0)
    return rows


def _second_file_rows():
    """The idle sixth id at the boundary events and the seventh id at a non-boundary event."""
    return _rows(IDLE_ID, T_SIDE, moved=0.0) + [(2, "player_hurt", 2200, OFF_BOUNDARY_ID, CT_SIDE, 10.0)]


def _write_bronze(bronze_root: Path, second_file_type: pa.DataType) -> Path:
    player_event_states = bronze_root / "player_event_states"
    write_deltalake(
        str(player_event_states),
        _player_event_states(_valid_map_rows(), pa.string()),
        partition_by=["match_date"],
    )
    write_deltalake(
        str(player_event_states),
        _player_event_states(_second_file_rows(), second_file_type),
        partition_by=["match_date"],
        mode="append",
    )
    kills = pa.Table.from_pylist(
        [
            {"match_date": DAY, "match_id": MATCH, "map_partition": MAP, "killer_steam_id": killer, "weapon_type": RIFLE}
            for killer in (T_IDS[0], CT_IDS[0])
        ],
        schema=KILL_SCHEMA,
    )
    write_deltalake(str(bronze_root / "kill_events"), kills, partition_by=["match_date"])
    return player_event_states


def _pipeline(tmp_path: Path, second_file_type: pa.DataType):
    bronze_root = tmp_path / "bronze"
    player_event_states = _write_bronze(bronze_root, second_file_type)
    file_types = {
        fragment.physical_schema.field("event_type").type
        for fragment in DeltaTable(str(player_event_states)).to_pyarrow_dataset().get_fragments()
    }
    # The fixture is only meaningful while the day really holds the file types it names.
    assert file_types == {pa.string(), second_file_type}
    return DUCKDB_PIPELINE_REGISTRY["team_event_states"](duckdb.connect(":memory:"), make_local_config(bronze_root))


@pytest.mark.parametrize("second_file_type", [pa.string_view(), pa.string()], ids=["string_view", "string"])
def test_non_player_detection_reads_a_day_whatever_the_string_type_of_its_files(tmp_path, second_file_type):
    pipeline = _pipeline(tmp_path, second_file_type)
    day = DAY.isoformat()
    pipeline._ensure_non_players(day)
    stats = pipeline.get_statistics()["non_player_detection"]["days"][day]
    assert stats == {"available": True, "non_players": 1}
    found = pipeline.con.execute(
        f"SELECT match_id, map_partition, steam_id_64 FROM {pipeline._non_player_table}"
    ).fetchall()
    assert found == [(MATCH, MAP, IDLE_ID)]
