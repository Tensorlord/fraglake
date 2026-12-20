"""Map partition integrity across silver tables.

Spec (silver-data-integrity-spec.md, stories 6 and 7):
  * a single-map (BO1) demo carries raw partition 0 in bronze; every silver table
    must number that map identically (partition 1), otherwise joins between
    silver tables drop the map (125 single-map matches vanished from gold);
  * maps whose partition is outside 1..5 are listed in the rejected-maps table
    with a reason.

Expected values below come from the spec, not from the code under test.
Fixtures are tiny local Delta tables; nothing touches a real silver or gold prefix.
"""

from __future__ import annotations

from typing import List, Tuple

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from silver.pipeline.duckdb_entity_pipelines import (
    BombEventsDuckDBPipeline,
    DamageEventsDuckDBPipeline,
    KillEventsDuckDBPipeline,
    MatchMetadataDuckDBPipeline,
)
from silver.pipeline.rejected_maps_dq import build_dq_rejected_maps_select_sql

from duckdb_golden_helpers import (
    build_authoritative_player_states_rows,
    build_bomb_events_bronze_table,
    build_damage_events_bronze_table,
    build_kill_events_bronze_table,
    build_round_events_bronze_table,
    make_local_config,
    write_authoritative_player_states,
    write_bronze_table,
)

SINGLE_MAP_RAW_PARTITION = 0
SINGLE_MAP_SILVER_PARTITION = 1

# (bronze table name, builder, pipeline class, silver tables written)
_ENTITIES = [
    ("round_events", build_round_events_bronze_table, MatchMetadataDuckDBPipeline, ["match_metadata"]),
    ("kill_events", build_kill_events_bronze_table, KillEventsDuckDBPipeline, ["kill_events"]),
    ("damage_events", build_damage_events_bronze_table, DamageEventsDuckDBPipeline, ["damage_events"]),
    (
        "bomb_events",
        build_bomb_events_bronze_table,
        BombEventsDuckDBPipeline,
        ["bomb_plant_events", "bomb_defuses"],
    ),
]


def _with_partition(table: pa.Table, partition: int) -> pa.Table:
    index = table.column_names.index("map_partition")
    return table.set_column(
        index, "map_partition", pa.array([partition] * table.num_rows, type=pa.int64())
    )


def test_single_map_demo_has_same_partition_in_every_silver_table(tmp_path):
    """Seam 1: one BO1 demo (raw partition 0 in every bronze table) -> partition 1 in all silver tables."""
    bronze_root = tmp_path / "bronze"
    for bronze_name, builder, _, _ in _ENTITIES:
        write_bronze_table(
            bronze_root, bronze_name, _with_partition(builder(), SINGLE_MAP_RAW_PARTITION)
        )
    write_authoritative_player_states(bronze_root, build_authoritative_player_states_rows())
    config = make_local_config(bronze_root)
    silver_root = tmp_path / "silver_out"

    for _, _, pipeline_class, _ in _ENTITIES:
        pipeline_class(duckdb.connect(":memory:"), config).run(
            write_output=True, output_path=str(silver_root)
        )

    observed = {}
    for _, _, _, silver_tables in _ENTITIES:
        for silver_table in silver_tables:
            table = DeltaTable(str(silver_root / silver_table)).to_pyarrow_table()
            assert table.num_rows > 0, silver_table
            observed[silver_table] = set(table.column("map_partition").to_pylist())

    assert observed == {
        "match_metadata": {SINGLE_MAP_SILVER_PARTITION},
        "kill_events": {SINGLE_MAP_SILVER_PARTITION},
        "damage_events": {SINGLE_MAP_SILVER_PARTITION},
        "bomb_plant_events": {SINGLE_MAP_SILVER_PARTITION},
        "bomb_defuses": {SINGLE_MAP_SILVER_PARTITION},
    }


def test_match_metadata_keeps_later_map_partitions_unchanged(tmp_path):
    """Normalisation only maps 0 to 1; partition 2 of a BO3 stays 2."""
    bronze_root = tmp_path / "bronze"
    write_bronze_table(bronze_root, "round_events", _with_partition(build_round_events_bronze_table(), 2))
    config = make_local_config(bronze_root)
    silver_root = tmp_path / "silver_out"

    MatchMetadataDuckDBPipeline(duckdb.connect(":memory:"), config).run(
        write_output=True, output_path=str(silver_root)
    )

    table = DeltaTable(str(silver_root / "match_metadata")).to_pyarrow_table()
    assert table.column("map_partition").to_pylist() == [2]


# ---------------------------------------------------------------------------
# Range check: partitions outside 1..5 land in the rejected-maps table
# ---------------------------------------------------------------------------

_RANGE_REASON = "partition_out_of_range"


# A clean (no blank clan) silver kill_events row, so only the partition range can reject the map.
_CLEAN_KILL_COLUMNS = (
    "'ClanA' AS killer_clan_name, 'ClanB' AS victim_clan_name, "
    "1::BIGINT AS killer_steam_id, 2::BIGINT AS victim_steam_id, "
    "2 AS killer_team_id, 3 AS victim_team_id, false AS is_suicide, "
    "false AS is_team_kill, 'AK-47' AS weapon"
)


def _create_kill_view(con: duckdb.DuckDBPyConnection, rows: List[Tuple[str, int, str]]) -> None:
    values = ", ".join(
        f"('{match_id}', {partition}::BIGINT, DATE '{match_date}')"
        for match_id, partition, match_date in rows
    )
    con.execute(
        "CREATE VIEW kill_src AS SELECT *, " + _CLEAN_KILL_COLUMNS
        + f" FROM (VALUES {values}) AS t(match_id, map_partition, match_date)"
    )


def _detect(partition_by_map: List[Tuple[str, int]]) -> List[Tuple[str, int, str]]:
    con = duckdb.connect(":memory:")
    _create_kill_view(con, [(m, p, "2026-06-01") for m, p in partition_by_map])
    sql = build_dq_rejected_maps_select_sql(source_views={"kill_events": "kill_src"})
    return con.execute(
        f"SELECT match_id, map_partition, rejection_reason FROM ({sql}) ORDER BY match_id, map_partition"
    ).fetchall()


def test_partition_80_map_is_rejected_with_reason():
    assert _detect([("M80", 80)]) == [("M80", 80, _RANGE_REASON)]


@pytest.mark.parametrize("partition", [1, 2, 3, 4, 5])
def test_partitions_one_to_five_are_not_rejected(partition):
    assert _detect([("MOK", partition)]) == []


@pytest.mark.parametrize("partition", [-1, 0, 6])
def test_partitions_just_outside_range_are_rejected(partition):
    assert _detect([("MBAD", partition)]) == [("MBAD", partition, _RANGE_REASON)]


def test_only_the_out_of_range_map_of_a_match_is_rejected():
    rows = _detect([("M1", 1), ("M1", 2), ("M1", 80)])
    assert rows == [("M1", 80, _RANGE_REASON)]


def test_range_rejection_respects_the_date_window():
    con = duckdb.connect(":memory:")
    _create_kill_view(con, [("OLD", 80, "2026-01-01"), ("NEW", 80, "2026-06-01")])
    sql = build_dq_rejected_maps_select_sql(
        source_views={"kill_events": "kill_src"},
        run_predicate="match_date >= '2026-06-01' AND match_date <= '2026-06-30'",
    )
    assert con.execute(f"SELECT match_id FROM ({sql})").fetchall() == [("NEW",)]
