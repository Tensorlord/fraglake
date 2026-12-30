"""The lookups of the SteamID authority by player name, one definition for both repair paths."""

from __future__ import annotations

import duckdb
import pytest

from silver.pipeline.duckdb_entity_pipelines import KillEventsDuckDBPipeline
from silver.pipeline.steam_id_authority_lookups import lookup_queries

from duckdb_golden_helpers import build_kill_events_bronze_table, make_local_config

REAL_ID = 76561198000000021


def _authority(con: duckdb.DuckDBPyConnection, rows) -> None:
    """``authority`` with one row per ``(player_name, clan_name, steam_id_64)`` of match 1, map 1."""
    con.execute(
        "CREATE TEMP TABLE authority (match_id BIGINT, map_partition BIGINT, match_date DATE, "
        "player_name VARCHAR, clan_name VARCHAR, steam_id_64 BIGINT)"
    )
    con.executemany("INSERT INTO authority VALUES (1, 1, DATE '2026-04-11', ?, ?, ?)", [list(row) for row in rows])


def test_an_authority_row_without_a_clan_counts_by_name_and_not_by_name_and_clan():
    con = duckdb.connect(":memory:")
    _authority(
        con,
        [
            ("anna", "Red", 10),
            ("anna", None, 10),
            ("bo", None, 20),
            # One id per clan, two ids for the name.
            ("cy", "Red", 30),
            ("cy", None, 31),
            # Two ids under one name and clan.
            ("dee", "Red", 40),
            ("dee", "Red", 41),
            # No id.
            ("eve", "Red", 0),
            ("eve", "Red", None),
        ],
    )

    def rows(lookup: str, columns: str) -> set:
        return set(con.execute(f"SELECT {columns} FROM ({lookup_queries('authority')[lookup]})").fetchall())

    assert rows("unique_lookup", "player_name, clan_name, steam_id_64") == {("anna", "Red", 10), ("cy", "Red", 30)}
    assert rows("ambiguous_lookup", "player_name, clan_name") == {("dee", "Red")}
    assert rows("unique_name_steam", "player_name, steam_id_64") == {("anna", 10), ("bo", 20)}
    assert rows("ambiguous_name_steam", "player_name") == {("cy",), ("dee",)}


@pytest.mark.parametrize("day_lookups", [False, True], ids=["transform-ctes", "day-temp-tables"])
def test_both_repair_paths_take_the_assister_id_from_an_authority_row_without_a_clan(tmp_path, day_lookups):
    config = make_local_config(tmp_path / "bronze")
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = KillEventsDuckDBPipeline(con, config)
    _authority(con, [("helper", None, REAL_ID)])
    pipeline.set_authoritative_player_states_view("authority")
    con.register("bronze_kills", build_kill_events_bronze_table())
    con.execute(
        "CREATE TEMP VIEW kill_source AS SELECT * REPLACE ('helper' AS assister_name, "
        "CAST(111111 AS BIGINT) AS assister_steam_id) FROM bronze_kills"
    )
    if day_lookups:
        pipeline._prepare_shared_pre_transform_state("kill_source", authoritative_view_override="authority")

    rows = con.execute(f"SELECT assister_steam_id FROM ({pipeline._build_transform_sql('kill_source')})").fetchall()

    assert rows == [(REAL_ID,), (REAL_ID,)]
