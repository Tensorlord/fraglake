"""Rounded steam ids of silver kill and damage events repaired by map.

Bronze rows ingested 2026-02-05..2026-04-13 hold steam ids that went through a
float64 column: a rounded id is a multiple of 16, 1..8 from the real id. The
``(name, clan)`` lookup of the authority misses a row whose raw clan is a spelling
variant of the authoritative clan (a real map: "Aldoria", "Aldoriam", "ALDORIA
GLADIATORS", "Kestrel" for one player), so the rounded id stayed in silver and the
same demo ingested twice (rounded, then real ids) kept both copies of a row.
The map rule of ``steam_id_map_repair`` repairs it whatever name and clan the row
carries.

Ids used (base B = 76561198000000000, a multiple of 16; the rounding step is 16):
B+3 is the real id of the player whose rounded id is B (3 away); B+405 has the
rounded id B+400 (5 away); B+16 is a real id that is itself a multiple of 16.
"""

from __future__ import annotations

from pathlib import Path
from typing import List

import duckdb
import pytest

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_entity_pipelines import (
    DamageEventsDuckDBPipeline,
    KillEventsDuckDBPipeline,
)

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"

BASE = 76561198000000000
REAL_PL_ALPHA = BASE + 3
ROUNDED_PL_ALPHA = BASE
REAL_PL_BRAVO = BASE + 405
ROUNDED_PL_BRAVO = BASE + 400
REAL_MULTIPLE_OF_16 = BASE + 16
MAP = (101, 1)

AUTHORITY_ROWS = [
    # match_id, map_partition, name, authoritative (single) clan, real steam id
    (101, 1, "pl_alpha", "Orions", REAL_PL_ALPHA),
    (101, 1, "pl_bravo", "Orions", REAL_PL_BRAVO),
    (101, 1, "pl_hotel", "Zenith", REAL_MULTIPLE_OF_16),
    (202, 1, "pl_delta", "Pinnacle", BASE + 10_003),
]


def _config():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.monitoring.track_metrics = True
    config.data_quality.clan_name_cleaning["enabled"] = False
    return config


def _authority_view(con: duckdb.DuckDBPyConnection, rows=AUTHORITY_ROWS) -> None:
    selects = [
        f"SELECT {m}::BIGINT AS match_id, {p}::BIGINT AS map_partition, "
        f"DATE '2026-03-26' AS match_date, '{name}' AS player_name, "
        f"'{clan}' AS clan_name, {sid}::BIGINT AS steam_id_64"
        for m, p, name, clan, sid in rows
    ]
    con.execute(
        "CREATE OR REPLACE TEMP VIEW authority AS " + "\nUNION ALL\n".join(selects)
    )


def _kill_select(tick: int, killer_id: int, killer: str, clan: str, assister_id: int = 0, assister: str = "") -> str:
    assister_id_sql = f"{assister_id}::BIGINT" if assister_id else "NULL::BIGINT"
    assister_sql = f"'{assister}'" if assister else "NULL::VARCHAR"
    return f"""
SELECT
    {MAP[0]}::BIGINT AS match_id,
    {MAP[1]}::BIGINT AS map_partition,
    DATE '2026-03-26' AS match_date,
    {tick}::BIGINT AS tick,
    1::INT AS round_num,
    1::INT AS round_start_count,
    {killer_id}::BIGINT AS killer_steam_id,
    '{killer}' AS killer_name,
    '{clan}' AS killer_clan_name,
    {assister_id_sql} AS assister_steam_id,
    {assister_sql} AS assister_name,
    76561198009999999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'ClanB' AS victim_clan_name,
    2::INT AS killer_team,
    3::INT AS victim_team,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    1.5::DOUBLE AS distance,
    FALSE AS is_headshot,
    0::INT AS penetrated_objects,
    NULL::MAP(VARCHAR, BIGINT) AS killer_inventory_snapshot,
    NULL::MAP(VARCHAR, BIGINT) AS victim_inventory_snapshot,
    1::INT AS hit_group,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260326::INT AS match_date_key,
    TIMESTAMP '2026-03-26 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-07' AS ingest_date
""".strip()


def _damage_select(tick: int, attacker_id: int, attacker: str, clan: str) -> str:
    return f"""
SELECT
    {MAP[0]}::BIGINT AS match_id,
    {MAP[1]}::BIGINT AS map_partition,
    DATE '2026-03-26' AS match_date,
    {tick}::BIGINT AS tick,
    1::INT AS round_num,
    1::INT AS round_start_count,
    0::INT AS round_start_tick,
    10.0::DOUBLE AS game_time,
    FALSE AS is_bomb_planted,
    {attacker_id}::BIGINT AS attacker_steam_id,
    '{attacker}' AS attacker_name,
    '{clan}' AS attacker_clan_name,
    76561198009999999::BIGINT AS victim_steam_id,
    'victim' AS victim_name,
    'ClanB' AS victim_clan_name,
    303::INT AS weapon_type,
    4::INT AS weapon_class,
    1::INT AS hit_group,
    20::INT AS health_damage,
    5::INT AS armor_damage,
    80::INT AS health_remaining,
    95::INT AS armor_remaining,
    2::INT AS attacker_team,
    3::INT AS victim_team,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260326::INT AS match_date_key,
    TIMESTAMP '2026-03-26 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team One' AS team1_name,
    'Team Two' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-07' AS ingest_date
""".strip()


def _run(pipeline_class, source_selects: List[str], column: str, *, shared: bool, authority_rows=AUTHORITY_ROWS):
    """Rows of ``column`` ordered by tick, and the pipeline (for its stats)."""

    con = duckdb.connect(":memory:")
    pipeline = pipeline_class(con, _config(), steam_id_authority_source="economy_events")
    _authority_view(con, authority_rows)
    pipeline.set_authoritative_player_states_view("authority")
    con.execute("CREATE OR REPLACE TEMP VIEW source_view AS " + "\nUNION ALL\n".join(source_selects))
    if shared:
        pipeline._prepare_shared_pre_transform_state(
            "source_view", authoritative_view_override="authority"
        )
    sql = pipeline._build_transform_sql("source_view")
    rows = con.execute(f"SELECT tick, {column} FROM ({sql}) ORDER BY tick").fetchall()
    return rows, pipeline


def _kill(selects, *, shared, column="killer_steam_id", authority_rows=AUTHORITY_ROWS):
    return _run(KillEventsDuckDBPipeline, selects, column, shared=shared, authority_rows=authority_rows)


@pytest.fixture(params=[False, True], ids=["chunk_ctes", "shared_state"])
def shared(request):
    return request.param


def test_rounded_killer_id_is_repaired_when_the_raw_clan_is_a_spelling_variant(shared):
    # The authority knows pl_alpha only with clan "Orions"; the row says "Orion".
    rows, pipeline = _kill(
        [_kill_select(100, ROUNDED_PL_ALPHA, "pl_alpha", "Orion")], shared=shared
    )

    assert rows == [(100, REAL_PL_ALPHA)]
    stats = pipeline.stats["steam_id_repair"]["fields"]["killer_steam_id"]
    assert stats["rows_repaired_by_map"] == 1
    assert stats["rows_repaired"] == 0


def test_name_and_clan_repair_still_counts_as_such(shared):
    rows, pipeline = _kill(
        [_kill_select(100, ROUNDED_PL_ALPHA, "pl_alpha", "Orions")], shared=shared
    )

    assert rows == [(100, REAL_PL_ALPHA)]
    stats = pipeline.stats["steam_id_repair"]["fields"]["killer_steam_id"]
    assert stats["rows_repaired"] == 1
    assert stats["rows_repaired_by_map"] == 0


def test_rounded_killer_id_is_repaired_when_the_name_is_unknown_to_the_authority(shared):
    rows, _ = _kill(
        [_kill_select(100, ROUNDED_PL_BRAVO, "pl_bravo-renamed", "Elsewhere")], shared=shared
    )

    assert rows == [(100, REAL_PL_BRAVO)]


def test_rounded_assister_id_is_repaired_by_map(shared):
    rows, _ = _kill(
        [
            _kill_select(
                100,
                REAL_PL_ALPHA,
                "pl_alpha",
                "Orions",
                assister_id=ROUNDED_PL_BRAVO,
                assister="no-such-name",
            )
        ],
        shared=shared,
        column="assister_steam_id",
    )

    assert rows == [(100, REAL_PL_BRAVO)]


def test_rounded_attacker_id_is_repaired_by_map(shared):
    rows, pipeline = _run(
        DamageEventsDuckDBPipeline,
        [_damage_select(100, ROUNDED_PL_ALPHA, "pl_alpha", "Orion")],
        "attacker_steam_id",
        shared=shared,
    )

    assert rows == [(100, REAL_PL_ALPHA)]
    assert (
        pipeline.stats["steam_id_repair"]["fields"]["attacker_steam_id"]["rows_repaired_by_map"]
        == 1
    )


def test_the_same_demo_ingested_with_rounded_and_real_ids_keeps_one_row(shared):
    rows, _ = _kill(
        [
            _kill_select(100, ROUNDED_PL_ALPHA, "pl_alpha", "Orion"),
            _kill_select(100, REAL_PL_ALPHA, "pl_alpha", "Orions"),
        ],
        shared=shared,
    )

    assert rows == [(100, REAL_PL_ALPHA)]


def test_a_real_id_that_is_a_multiple_of_16_is_left_alone(shared):
    # pl_hotel's real id is a multiple of 16 and a reference id of the map; pl_alpha's real
    # id lies 3 away from it, so it must not be taken for a rounded id either.
    rows, pipeline = _kill(
        [
            _kill_select(100, REAL_MULTIPLE_OF_16, "pl_hotel", "Zenith"),
            _kill_select(200, REAL_MULTIPLE_OF_16, "pl_hotel", "Zenth"),
        ],
        shared=shared,
    )

    assert rows == [(100, REAL_MULTIPLE_OF_16), (200, REAL_MULTIPLE_OF_16)]
    assert pipeline.stats["steam_id_repair"]["fields"]["killer_steam_id"]["rows_repaired_by_map"] == 0


def test_a_rounded_id_with_two_candidates_on_the_map_is_left_alone(shared):
    # BASE is 3 away from pl_alpha's id and 5 away from this second player: no unique id.
    second_candidate = BASE - 5
    authority = AUTHORITY_ROWS + [(101, 1, "twin", "Orions", second_candidate)]
    rows, _ = _kill(
        [_kill_select(100, ROUNDED_PL_ALPHA, "pl_alpha", "Orion")],
        shared=shared,
        authority_rows=authority,
    )

    assert rows == [(100, ROUNDED_PL_ALPHA)]


def test_an_id_that_is_no_multiple_of_16_is_left_alone(shared):
    unknown_real_id = BASE + 7  # 4 away from nothing: 7 is no multiple of 16
    rows, _ = _kill(
        [_kill_select(100, unknown_real_id, "newcomer", "Elsewhere")], shared=shared
    )

    assert rows == [(100, unknown_real_id)]


def test_a_map_without_authority_ids_keeps_the_id(shared):
    # Only another map has reference ids and none lies within 8 of the id.
    authority = [(202, 1, "pl_delta", "Pinnacle", BASE + 10_003)]
    rows, _ = _kill(
        [_kill_select(100, ROUNDED_PL_ALPHA, "pl_alpha", "Orion")],
        shared=shared,
        authority_rows=authority,
    )

    assert rows == [(100, ROUNDED_PL_ALPHA)]
