from pathlib import Path

import duckdb

from silver.pipeline.config_loader import load_config
from silver.pipeline.duckdb_entity_pipelines import (
    FlashEventsDuckDBPipeline,
)

PIPELINE_DIR = Path(__file__).resolve().parent.parent / "pipeline"


def test_flash_events_duckdb_uses_raw_seconds_for_team_flash():
    config = load_config(str(PIPELINE_DIR / "config_local.yaml"))
    config.data_quality.clan_name_cleaning["enabled"] = False
    con = duckdb.connect(":memory:")
    pipeline = FlashEventsDuckDBPipeline(con, config)

    con.execute(
        """
CREATE OR REPLACE TEMP VIEW flash_source AS
SELECT
    1::BIGINT AS tick,
    101::BIGINT AS match_id,
    1::BIGINT AS map_partition,
    DATE '2026-04-30' AS match_date,
    1::INT AS round_num,
    1::INT AS round_start_count,
    76561198000000001::BIGINT AS flasher_steam_id,
    76561198000000002::BIGINT AS flashed_steam_id,
    2::INT AS flasher_team,
    2::INT AS flashed_team,
    2.5::DOUBLE AS flash_duration_raw,
    'flasher' AS flasher_name,
    'flashed' AS flashed_name,
    'Team A' AS flasher_clan_name,
    'Team A' AS flashed_clan_name,
    struct_pack(x := 0.0, y := 0.0, z := 0.0) AS flasher_pos,
    struct_pack(x := 0.0, y := 0.0, z := 0.0) AS flashed_pos,
    'de_dust2' AS map_name,
    9001::BIGINT AS match_key,
    20260430::INT AS match_date_key,
    TIMESTAMP '2026-04-30 10:00:00' AS match_datetime,
    77::BIGINT AS event_key,
    'Major' AS event_name,
    11::BIGINT AS team1_key,
    22::BIGINT AS team2_key,
    'Team A' AS team1_name,
    'Team B' AS team2_name,
    1001::INT AS team1_hltv_id,
    1002::INT AS team2_hltv_id,
    DATE '2026-04-30' AS ingest_date
UNION ALL
SELECT
    2::BIGINT,
    101::BIGINT,
    1::BIGINT,
    DATE '2026-04-30',
    1::INT,
    1::INT,
    76561198000000001::BIGINT,
    76561198000000003::BIGINT,
    2::INT,
    2::INT,
    1.9::DOUBLE,
    'flasher',
    'flashed',
    'Team A',
    'Team A',
    struct_pack(x := 0.0, y := 0.0, z := 0.0),
    struct_pack(x := 0.0, y := 0.0, z := 0.0),
    'de_dust2',
    9001::BIGINT,
    20260430::INT,
    TIMESTAMP '2026-04-30 10:00:00',
    77::BIGINT,
    'Major',
    11::BIGINT,
    22::BIGINT,
    'Team A',
    'Team B',
    1001::INT,
    1002::INT,
    DATE '2026-04-30'
UNION ALL
SELECT
    3::BIGINT,
    101::BIGINT,
    1::BIGINT,
    DATE '2026-04-30',
    1::INT,
    1::INT,
    76561198000000001::BIGINT,
    76561198000000004::BIGINT,
    2::INT,
    3::INT,
    4.0::DOUBLE,
    'flasher',
    'flashed',
    'Team A',
    'Team B',
    struct_pack(x := 0.0, y := 0.0, z := 0.0),
    struct_pack(x := 0.0, y := 0.0, z := 0.0),
    'de_dust2',
    9001::BIGINT,
    20260430::INT,
    TIMESTAMP '2026-04-30 10:00:00',
    77::BIGINT,
    'Major',
    11::BIGINT,
    22::BIGINT,
    'Team A',
    'Team B',
    1001::INT,
    1002::INT,
    DATE '2026-04-30'
"""
    )

    rows = {
        row[0]: row
        for row in con.execute(
            f"""
SELECT tick, is_team_flash, flash_duration_raw, flash_duration_seconds
FROM ({pipeline._build_transform_sql("flash_source")}) AS transformed
ORDER BY tick
"""
        ).fetchall()
    }

    assert rows[1][1] is True
    assert rows[2][1] is False
    assert rows[3][1] is False
    assert rows[1][3] == rows[1][2]
    assert rows[1][3] == 2.5
