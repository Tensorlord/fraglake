from datetime import date
from pathlib import Path

from pyspark.sql import Row
from pyspark.sql.types import (
    DateType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from silver.pipeline.base_pipeline import (
    BombEventsPipeline,
    DamageEventsPipeline,
    KillEventsPipeline,
)
from silver.pipeline.config_loader import load_config


AUTHORITATIVE_SCHEMA = StructType([
    StructField("match_id", LongType(), True),
    StructField("map_partition", LongType(), True),
    StructField("match_date", DateType(), True),
    StructField("player_name", StringType(), True),
    StructField("clan_name", StringType(), True),
    StructField("steam_id_64", LongType(), True),
])


def _load_config():
    config_path = Path(__file__).parents[1] / "pipeline" / "config.yaml"
    config = load_config(str(config_path))
    config.data_quality.logging["enabled"] = False
    config.data_quality.schema_validation["enabled"] = False
    return config


def _authoritative_df(spark, rows):
    return spark.createDataFrame(rows, schema=AUTHORITATIVE_SCHEMA)


def test_kill_events_repair_uses_authoritative_player_states(spark):
    pipeline = KillEventsPipeline(spark, _load_config())
    pipeline.set_authoritative_player_states(_authoritative_df(spark, [
        Row(
            match_id=101,
            map_partition=1,
            match_date=date(2026, 4, 11),
            player_name="pl_alpha",
            clan_name="Orions",
            steam_id_64=76561198000000001,
        ),
        Row(
            match_id=101,
            map_partition=1,
            match_date=date(2026, 4, 11),
            player_name="pl_bravo",
            clan_name="Team Bravo",
            steam_id_64=76561198000000099,
        ),
    ]))

    input_schema = StructType([
        StructField("match_id", LongType(), True),
        StructField("map_partition", LongType(), True),
        StructField("match_date", DateType(), True),
        StructField("killer_steam_id", LongType(), True),
        StructField("killer_name", StringType(), True),
        StructField("killer_clan_name", StringType(), True),
        StructField("assister_steam_id", LongType(), True),
        StructField("assister_name", StringType(), True),
    ])
    df = spark.createDataFrame([
        Row(
            match_id=101,
            map_partition=1,
            match_date=date(2026, 4, 11),
            killer_steam_id=76561198000000000,
            killer_name="pl_alpha",
            killer_clan_name="Orions",
            assister_steam_id=76561198000000104,
            assister_name="pl_bravo",
        )
    ], schema=input_schema)

    result = pipeline.apply_authoritative_steam_id_repairs(df).first()

    assert result["killer_steam_id"] == 76561198000000001
    assert result["assister_steam_id"] == 76561198000000099
    assert pipeline.stats["steam_id_repair"]["fields"]["killer_steam_id"]["rows_repaired"] == 1
    assert pipeline.stats["steam_id_repair"]["fields"]["assister_steam_id"]["rows_repaired"] == 1


def test_kill_events_repair_skips_ambiguous_assister_name_to_clan_resolution(spark):
    pipeline = KillEventsPipeline(spark, _load_config())
    pipeline.set_authoritative_player_states(_authoritative_df(spark, [
        Row(
            match_id=202,
            map_partition=2,
            match_date=date(2026, 4, 11),
            player_name="dup",
            clan_name="Team Cobalt",
            steam_id_64=76561198010000001,
        ),
        Row(
            match_id=202,
            map_partition=2,
            match_date=date(2026, 4, 11),
            player_name="dup",
            clan_name="Team Delta",
            steam_id_64=76561198010000002,
        ),
    ]))

    input_schema = StructType([
        StructField("match_id", LongType(), True),
        StructField("map_partition", LongType(), True),
        StructField("match_date", DateType(), True),
        StructField("assister_steam_id", LongType(), True),
        StructField("assister_name", StringType(), True),
    ])
    original_value = 76561198010000016
    df = spark.createDataFrame([
        Row(
            match_id=202,
            map_partition=2,
            match_date=date(2026, 4, 11),
            assister_steam_id=original_value,
            assister_name="dup",
        )
    ], schema=input_schema)

    result = pipeline.apply_authoritative_steam_id_repairs(df).first()

    assert result["assister_steam_id"] == original_value
    assert pipeline.stats["steam_id_repair"]["fields"]["assister_steam_id"]["skipped_ambiguous"] == 1


def test_kill_events_repair_updates_assister_when_name_has_multiple_clans_but_one_steam_id(spark):
    pipeline = KillEventsPipeline(spark, _load_config())
    pipeline.set_authoritative_player_states(_authoritative_df(spark, [
        Row(
            match_id=203,
            map_partition=2,
            match_date=date(2026, 4, 11),
            player_name="pl_charlie",
            clan_name="Orchid",
            steam_id_64=76561198990001097,
        ),
        Row(
            match_id=203,
            map_partition=2,
            match_date=date(2026, 4, 11),
            player_name="pl_charlie",
            clan_name="Larkspur Academy",
            steam_id_64=76561198990001097,
        ),
    ]))

    input_schema = StructType([
        StructField("match_id", LongType(), True),
        StructField("map_partition", LongType(), True),
        StructField("match_date", DateType(), True),
        StructField("assister_steam_id", LongType(), True),
        StructField("assister_name", StringType(), True),
    ])
    df = spark.createDataFrame([
        Row(
            match_id=203,
            map_partition=2,
            match_date=date(2026, 4, 11),
            assister_steam_id=76561198990001104,
            assister_name="pl_charlie",
        )
    ], schema=input_schema)

    result = pipeline.apply_authoritative_steam_id_repairs(df).first()

    assert result["assister_steam_id"] == 76561198990001097
    assert pipeline.stats["steam_id_repair"]["fields"]["assister_steam_id"]["rows_repaired"] == 1


def test_damage_events_repair_updates_attacker_steam_id(spark):
    pipeline = DamageEventsPipeline(spark, _load_config())
    pipeline.set_authoritative_player_states(_authoritative_df(spark, [
        Row(
            match_id=303,
            map_partition=1,
            match_date=date(2026, 4, 13),
            player_name="pl_delta",
            clan_name="Team Pinnacle",
            steam_id_64=76561198020000001,
        ),
    ]))

    input_schema = StructType([
        StructField("match_id", LongType(), True),
        StructField("map_partition", LongType(), True),
        StructField("match_date", DateType(), True),
        StructField("attacker_steam_id", LongType(), True),
        StructField("attacker_name", StringType(), True),
        StructField("attacker_clan_name", StringType(), True),
    ])
    df = spark.createDataFrame([
        Row(
            match_id=303,
            map_partition=1,
            match_date=date(2026, 4, 13),
            attacker_steam_id=76561198020000000,
            attacker_name="pl_delta",
            attacker_clan_name="Team Pinnacle",
        )
    ], schema=input_schema)

    result = pipeline.apply_authoritative_steam_id_repairs(df).first()

    assert result["attacker_steam_id"] == 76561198020000001
    assert pipeline.stats["steam_id_repair"]["fields"]["attacker_steam_id"]["rows_repaired"] == 1


def test_bomb_events_repair_updates_player_steam_id_and_skips_missing_clan(spark):
    pipeline = BombEventsPipeline(spark, _load_config())
    pipeline.set_authoritative_player_states(_authoritative_df(spark, [
        Row(
            match_id=404,
            map_partition=3,
            match_date=date(2026, 4, 11),
            player_name="pl_echo",
            clan_name="Team Cobalt",
            steam_id_64=76561198030000001,
        ),
        Row(
            match_id=404,
            map_partition=3,
            match_date=date(2026, 4, 11),
            player_name="pl_foxtrot",
            clan_name="Team Cobalt",
            steam_id_64=76561198030000002,
        ),
    ]))

    input_schema = StructType([
        StructField("match_id", LongType(), True),
        StructField("map_partition", LongType(), True),
        StructField("match_date", DateType(), True),
        StructField("player_steam_id", LongType(), True),
        StructField("player_name", StringType(), True),
        StructField("player_clan_name", StringType(), True),
    ])
    df = spark.createDataFrame([
        Row(
            match_id=404,
            map_partition=3,
            match_date=date(2026, 4, 11),
            player_steam_id=76561198030000016,
            player_name="pl_echo",
            player_clan_name="Team Cobalt",
        ),
        Row(
            match_id=404,
            map_partition=3,
            match_date=date(2026, 4, 11),
            player_steam_id=76561198030000032,
            player_name="pl_foxtrot",
            player_clan_name=None,
        ),
    ], schema=input_schema)

    rows = pipeline.apply_authoritative_steam_id_repairs(df).collect()
    assert rows[0]["player_steam_id"] == 76561198030000001
    assert rows[1]["player_steam_id"] == 76561198030000032
    assert pipeline.stats["steam_id_repair"]["fields"]["player_steam_id"]["rows_repaired"] == 1
    assert pipeline.stats["steam_id_repair"]["fields"]["player_steam_id"]["skipped_missing_key"] == 1


def test_kill_events_deduplication_uses_repaired_ids(spark):
    pipeline = KillEventsPipeline(spark, _load_config())
    pipeline.set_authoritative_player_states(_authoritative_df(spark, [
        Row(
            match_id=505,
            map_partition=1,
            match_date=date(2026, 4, 13),
            player_name="pl_golf",
            clan_name="Zenith",
            steam_id_64=76561198040000001,
        ),
    ]))

    input_schema = StructType([
        StructField("tick", LongType(), True),
        StructField("match_id", LongType(), True),
        StructField("map_partition", LongType(), True),
        StructField("round_num", LongType(), True),
        StructField("match_date", DateType(), True),
        StructField("killer_steam_id", LongType(), True),
        StructField("killer_name", StringType(), True),
        StructField("killer_clan_name", StringType(), True),
        StructField("victim_steam_id", LongType(), True),
    ])
    df = spark.createDataFrame([
        Row(
            tick=100,
            match_id=505,
            map_partition=1,
            round_num=1,
            match_date=date(2026, 4, 13),
            killer_steam_id=76561198040000000,
            killer_name="pl_golf",
            killer_clan_name="Zenith",
            victim_steam_id=76561198049999999,
        ),
        Row(
            tick=100,
            match_id=505,
            map_partition=1,
            round_num=1,
            match_date=date(2026, 4, 13),
            killer_steam_id=76561198040000001,
            killer_name="pl_golf",
            killer_clan_name="Zenith",
            victim_steam_id=76561198049999999,
        ),
    ], schema=input_schema)

    repaired = pipeline.apply_authoritative_steam_id_repairs(df)
    deduplicated = pipeline.apply_configured_deduplication(repaired)

    assert deduplicated.count() == 1


def test_kill_events_deduplication_uses_keys_only_with_map_columns(spark):
    pipeline = KillEventsPipeline(spark, _load_config())

    input_schema = StructType([
        StructField("tick", LongType(), True),
        StructField("match_id", LongType(), True),
        StructField("map_partition", LongType(), True),
        StructField("round_num", LongType(), True),
        StructField("killer_steam_id", LongType(), True),
        StructField("victim_steam_id", LongType(), True),
        StructField("victim_inventory_snapshot", MapType(StringType(), LongType()), True),
    ])
    df = spark.createDataFrame([
        Row(
            tick=100,
            match_id=505,
            map_partition=1,
            round_num=1,
            killer_steam_id=76561198040000001,
            victim_steam_id=76561198049999999,
            victim_inventory_snapshot={"ak47": 1},
        ),
        Row(
            tick=100,
            match_id=505,
            map_partition=1,
            round_num=1,
            killer_steam_id=76561198040000001,
            victim_steam_id=76561198049999999,
            victim_inventory_snapshot={"deagle": 1},
        ),
    ], schema=input_schema)

    deduplicated = pipeline.apply_configured_deduplication(df)

    assert deduplicated.count() == 1
