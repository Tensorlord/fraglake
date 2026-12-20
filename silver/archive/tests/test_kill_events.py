from pathlib import Path
from pyspark.sql import Row
from pyspark.sql.types import (
    StructType, StructField, LongType, IntegerType, DoubleType, FloatType,
    StringType, BooleanType, MapType
)
from chispa.dataframe_comparer import assert_df_equality

from silver.kill_events import transform_kill_events_silver
from silver.kill_events import validate_kill_events
from silver.pipeline.config_loader import load_config
from silver.pipeline.base_pipeline import KillEventsPipeline


def _position(x, y, z):
    return Row(x=float(x), y=float(y), z=float(z))


def _kill_input_schema():
    pos_schema = StructType([
        StructField("x", DoubleType(), True),
        StructField("y", DoubleType(), True),
        StructField("z", DoubleType(), True),
    ])

    return StructType([
        StructField("tick", LongType(), True),
        StructField("match_id", LongType(), True),
        StructField("round_num", IntegerType(), True),
        StructField("game_time", DoubleType(), True),
        StructField("round_start_tick", LongType(), True),
        StructField("is_bomb_planted", BooleanType(), True),
        StructField("bomb_plant_tick", LongType(), True),
        StructField("bomb_time_remaining", DoubleType(), True),
        StructField("bomb_time_since_plant", DoubleType(), True),
        StructField("killer_steam_id", LongType(), True),
        StructField("killer_name", StringType(), True),
        StructField("killer_team", IntegerType(), True),
        StructField("killer_clan_name", StringType(), True),
        StructField("killer_pos", pos_schema, True),
        StructField("killer_view_x", FloatType(), True),
        StructField("killer_view_y", FloatType(), True),
        StructField("victim_steam_id", LongType(), True),
        StructField("victim_name", StringType(), True),
        StructField("victim_team", IntegerType(), True),
        StructField("victim_clan_name", StringType(), True),
        StructField("victim_pos", pos_schema, True),
        StructField("victim_view_x", FloatType(), True),
        StructField("victim_view_y", FloatType(), True),
        StructField("assister_steam_id", LongType(), True),
        StructField("assister_name", StringType(), True),
        StructField("killer_inventory_snapshot", MapType(StringType(), LongType()), True),
        StructField("victim_inventory_snapshot", MapType(StringType(), LongType()), True),
        StructField("weapon_type", IntegerType(), True),
        StructField("weapon_class", IntegerType(), True),
        StructField("is_headshot", BooleanType(), True),
        StructField("no_scope", BooleanType(), True),
        StructField("through_smoke", BooleanType(), True),
        StructField("assisted_flash", BooleanType(), True),
        StructField("attacker_blind", BooleanType(), True),
        StructField("penetrated_objects", IntegerType(), True),
        StructField("distance", DoubleType(), True),
        StructField("map_name", StringType(), True),
        StructField("map_partition", LongType(), True),
    ])


def test_transform_kill_events_silver_core_fields(spark):
    pos_schema = StructType([
        StructField("x", DoubleType(), True),
        StructField("y", DoubleType(), True),
        StructField("z", DoubleType(), True),
    ])

    schema = StructType([
        StructField("tick", LongType(), True),
        StructField("match_id", LongType(), True),
        StructField("round_num", IntegerType(), True),
        StructField("game_time", DoubleType(), True),
        StructField("round_start_tick", LongType(), True),
        StructField("is_bomb_planted", BooleanType(), True),
        StructField("bomb_plant_tick", LongType(), True),
        StructField("bomb_time_remaining", DoubleType(), True),
        StructField("bomb_time_since_plant", DoubleType(), True),
        StructField("killer_steam_id", LongType(), True),
        StructField("killer_name", StringType(), True),
        StructField("killer_team", IntegerType(), True),
        StructField("killer_clan_name", StringType(), True),
        StructField("killer_pos", pos_schema, True),
        StructField("killer_view_x", FloatType(), True),
        StructField("killer_view_y", FloatType(), True),
        StructField("victim_steam_id", LongType(), True),
        StructField("victim_name", StringType(), True),
        StructField("victim_team", IntegerType(), True),
        StructField("victim_clan_name", StringType(), True),
        StructField("victim_pos", pos_schema, True),
        StructField("victim_view_x", FloatType(), True),
        StructField("victim_view_y", FloatType(), True),
        StructField("assister_steam_id", LongType(), True),
        StructField("assister_name", StringType(), True),
        StructField("killer_inventory_snapshot", MapType(StringType(), LongType()), True),
        StructField("victim_inventory_snapshot", MapType(StringType(), LongType()), True),
        StructField("weapon_type", IntegerType(), True),
        StructField("weapon_class", IntegerType(), True),
        StructField("is_headshot", BooleanType(), True),
        StructField("no_scope", BooleanType(), True),
        StructField("through_smoke", BooleanType(), True),
        StructField("assisted_flash", BooleanType(), True),
        StructField("attacker_blind", BooleanType(), True),
        StructField("penetrated_objects", IntegerType(), True),
        StructField("distance", DoubleType(), True),
        StructField("map_name", StringType(), True),
        StructField("map_partition", LongType(), True),
    ])

    input_rows = [
        Row(
            tick=128,
            match_id=1,
            round_num=1,
            game_time=10.0,
            round_start_tick=64,
            is_bomb_planted=False,
            bomb_plant_tick=50,
            bomb_time_remaining=30.0,
            bomb_time_since_plant=10.0,
            killer_steam_id=111,
            killer_name="killer",
            killer_team=2,
            killer_clan_name="ClanA",
            killer_pos=_position(1, 2, 3),
            killer_view_x=1.0,
            killer_view_y=2.0,
            victim_steam_id=222,
            victim_name="victim",
            victim_team=3,
            victim_clan_name="ClanB",
            victim_pos=_position(4, 5, 6),
            victim_view_x=3.0,
            victim_view_y=4.0,
            assister_steam_id=None,
            assister_name=None,
            killer_inventory_snapshot={"405": 1, "303": 1},
            victim_inventory_snapshot={"405": 1},
            weapon_type=303,
            weapon_class=4,
            is_headshot=True,
            no_scope=False,
            through_smoke=False,
            assisted_flash=False,
            attacker_blind=False,
            penetrated_objects=2,
            distance=100.0,
            map_name="de_dust2",
            map_partition=1,
        )
    ]

    df = spark.createDataFrame(input_rows, schema=_kill_input_schema())
    result = transform_kill_events_silver(df, enable_quality_checks=False, tick_rate=64)

    result_subset = result.select(
        "killer_team",
        "victim_team",
        "weapon_class",
        "weapon",
        "is_wallbang",
        "round_time",
        "is_knife_kill",
        "is_suicide",
        "is_team_kill",
        "kill_type",
        "killer_inventory_snapshot",
        "killer_inventory_snapshot_name",
    )

    expected_rows = [
        Row(
            killer_team="T",
            victim_team="CT",
            weapon_class="Rifle",
            weapon="AK-47",
            is_wallbang=True,
            round_time=1.0,
            is_knife_kill=False,
            is_suicide=False,
            is_team_kill=False,
            kill_type="NormalKill",
            killer_inventory_snapshot={"303": 1},
            killer_inventory_snapshot_name={"AK-47": 1},
        )
    ]

    expected_df = spark.createDataFrame(expected_rows)
    assert_df_equality(result_subset, expected_df, ignore_nullable=True)


def test_transform_kill_events_silver_column_order_and_presence(spark):
    df = spark.createDataFrame([
        Row(
            tick=1,
            match_id=1,
            round_num=1,
            game_time=1.0,
            round_start_tick=0,
            is_bomb_planted=False,
            bomb_plant_tick=None,
            bomb_time_remaining=None,
            bomb_time_since_plant=None,
            killer_steam_id=1,
            killer_name="k",
            killer_team=2,
            killer_clan_name="ClanA",
            killer_pos=_position(0, 0, 0),
            killer_view_x=0.0,
            killer_view_y=0.0,
            victim_steam_id=2,
            victim_name="v",
            victim_team=3,
            victim_clan_name="ClanB",
            victim_pos=_position(1, 1, 1),
            victim_view_x=0.0,
            victim_view_y=0.0,
            assister_steam_id=None,
            assister_name=None,
            killer_inventory_snapshot={"303": 1},
            victim_inventory_snapshot={"303": 1},
            weapon_type=303,
            weapon_class=4,
            is_headshot=False,
            no_scope=False,
            through_smoke=False,
            assisted_flash=False,
            attacker_blind=False,
            penetrated_objects=0,
            distance=10.0,
            map_name="de_dust2",
            map_partition=1,
        )
    ], schema=_kill_input_schema())
    result = transform_kill_events_silver(df, enable_quality_checks=False, tick_rate=64)

    expected_start = [
        "event_id",
        "tick",
        "round_num",
        "game_time",
        "round_start_tick",
    ]
    assert result.columns[:5] == expected_start
    assert result.select("event_id").first()["event_id"] is None
    assert "match_id" in result.columns
    assert "map_partition" in result.columns
    assert "map_name" in result.columns


def test_transform_kill_events_silver_preserves_event_id_when_present(spark):
    schema = StructType([StructField("event_id", StringType(), True)] + _kill_input_schema().fields)
    df = spark.createDataFrame([
        Row(
            event_id="kill-event-1",
            tick=1,
            match_id=1,
            round_num=1,
            game_time=1.0,
            round_start_tick=0,
            is_bomb_planted=False,
            bomb_plant_tick=None,
            bomb_time_remaining=None,
            bomb_time_since_plant=None,
            killer_steam_id=1,
            killer_name="k",
            killer_team=2,
            killer_clan_name="ClanA",
            killer_pos=_position(0, 0, 0),
            killer_view_x=0.0,
            killer_view_y=0.0,
            victim_steam_id=2,
            victim_name="v",
            victim_team=3,
            victim_clan_name="ClanB",
            victim_pos=_position(1, 1, 1),
            victim_view_x=0.0,
            victim_view_y=0.0,
            assister_steam_id=None,
            assister_name=None,
            killer_inventory_snapshot={"303": 1},
            victim_inventory_snapshot={"303": 1},
            weapon_type=303,
            weapon_class=4,
            is_headshot=False,
            no_scope=False,
            through_smoke=False,
            assisted_flash=False,
            attacker_blind=False,
            penetrated_objects=0,
            distance=10.0,
            map_name="de_dust2",
            map_partition=1,
        )
    ], schema=schema)

    result = transform_kill_events_silver(df, enable_quality_checks=False, tick_rate=64)

    assert result.select("event_id").first()["event_id"] == "kill-event-1"


def test_transform_kill_events_silver_edge_cases(spark):
    input_rows = [
        Row(
            tick=1,
            match_id=1,
            round_num=1,
            game_time=1.0,
            round_start_tick=0,
            is_bomb_planted=False,
            bomb_plant_tick=None,
            bomb_time_remaining=None,
            bomb_time_since_plant=None,
            killer_steam_id=1,
            killer_name="k",
            killer_team=2,
            killer_clan_name="ClanA",
            killer_pos=_position(0, 0, 0),
            killer_view_x=0.0,
            killer_view_y=0.0,
            victim_steam_id=1,
            victim_name="k",
            victim_team=2,
            victim_clan_name="ClanA",
            victim_pos=_position(1, 1, 1),
            victim_view_x=0.0,
            victim_view_y=0.0,
            assister_steam_id=None,
            assister_name=None,
            killer_inventory_snapshot={"405": 1},
            victim_inventory_snapshot={"405": 1},
            weapon_type=405,
            weapon_class=6,
            is_headshot=False,
            no_scope=False,
            through_smoke=False,
            assisted_flash=False,
            attacker_blind=False,
            penetrated_objects=0,
            distance=1.0,
            map_name="de_dust2",
            map_partition=1,
        )
    ]
    df = spark.createDataFrame(input_rows, schema=_kill_input_schema())
    result = transform_kill_events_silver(df, enable_quality_checks=False, tick_rate=64)
    row = result.select(
        "is_suicide",
        "is_team_kill",
        "kill_type",
        "killer_inventory_snapshot",
        "killer_inventory_snapshot_name",
    ).first()

    assert row["is_suicide"] is True
    assert row["is_team_kill"] is False
    assert row["kill_type"] == "Suicide"
    assert row["killer_inventory_snapshot"] == {}
    assert row["killer_inventory_snapshot_name"] == {}


def test_validate_kill_events_flags(spark):
    schema = StructType([
        StructField("killer_steam_id", LongType(), True),
        StructField("victim_steam_id", LongType(), True),
        StructField("distance", DoubleType(), True),
        StructField("killer_team_id", IntegerType(), True),
        StructField("victim_team_id", IntegerType(), True),
    ])
    df = spark.createDataFrame(
        [
            Row(
                killer_steam_id=None,
                victim_steam_id=2,
                distance=5000.0,
                killer_team_id=2,
                victim_team_id=2,
            )
        ],
        schema=schema,
    )
    checked = validate_kill_events(df)
    row = checked.select(
        "has_valid_killer",
        "has_valid_victim",
        "has_valid_distance",
        "is_same_team_kill",
    ).first()

    assert row["has_valid_killer"] is False
    assert row["has_valid_victim"] is True
    assert row["has_valid_distance"] is False
    assert row["is_same_team_kill"] is True


def test_kill_events_pipeline_adds_metadata(spark):
    config_path = Path(__file__).parents[1] / "pipeline" / "config.yaml"
    config = load_config(str(config_path))
    pipeline = KillEventsPipeline(spark, config)

    df = spark.createDataFrame([
        Row(
            tick=1,
            match_id=1,
            round_num=1,
            game_time=1.0,
            round_start_tick=0,
            is_bomb_planted=False,
            bomb_plant_tick=None,
            bomb_time_remaining=None,
            bomb_time_since_plant=None,
            killer_steam_id=1,
            killer_name="k",
            killer_team=2,
            killer_clan_name="ClanA",
            killer_pos=_position(0, 0, 0),
            killer_view_x=0.0,
            killer_view_y=0.0,
            victim_steam_id=2,
            victim_name="v",
            victim_team=3,
            victim_clan_name="ClanB",
            victim_pos=_position(1, 1, 1),
            victim_view_x=0.0,
            victim_view_y=0.0,
            assister_steam_id=None,
            assister_name=None,
            killer_inventory_snapshot={"303": 1},
            victim_inventory_snapshot={"303": 1},
            weapon_type=303,
            weapon_class=4,
            is_headshot=False,
            no_scope=False,
            through_smoke=False,
            assisted_flash=False,
            attacker_blind=False,
            penetrated_objects=0,
            distance=10.0,
            map_name="de_dust2",
            map_partition=1,
        )
    ], schema=_kill_input_schema())

    result = pipeline.transform(df)
    assert "transformation_timestamp" in result.columns
    assert "source_system" in result.columns
    assert "pipeline_version" in result.columns
    assert "pipeline_environment" in result.columns


def test_kill_events_pipeline_deduplicates_bronze_rows(spark):
    config_path = Path(__file__).parents[1] / "pipeline" / "config.yaml"
    config = load_config(str(config_path))
    config.data_quality.logging["enabled"] = False
    config.data_quality.schema_validation["enabled"] = False
    pipeline = KillEventsPipeline(spark, config)

    row = Row(
        tick=1,
        match_id=1,
        round_num=1,
        game_time=1.0,
        round_start_tick=0,
        is_bomb_planted=False,
        bomb_plant_tick=None,
        bomb_time_remaining=None,
        bomb_time_since_plant=None,
        killer_steam_id=1,
        killer_name="k",
        killer_team=2,
        killer_clan_name="ClanA",
        killer_pos=_position(0, 0, 0),
        killer_view_x=0.0,
        killer_view_y=0.0,
        victim_steam_id=2,
        victim_name="v",
        victim_team=3,
        victim_clan_name="ClanB",
        victim_pos=_position(1, 1, 1),
        victim_view_x=0.0,
        victim_view_y=0.0,
        assister_steam_id=None,
        assister_name=None,
        killer_inventory_snapshot={"303": 1},
        victim_inventory_snapshot={"303": 1},
        weapon_type=303,
        weapon_class=4,
        is_headshot=False,
        no_scope=False,
        through_smoke=False,
        assisted_flash=False,
        attacker_blind=False,
        penetrated_objects=0,
        distance=10.0,
        map_name="de_dust2",
        map_partition=1,
    )
    df = spark.createDataFrame([row, row], schema=_kill_input_schema())

    result = pipeline.transform(df)

    assert result.count() == 1
