from pathlib import Path
from pyspark.sql import Row
from pyspark.sql.types import (
    StructType, StructField, LongType, IntegerType, DoubleType, StringType
)
from silver.damage_events import transform_damage_events_silver
from silver.damage_events import validate_damage_events
from silver.pipeline.config_loader import load_config
from silver.pipeline.base_pipeline import DamageEventsPipeline


def _position(x, y, z):
    return Row(x=float(x), y=float(y), z=float(z))


def _damage_input_schema():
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
        StructField("attacker_steam_id", LongType(), True),
        StructField("attacker_name", StringType(), True),
        StructField("attacker_team_id", IntegerType(), True),
        StructField("attacker_clan_name", StringType(), True),
        StructField("attacker_pos", pos_schema, True),
        StructField("victim_steam_id", LongType(), True),
        StructField("victim_name", StringType(), True),
        StructField("victim_team_id", IntegerType(), True),
        StructField("victim_clan_name", StringType(), True),
        StructField("victim_pos", pos_schema, True),
        StructField("weapon_type", IntegerType(), True),
        StructField("weapon_class", IntegerType(), True),
        StructField("health_damage", IntegerType(), True),
        StructField("armor_damage", IntegerType(), True),
        StructField("health_remaining", IntegerType(), True),
        StructField("armor_remaining", IntegerType(), True),
        StructField("hit_group", IntegerType(), True),
        StructField("map_name", StringType(), True),
        StructField("map_partition", LongType(), True),
    ])


def test_transform_damage_events_silver_core_fields(spark):
    schema = _damage_input_schema()

    input_rows = [
        {
            "tick": 10,
            "match_id": 1,
            "round_num": 1,
            "game_time": 5.0,
            "round_start_tick": 0,
            "attacker_steam_id": 111,
            "attacker_name": "attacker",
            "attacker_team_id": 2,
            "attacker_clan_name": "ClanA",
            "attacker_pos": _position(1, 2, 3),
            "victim_steam_id": 222,
            "victim_name": "victim",
            "victim_team_id": 2,
            "victim_clan_name": "ClanB",
            "victim_pos": _position(4, 5, 6),
            "weapon_type": 303,
            "weapon_class": 4,
            "health_damage": 20,
            "armor_damage": 0,
            "health_remaining": 80,
            "armor_remaining": 50,
            "hit_group": 1,
            "map_name": "de_dust2",
            "map_partition": 1,
        },
        {
            "tick": 20,
            "match_id": 1,
            "round_num": 1,
            "game_time": 6.0,
            "round_start_tick": 0,
            "attacker_steam_id": None,
            "attacker_name": None,
            "attacker_team_id": None,
            "attacker_clan_name": None,
            "attacker_pos": _position(0, 0, 0),
            "victim_steam_id": 333,
            "victim_name": "victim2",
            "victim_team_id": 3,
            "victim_clan_name": "ClanC",
            "victim_pos": _position(7, 8, 9),
            "weapon_type": None,
            "weapon_class": None,
            "health_damage": 5,
            "armor_damage": 0,
            "health_remaining": 95,
            "armor_remaining": 100,
            "hit_group": 2,
            "map_name": "de_dust2",
            "map_partition": 1,
        },
    ]

    df = spark.createDataFrame(
        [Row(**row) for row in input_rows],
        schema=schema,
    )
    result = transform_damage_events_silver(df, enable_quality_checks=False)

    result_subset = result.select(
        "weapon_id",
        "weapon",
        "hit_group_name",
        "is_team_damage",
        "is_self_damage",
        "is_world_damage",
        "attacker_name",
        "damage_source",
    )

    expected_rows = [
        Row(
            weapon_id=303,
            weapon="AK-47",
            hit_group_name="Head",
            is_team_damage=True,
            is_self_damage=False,
            is_world_damage=False,
            attacker_name="attacker",
            damage_source="Player",
        ),
        Row(
            weapon_id=None,
            weapon="Unknown",
            hit_group_name="Chest",
            is_team_damage=False,
            is_self_damage=False,
            is_world_damage=True,
            attacker_name="World",
            damage_source="World",
        ),
    ]

    expected = [
        {
            "weapon_id": 303,
            "weapon": "AK-47",
            "hit_group_name": "Head",
            "is_team_damage": True,
            "is_self_damage": False,
            "is_world_damage": False,
            "attacker_name": "attacker",
            "damage_source": "Player",
        },
        {
            "weapon_id": None,
            "weapon": "Unknown",
            "hit_group_name": "Chest",
            "is_team_damage": False,
            "is_self_damage": None,
            "is_world_damage": True,
            "attacker_name": "World",
            "damage_source": "World",
        },
    ]

    actual = [
        {
            "weapon_id": row["weapon_id"],
            "weapon": row["weapon"],
            "hit_group_name": row["hit_group_name"],
            "is_team_damage": row["is_team_damage"],
            "is_self_damage": row["is_self_damage"],
            "is_world_damage": row["is_world_damage"],
            "attacker_name": row["attacker_name"],
            "damage_source": row["damage_source"],
        }
        for row in result_subset.collect()
    ]

    def _key(item):
        return (item["weapon_id"] is None, item["weapon_id"])

    assert sorted(actual, key=_key) == sorted(expected, key=_key)


def test_transform_damage_events_filters_zero_damage(spark):
    schema = _damage_input_schema()

    input_rows = [
        {
            "tick": 1,
            "match_id": 1,
            "round_num": 1,
            "game_time": 1.0,
            "round_start_tick": 0,
            "attacker_steam_id": 1,
            "attacker_name": "a",
            "attacker_team_id": 2,
            "attacker_clan_name": "ClanA",
            "attacker_pos": _position(0, 0, 0),
            "victim_steam_id": 2,
            "victim_name": "v",
            "victim_team_id": 3,
            "victim_clan_name": "ClanB",
            "victim_pos": _position(1, 1, 1),
            "weapon_type": 303,
            "weapon_class": 4,
            "health_damage": 0,
            "armor_damage": 0,
            "health_remaining": 100,
            "armor_remaining": 100,
            "hit_group": 1,
            "map_name": "de_dust2",
            "map_partition": 1,
        },
        {
            "tick": 2,
            "match_id": 1,
            "round_num": 1,
            "game_time": 2.0,
            "round_start_tick": 0,
            "attacker_steam_id": 1,
            "attacker_name": "a",
            "attacker_team_id": 2,
            "attacker_clan_name": "ClanA",
            "attacker_pos": _position(0, 0, 0),
            "victim_steam_id": 2,
            "victim_name": "v",
            "victim_team_id": 3,
            "victim_clan_name": "ClanB",
            "victim_pos": _position(1, 1, 1),
            "weapon_type": 303,
            "weapon_class": 4,
            "health_damage": 10,
            "armor_damage": 0,
            "health_remaining": 90,
            "armor_remaining": 100,
            "hit_group": 1,
            "map_name": "de_dust2",
            "map_partition": 1,
        },
    ]

    df = spark.createDataFrame(
        [Row(**row) for row in input_rows],
        schema=schema,
    )
    result = transform_damage_events_silver(df, enable_quality_checks=False)
    assert result.count() == 1


def test_validate_damage_events_flags(spark):
    schema = StructType([
        StructField("health_remaining", IntegerType(), True),
        StructField("armor_remaining", IntegerType(), True),
        StructField("health_damage", IntegerType(), True),
        StructField("armor_damage", IntegerType(), True),
    ])
    df = spark.createDataFrame(
        [Row(health_remaining=200, armor_remaining=-1, health_damage=0, armor_damage=0)],
        schema=schema,
    )
    checked = validate_damage_events(df)
    row = checked.select(
        "has_valid_health_range",
        "has_valid_armor_range",
        "has_positive_damage",
        "damage_exceeds_health",
    ).first()

    assert row["has_valid_health_range"] is False
    assert row["has_valid_armor_range"] is False
    assert row["has_positive_damage"] is False
    assert row["damage_exceeds_health"] is False


def test_damage_events_pipeline_adds_metadata(spark):
    config_path = Path(__file__).parents[1] / "pipeline" / "config.yaml"
    config = load_config(str(config_path))
    config.data_quality.logging["enabled"] = False
    config.data_quality.schema_validation["enabled"] = False
    pipeline = DamageEventsPipeline(spark, config)

    df = spark.createDataFrame(
        [
            {
                "tick": 1,
                "match_id": 1,
                "round_num": 1,
                "game_time": 1.0,
                "round_start_tick": 0,
                "is_bomb_planted": False,
                "bomb_plant_tick": None,
                "bomb_time_remaining": None,
                "bomb_time_since_plant": None,
                "attacker_steam_id": 1,
                "attacker_name": "a",
                "attacker_team_id": 2,
                "attacker_clan_name": "ClanA",
                "attacker_pos": _position(0, 0, 0),
                "victim_steam_id": 2,
                "victim_name": "v",
                "victim_team_id": 3,
                "victim_clan_name": "ClanB",
                "victim_pos": _position(1, 1, 1),
                "weapon_type": 303,
                "weapon_class": 4,
                "health_damage": 10,
                "armor_damage": 0,
                "health_remaining": 90,
                "armor_remaining": 100,
                "hit_group": 1,
                "map_name": "de_dust2",
                "map_partition": 1,
            }
        ],
        schema=StructType([
            StructField("tick", LongType(), True),
            StructField("match_id", LongType(), True),
            StructField("round_num", IntegerType(), True),
            StructField("game_time", DoubleType(), True),
            StructField("round_start_tick", LongType(), True),
            StructField("is_bomb_planted", StringType(), True),
            StructField("bomb_plant_tick", LongType(), True),
            StructField("bomb_time_remaining", DoubleType(), True),
            StructField("bomb_time_since_plant", DoubleType(), True),
            StructField("attacker_steam_id", LongType(), True),
            StructField("attacker_name", StringType(), True),
            StructField("attacker_team_id", IntegerType(), True),
            StructField("attacker_clan_name", StringType(), True),
            StructField("attacker_pos", StructType([
                StructField("x", DoubleType(), True),
                StructField("y", DoubleType(), True),
                StructField("z", DoubleType(), True),
            ]), True),
            StructField("victim_steam_id", LongType(), True),
            StructField("victim_name", StringType(), True),
            StructField("victim_team_id", IntegerType(), True),
            StructField("victim_clan_name", StringType(), True),
            StructField("victim_pos", StructType([
                StructField("x", DoubleType(), True),
                StructField("y", DoubleType(), True),
                StructField("z", DoubleType(), True),
            ]), True),
            StructField("weapon_type", IntegerType(), True),
            StructField("weapon_class", IntegerType(), True),
            StructField("health_damage", IntegerType(), True),
            StructField("armor_damage", IntegerType(), True),
            StructField("health_remaining", IntegerType(), True),
            StructField("armor_remaining", IntegerType(), True),
            StructField("hit_group", IntegerType(), True),
            StructField("map_name", StringType(), True),
            StructField("map_partition", LongType(), True),
        ]),
    )

    result = pipeline.transform(df)
    assert "transformation_timestamp" in result.columns
    assert "source_system" in result.columns
    assert "pipeline_version" in result.columns
    assert "pipeline_environment" in result.columns


def test_damage_events_pipeline_deduplicates_bronze_rows(spark):
    config_path = Path(__file__).parents[1] / "pipeline" / "config.yaml"
    config = load_config(str(config_path))
    config.data_quality.logging["enabled"] = False
    config.data_quality.schema_validation["enabled"] = False
    pipeline = DamageEventsPipeline(spark, config)

    row = {
        "tick": 1,
        "match_id": 1,
        "round_num": 1,
        "game_time": 1.0,
        "round_start_tick": 0,
        "is_bomb_planted": False,
        "bomb_plant_tick": None,
        "bomb_time_remaining": None,
        "bomb_time_since_plant": None,
        "attacker_steam_id": 1,
        "attacker_name": "a",
        "attacker_team_id": 2,
        "attacker_clan_name": "ClanA",
        "attacker_pos": _position(0, 0, 0),
        "victim_steam_id": 2,
        "victim_name": "v",
        "victim_team_id": 3,
        "victim_clan_name": "ClanB",
        "victim_pos": _position(1, 1, 1),
        "weapon_type": 303,
        "weapon_class": 4,
        "health_damage": 10,
        "armor_damage": 0,
        "health_remaining": 90,
        "armor_remaining": 100,
        "hit_group": 1,
        "map_name": "de_dust2",
        "map_partition": 1,
    }
    schema = StructType([
        StructField("tick", LongType(), True),
        StructField("match_id", LongType(), True),
        StructField("round_num", IntegerType(), True),
        StructField("game_time", DoubleType(), True),
        StructField("round_start_tick", LongType(), True),
        StructField("is_bomb_planted", StringType(), True),
        StructField("bomb_plant_tick", LongType(), True),
        StructField("bomb_time_remaining", DoubleType(), True),
        StructField("bomb_time_since_plant", DoubleType(), True),
        StructField("attacker_steam_id", LongType(), True),
        StructField("attacker_name", StringType(), True),
        StructField("attacker_team_id", IntegerType(), True),
        StructField("attacker_clan_name", StringType(), True),
        StructField("attacker_pos", StructType([
            StructField("x", DoubleType(), True),
            StructField("y", DoubleType(), True),
            StructField("z", DoubleType(), True),
        ]), True),
        StructField("victim_steam_id", LongType(), True),
        StructField("victim_name", StringType(), True),
        StructField("victim_team_id", IntegerType(), True),
        StructField("victim_clan_name", StringType(), True),
        StructField("victim_pos", StructType([
            StructField("x", DoubleType(), True),
            StructField("y", DoubleType(), True),
            StructField("z", DoubleType(), True),
        ]), True),
        StructField("weapon_type", IntegerType(), True),
        StructField("weapon_class", IntegerType(), True),
        StructField("health_damage", IntegerType(), True),
        StructField("armor_damage", IntegerType(), True),
        StructField("health_remaining", IntegerType(), True),
        StructField("armor_remaining", IntegerType(), True),
        StructField("hit_group", IntegerType(), True),
        StructField("map_name", StringType(), True),
        StructField("map_partition", IntegerType(), True),
    ])
    df = spark.createDataFrame([row, row], schema=schema)

    result = pipeline.transform(df)

    assert result.count() == 1
