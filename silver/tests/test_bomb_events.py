from pyspark.sql import Row
from pyspark.sql.functions import col
from chispa.dataframe_comparer import assert_df_equality

from silver.bomb_pickup_drop import transform_bomb_pickup_drop
from silver.bomb_plant_events import transform_bomb_plant_events
from silver.bomb_defuses import transform_bomb_defuses
from silver.bomb_pickup_drop import (
    validate_bomb_pickup_drop_events_schema,
    create_bomb_pickup_drop_events_quality_checks,
)
from silver.bomb_plant_events import (
    validate_bomb_plant_events_schema,
    create_bomb_plant_events_quality_checks,
)
from silver.bomb_defuses import (
    validate_bomb_defuses_schema,
    create_bomb_defuses_quality_checks,
)
from silver.bomb_events_orchestration import (
    transform_bomb_events_silver_layer,
)


def _position(x, y, z):
    return Row(x=float(x), y=float(y), z=float(z))


def _normalize_player_team(df):
    return df.withColumn("player_team", col("player_team").cast("string"))


def _base_bomb_event(
    event_type,
    match_id=1,
    map_partition=1,
    map_name="de_dust2",
    tick=100,
    round_start_tick=0,
    round_num=1,
    game_time=10.0,
    player_steam_id=111,
    player_name="player1",
    player_team=2,
    player_clan_name="ClanA",
    bomb_site_code=65,
    is_bomb_planted=False,
    bomb_plant_tick=50,
    bomb_time_remaining=30.0,
    bomb_time_since_plant=10.0,
    start_tick=90,
    end_tick=100,
    plant_attempt_id="plant_1",
    event_id=None,
):
    row_data = dict(
        tick=tick,
        match_id=match_id,
        round_num=round_num,
        game_time=game_time,
        round_start_tick=round_start_tick,
        is_bomb_planted=is_bomb_planted,
        bomb_plant_tick=bomb_plant_tick,
        bomb_time_remaining=bomb_time_remaining,
        bomb_time_since_plant=bomb_time_since_plant,
        event_type=event_type,
        plant_attempt_id=plant_attempt_id,
        player_steam_id=player_steam_id,
        player_name=player_name,
        player_team=player_team,
        player_clan_name=player_clan_name,
        position=_position(1, 2, 3),
        bomb_site_code=bomb_site_code,
        start_tick=start_tick,
        end_tick=end_tick,
        map_name=map_name,
        map_partition=map_partition,
    )
    if event_id is not None:
        row_data["event_id"] = event_id
    return Row(**row_data)


def test_transform_bomb_pickup_drop_filters_and_maps(spark):
    input_rows = [
        _base_bomb_event(event_type="pickup", tick=128, round_start_tick=64, player_team=2),
        _base_bomb_event(event_type="drop", tick=256, round_start_tick=64, player_team=3),
        _base_bomb_event(event_type="plant", tick=300, round_start_tick=64, player_team=2),
    ]

    df = spark.createDataFrame(input_rows)
    result = transform_bomb_pickup_drop(df, tick_rate=64.0)

    expected_rows = [
        Row(
            event_id=None,
            tick=128,
            round_num=1,
            game_time=10.0,
            round_start_tick=64,
            event_type="pickup",
            player_steam_id=111,
            player_name="player1",
            player_team="T",
            position=_position(1, 2, 3),
            clan_name="ClanA",
            round_time=1.0,
            match_id=1,
            map_partition=1,
            map_name="de_dust2",
        ),
        Row(
            event_id=None,
            tick=256,
            round_num=1,
            game_time=10.0,
            round_start_tick=64,
            event_type="drop",
            player_steam_id=111,
            player_name="player1",
            player_team="CT",
            position=_position(1, 2, 3),
            clan_name="ClanA",
            round_time=3.0,
            match_id=1,
            map_partition=1,
            map_name="de_dust2",
        ),
    ]

    normalized_result = _normalize_player_team(result)
    expected_df = spark.createDataFrame(expected_rows, schema=normalized_result.schema)
    assert_df_equality(
        normalized_result,
        expected_df,
        ignore_row_order=True,
        ignore_column_order=True,
        ignore_nullable=True,
    )


def test_transform_bomb_plant_events_status_and_site(spark):
    input_rows = [
        _base_bomb_event(event_type="plant_start", tick=90, start_tick=80, end_tick=95),
        _base_bomb_event(event_type="plant", tick=100, start_tick=90, end_tick=100),
        _base_bomb_event(event_type="plant_aborted", tick=110, start_tick=100, end_tick=110),
    ]

    df = spark.createDataFrame(input_rows)
    result = transform_bomb_plant_events(df, tick_rate=64.0)

    expected_rows = [
        Row(
            event_id=None,
            tick=100,
            round_num=1,
            game_time=10.0,
            round_start_tick=0,
            event_type="plant",
            player_steam_id=111,
            player_name="player1",
            player_team="T",
            position=_position(1, 2, 3),
            bomb_site="A",
            bomb_site_code=65,
            clan_name="ClanA",
            round_time=1.5625,
            plant_attempt_id="plant_1",
            plant_event_status="planted",
            bomb_plant_start_tick=90,
            bomb_plant_end_tick=100,
            match_id=1,
            map_partition=1,
            map_name="de_dust2",
        ),
        Row(
            event_id=None,
            tick=110,
            round_num=1,
            game_time=10.0,
            round_start_tick=0,
            event_type="plant_aborted",
            player_steam_id=111,
            player_name="player1",
            player_team="T",
            position=_position(1, 2, 3),
            bomb_site="A",
            bomb_site_code=65,
            clan_name="ClanA",
            round_time=1.71875,
            plant_attempt_id="plant_1",
            plant_event_status="aborted",
            bomb_plant_start_tick=100,
            bomb_plant_end_tick=110,
            match_id=1,
            map_partition=1,
            map_name="de_dust2",
        ),
    ]

    normalized_result = _normalize_player_team(result)
    expected_df = spark.createDataFrame(expected_rows, schema=normalized_result.schema)
    assert_df_equality(
        normalized_result,
        expected_df,
        ignore_row_order=True,
        ignore_column_order=True,
        ignore_nullable=True,
    )


def test_transform_bomb_defuses_joins_plant_tick(spark):
    input_rows = [
        _base_bomb_event(event_type="plant", tick=200, plant_attempt_id="plant_42"),
        _base_bomb_event(
            event_type="defuse",
            tick=260,
            start_tick=250,
            end_tick=260,
            player_team=3,
            plant_attempt_id="plant_42",
            is_bomb_planted=True,
        ),
        _base_bomb_event(
            event_type="defuse_aborted",
            tick=270,
            start_tick=265,
            end_tick=270,
            player_team=3,
            plant_attempt_id="plant_42",
            is_bomb_planted=True,
        ),
    ]

    df = spark.createDataFrame(input_rows)
    result = transform_bomb_defuses(df, tick_rate=64.0)

    expected_rows = [
        Row(
            event_id=None,
            tick=260,
            round_num=1,
            game_time=10.0,
            round_start_tick=0,
            event_type="defuse",
            player_steam_id=111,
            player_name="player1",
            player_team="CT",
            position=_position(1, 2, 3),
            bomb_site="A",
            bomb_site_code=65,
            is_bomb_planted=True,
            clan_name="ClanA",
            round_time=4.0625,
            plant_attempt_id="plant_42",
            defuse_start_tick=250,
            defuse_end_tick=260,
            defuse_status="defused",
            bomb_plant_tick=200,
            bomb_time_remaining=30.0,
            bomb_time_since_plant=10.0,
            match_id=1,
            map_partition=1,
            map_name="de_dust2",
        ),
        Row(
            event_id=None,
            tick=270,
            round_num=1,
            game_time=10.0,
            round_start_tick=0,
            event_type="defuse_aborted",
            player_steam_id=111,
            player_name="player1",
            player_team="CT",
            position=_position(1, 2, 3),
            bomb_site="A",
            bomb_site_code=65,
            is_bomb_planted=True,
            clan_name="ClanA",
            round_time=4.21875,
            plant_attempt_id="plant_42",
            defuse_start_tick=265,
            defuse_end_tick=270,
            defuse_status="aborted",
            bomb_plant_tick=200,
            bomb_time_remaining=30.0,
            bomb_time_since_plant=10.0,
            match_id=1,
            map_partition=1,
            map_name="de_dust2",
        ),
    ]

    normalized_result = _normalize_player_team(result)
    expected_df = spark.createDataFrame(expected_rows, schema=normalized_result.schema)
    assert_df_equality(
        normalized_result,
        expected_df,
        ignore_row_order=True,
        ignore_column_order=True,
        ignore_nullable=True,
    )


def test_transform_bomb_pickup_drop_schema_and_order(spark):
    df = spark.createDataFrame([_base_bomb_event(event_type="pickup")])
    result = transform_bomb_pickup_drop(df, tick_rate=64.0)

    assert validate_bomb_pickup_drop_events_schema(result) is True
    assert result.schema.fieldNames() == [
        "event_id",
        "tick",
        "round_num",
        "game_time",
        "round_start_tick",
        "event_type",
        "player_steam_id",
        "player_name",
        "player_team",
        "position",
        "clan_name",
        "round_time",
        "match_id",
        "map_partition",
        "map_name",
    ]


def test_transform_bomb_splits_preserve_event_id_when_present_and_null_when_absent(spark):
    df_with_event_id = spark.createDataFrame([
        _base_bomb_event(event_type="pickup", event_id="bomb-pickup-1"),
        _base_bomb_event(event_type="plant", tick=200, plant_attempt_id="plant_1", event_id="bomb-plant-1"),
        _base_bomb_event(
            event_type="defuse",
            tick=260,
            start_tick=250,
            end_tick=260,
            player_team=3,
            plant_attempt_id="plant_1",
            is_bomb_planted=True,
            event_id="bomb-defuse-1",
        ),
    ])

    assert transform_bomb_pickup_drop(df_with_event_id).select("event_id").first()["event_id"] == "bomb-pickup-1"
    assert transform_bomb_plant_events(df_with_event_id).select("event_id").first()["event_id"] == "bomb-plant-1"
    assert transform_bomb_defuses(df_with_event_id).select("event_id").first()["event_id"] == "bomb-defuse-1"

    df_without_event_id = spark.createDataFrame([_base_bomb_event(event_type="pickup")])
    no_event_row = transform_bomb_pickup_drop(df_without_event_id).select("event_id").first()
    assert no_event_row["event_id"] is None


def test_transform_bomb_pickup_drop_filters_round_zero(spark):
    input_rows = [
        _base_bomb_event(event_type="pickup", round_num=0),
        _base_bomb_event(event_type="pickup", round_num=1),
    ]
    df = spark.createDataFrame(input_rows)
    result = transform_bomb_pickup_drop(df, tick_rate=64.0)
    assert result.count() == 1
    assert result.select("round_num").first()["round_num"] == 1


def test_transform_bomb_defuses_filters_round_zero(spark):
    input_rows = [
        _base_bomb_event(event_type="defuse", round_num=0, player_team=3),
        _base_bomb_event(event_type="defuse", round_num=1, player_team=3),
    ]
    df = spark.createDataFrame(input_rows)
    result = transform_bomb_defuses(df, tick_rate=64.0)
    assert result.count() == 1
    assert result.select("round_num").first()["round_num"] == 1


def test_quality_checks_flags_bomb_pickup_drop_events(spark):
    df = spark.createDataFrame([_base_bomb_event(event_type="pickup")])
    plants = transform_bomb_pickup_drop(df, tick_rate=64.0)
    checked = create_bomb_pickup_drop_events_quality_checks(plants)

    flags = checked.select(
        "has_valid_position",
        "has_valid_player",
        "has_valid_clan_name",
        "event_sequence_valid",
    ).first()

    assert flags["has_valid_position"] is True
    assert flags["has_valid_player"] is True
    assert flags["has_valid_clan_name"] is True
    assert flags["event_sequence_valid"] is True


def test_quality_checks_flags_bomb_plant_events(spark):
    df = spark.createDataFrame([
        _base_bomb_event(event_type="plant", tick=100, start_tick=90, end_tick=100)
    ])
    plants = transform_bomb_plant_events(df, tick_rate=64.0)
    checked = create_bomb_plant_events_quality_checks(plants)

    flags = checked.select(
        "has_valid_plant_timing",
        "has_valid_site",
        "has_valid_position",
        "status_consistent",
    ).first()

    assert flags["has_valid_plant_timing"] is True
    assert flags["has_valid_site"] is True
    assert flags["has_valid_position"] is True
    assert flags["status_consistent"] is True


def test_quality_checks_flags_bomb_defuses(spark):
    input_rows = [
        _base_bomb_event(event_type="plant", tick=200, plant_attempt_id="plant_1"),
        _base_bomb_event(
            event_type="defuse",
            tick=260,
            start_tick=250,
            end_tick=260,
            player_team=3,
            plant_attempt_id="plant_1",
            is_bomb_planted=True,
        ),
    ]
    df = spark.createDataFrame(input_rows)
    defuses = transform_bomb_defuses(df, tick_rate=64.0)
    checked = create_bomb_defuses_quality_checks(defuses)

    flags = checked.select(
        "has_valid_defuse_timing",
        "has_valid_position",
        "status_consistent",
        "is_ct_defuse",
    ).first()

    assert flags["has_valid_defuse_timing"] is True
    assert flags["has_valid_position"] is True
    assert flags["status_consistent"] is True
    assert flags["is_ct_defuse"] is True


def test_bomb_events_orchestration_writes_outputs(tmp_path, spark):
    input_rows = [
        _base_bomb_event(event_type="pickup"),
        _base_bomb_event(event_type="plant", tick=200, plant_attempt_id="plant_1"),
        _base_bomb_event(
            event_type="defuse",
            tick=260,
            start_tick=250,
            end_tick=260,
            player_team=3,
            plant_attempt_id="plant_1",
            is_bomb_planted=True,
        ),
    ]
    df = spark.createDataFrame(input_rows)

    results = transform_bomb_events_silver_layer(
        spark=spark,
        bomb_events_df=df,
        output_path=str(tmp_path),
        tick_rate=64.0,
        file_format="delta",
    )

    assert set(results.keys()) == {"bomb_pickup_drop_events", "bomb_plant_events", "bomb_defuses"}
    assert results["bomb_pickup_drop_events"]["output_rows"] >= 1
    assert results["bomb_plant_events"]["output_rows"] >= 1
    assert results["bomb_defuses"]["output_rows"] >= 1

    for name in ["bomb_pickup_drop_events", "bomb_plant_events", "bomb_defuses"]:
        path = tmp_path / name
        assert path.exists() is True
