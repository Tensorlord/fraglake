"""
Bomb pickup/drop transformation for silver layer.

This transformation creates a focused dataset for bomb carrier transitions,
removing bomb-specific timing fields and adding clan name and round time.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, broadcast, create_map, expr,
    round as _round, datediff, to_timestamp
)
from pyspark.sql.types import StringType, DoubleType

from .enum_mappings import TEAM_MAP
from .common import add_round_time


def transform_bomb_pickup_drop(df: DataFrame, tick_rate: float = 64.0) -> DataFrame:
    """
    Transform bomb pickup and drop events into bomb_pickup_drop_events.parquet.

    REFACTORED: Removed match_metadata_df parameter. In Databricks with partitioned tables,
    match_id and round_num are already present as partition columns in the DataFrame.

    Bronze layer provides player_clan_name directly from Team.ClanName(),
    so we just rename it to clan_name for consistency.

    Args:
        df: Raw bomb events DataFrame from bronze layer (includes match_id, round_num as partitions)
        tick_rate: Server tick rate for time conversion (default 64.0)

    Returns:
        DataFrame with bomb pickup/drop events, clan names, and round time
    """

    # Filter for pickup and drop events only
    pickup_drop_events = df.filter(
      col("event_type").isin(["pickup", "drop"])
    ).filter(
        col("round_num") > 0  # Exclude warmup rounds
    )

    # Remove bomb-specific timing fields as requested
    cleaned_df = pickup_drop_events.drop(
        "bomb_plant_tick", "bomb_site_code", "bomb_time_remaining",
        "bomb_time_since_plant", "end_tick", "is_bomb_planted",
        "start_tick"
    )

    # Add round time calculation using tick_rate
    with_round_time = add_round_time(cleaned_df, tick_rate=tick_rate)
    

    # Rename player_clan_name to clan_name (bronze provides this directly)
    with_clan_name = with_round_time.withColumnRenamed("player_clan_name", "clan_name")

    # Map player_team from int to string (T/CT/Spectator)
    # Handle both integer codes and already-mapped string values using safe approach
    team_mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])
    team_col_str = col("player_team").cast("string")
    team_id = expr("try_cast(player_team as int)")
    final_df = with_clan_name.withColumn(
        "player_team",
        when(
            team_col_str.isin(["T", "CT", "Spectator", "Unassigned", "Unknown"]),
            team_col_str
        ).otherwise(
            coalesce(team_mapping_expr[team_id], lit("Unknown"))
        )
    )
    if "event_id" not in final_df.columns:
        final_df = final_df.withColumn("event_id", lit(None).cast("string"))

    # Select and reorder columns for final output
    final_columns = [
        "event_id",
        "tick", "round_num", "game_time", "round_start_tick",
        "event_type", "player_steam_id", "player_name", "player_team",
        "position", "clan_name", "round_time", "match_id" ,"map_partition","map_name"
    ]

    enrichment_columns = [
        "match_key",
        "match_date_key",
        "match_datetime",
        "match_date",
        "event_key",
        "event_name",
        "team1_key",
        "team2_key",
        "team1_name",
        "team2_name",
        "team1_hltv_id",
        "team2_hltv_id",
        "player_hltv_id"
    ]
    extra_columns = [c for c in enrichment_columns if c in final_df.columns]

    return final_df.select(*final_columns, *extra_columns)


def validate_bomb_pickup_drop_events_schema(df: DataFrame) -> bool:
    """
    Validate that the bomb_pickup_drop_events DataFrame has the expected schema.

    Args:
        df: DataFrame to validate

    Returns:
        bool: True if schema contains all required columns
    """
    required_columns = {
        "event_id", "tick", "match_id", "round_num", "game_time", "round_start_tick",
        "event_type", "player_steam_id", "player_name", "player_team",
        "position", "clan_name", "round_time"
    }

    actual_columns = set(df.columns)
    # Check that all required columns exist (allow extra metadata columns)
    return required_columns.issubset(actual_columns)


def create_bomb_pickup_drop_events_quality_checks(df: DataFrame) -> DataFrame:
    """
    Create quality checks for bomb pickup/drop event data.

    Args:
        df: Bomb pickup/drop events DataFrame

    Returns:
        DataFrame with quality check flags
    """
    from pyspark.sql.functions import isnan, isnull

    return df.withColumn(
        "has_valid_position",
        ~(col("position").isNull()) &
        col("position.x").isNotNull() &
        col("position.y").isNotNull() &
        col("position.z").isNotNull()
    ).withColumn(
        "has_valid_player",
        ~(col("player_steam_id").isNull() | (col("player_steam_id") == 0))
    ).withColumn(
        "has_valid_clan_name",
        ~(col("clan_name").isNull() | (col("clan_name") == ""))
    ).withColumn(
        "event_sequence_valid",
        col("event_type").isin(["pickup", "drop"])
    )
