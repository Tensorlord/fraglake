"""
Bomb plant events transformation for silver layer - handles plant/interrupted/aborted events.

This transformation creates a focused dataset for bomb planting actions,
tracking plant status, timing, and interruption events.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, broadcast, create_map, expr, lead, lag,
    round as _round, datediff, to_timestamp, row_number
)
from pyspark.sql.types import StringType, DoubleType
from pyspark.sql.window import Window

from .enum_mappings import BOMB_SITE_MAP, TEAM_MAP
from .common import add_round_time


def transform_bomb_plant_events(df: DataFrame, tick_rate: float = 64.0) -> DataFrame:
    """
    Transform bomb plant events into bomb_plant_events.parquet.

    REFACTORED: Removed match_metadata_df parameter. In Databricks with partitioned tables,
    match_id and round_num are already present as partition columns in the DataFrame.

    Bronze layer provides player_clan_name directly from Team.ClanName(),
    so we just rename it to clan_name for consistency.

    Args:
        df: Raw bomb events DataFrame from bronze layer (includes match_id, round_num as partitions)
        tick_rate: Server tick rate for time conversion (default 64.0)

    Returns:
        DataFrame with bomb plant events including status and timing information
    """

    # Filter for plant-related events (include plant_aborted from bronze)
    plant_events = df.filter(
        col("event_type").isin(["plant_start", "plant", "plant_aborted"])
    )

    # Remove unwanted fields (keep start_tick and end_tick - bronze now provides these correctly!)
    # NOTE: bomb_time_remaining and is_bomb_planted are correctly absent (user confirmed)
    cleaned_df = plant_events.drop(
        "bomb_time_remaining",  # Correctly absent (events can't happen when bomb is planted)
        "is_bomb_planted"       # Correctly absent (events can't happen when bomb is planted)
    )

    # Transform bomb site code to string (KEEP bomb_site_code for ML!)
    site_mapping_expr = create_map([lit(x) for x in sum(BOMB_SITE_MAP.items(), ())])
    with_site_name = cleaned_df.withColumn(
        "bomb_site",
        coalesce(site_mapping_expr[col("bomb_site_code")], lit("Unknown"))
    )
    # NOTE: Keep bomb_site_code for ML - don't drop it!

    # Add round time calculation using tick_rate
    with_round_time = add_round_time(with_site_name, tick_rate=tick_rate)

    # Rename player_clan_name to clan_name (bronze provides this directly)
    with_clan_name = with_round_time.withColumnRenamed("player_clan_name", "clan_name")

    # Map player_team from int to string (T/CT/Spectator)
    # Handle both integer codes and already-mapped string values using safe approach
    team_mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])
    team_col_str = col("player_team").cast("string")
    team_id = expr("try_cast(player_team as int)")
    with_team_mapped = with_clan_name.withColumn(
        "player_team",
        when(
            team_col_str.isin(["T", "CT", "Spectator", "Unassigned", "Unknown"]),
            team_col_str
        ).otherwise(
            coalesce(team_mapping_expr[team_id], lit("Unknown"))
        )
    )

    # Determine plant event status and timing (simplified - bronze now provides start_tick/end_tick!)
    with_status = determine_plant_status(with_team_mapped)
    if "event_id" not in with_status.columns:
        with_status = with_status.withColumn("event_id", lit(None).cast("string"))

    # Final column selection and reordering (include plant_attempt_id for linking to defuses)
    final_columns = [
        "event_id",
        "tick", "round_num", "game_time", "round_start_tick",
        "event_type", "player_steam_id", "player_name", "player_team",
        "position", "bomb_site", "bomb_site_code", "clan_name", "round_time",
        "plant_attempt_id", "plant_event_status",
        "bomb_plant_start_tick", "bomb_plant_end_tick", "match_id", "map_partition", "map_name"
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
    extra_columns = [c for c in enrichment_columns if c in with_status.columns]

    return with_status.select(*final_columns, *extra_columns)


def determine_plant_status(df: DataFrame) -> DataFrame:
    """
    Determine plant event status and calculate plant timing.

    Simplified: Bronze layer now provides start_tick, end_tick, and explicit plant_aborted events,
    so we don't need complex window logic anymore!

    Args:
        df: DataFrame with plant events

    Returns:
        DataFrame with plant status and timing information
    """
    # Determine plant status based on event_type (bronze provides this explicitly now)
    result_df = df.withColumn(
        "plant_event_status",
        when(col("event_type") == "plant", lit("planted"))
        .when(col("event_type") == "plant_aborted", lit("aborted"))
        .otherwise(lit("unknown"))
    ).withColumn(
        "bomb_plant_start_tick",
        # Bronze provides start_tick directly - use it!
        coalesce(col("start_tick"), col("tick"))
    ).withColumn(
        "bomb_plant_end_tick",
        # Bronze provides end_tick directly - use it!
        coalesce(col("end_tick"), col("tick"))
    )

    # Keep only plant and plant_aborted events (filter out plant_start since we have the complete info in plant/plant_aborted)
    return result_df.filter(
        col("event_type").isin(["plant", "plant_aborted"])
    )


def create_plant_interruption_analysis(df: DataFrame) -> DataFrame:
    """
    Analyze plant interruptions to identify causes.

    Args:
        df: Bomb plant events DataFrame

    Returns:
        DataFrame with interruption analysis
    """
    # Join with kill events to see if planter was killed
    # This would require access to kill events data
    # For now, mark as interrupted and assume further analysis later

    return df.withColumn(
        "interruption_reason",
        when(col("plant_event_status") == "interrupted", lit("player_death_or_cancel"))
        .otherwise(lit(None))
    )


def validate_bomb_plant_events_schema(df: DataFrame) -> bool:
    """
    Validate that the bomb_plant_events DataFrame has the expected schema.

    Args:
        df: DataFrame to validate

    Returns:
        bool: True if schema contains all required columns
    """
    required_columns = {
        "event_id", "tick", "match_id", "round_num", "game_time", "round_start_tick",
        "event_type", "player_steam_id", "player_name", "player_team",
        "position", "bomb_site", "bomb_site_code", "clan_name", "round_time",
        "plant_attempt_id", "plant_event_status",
        "bomb_plant_start_tick", "bomb_plant_end_tick"
    }

    actual_columns = set(df.columns)
    # Check that all required columns exist (allow extra metadata columns)
    return required_columns.issubset(actual_columns)


def create_bomb_plant_events_quality_checks(df: DataFrame) -> DataFrame:
    """
    Create quality checks for bomb plant events data.

    Args:
        df: Bomb plant events DataFrame

    Returns:
        DataFrame with quality check flags
    """
    return df.withColumn(
        "has_valid_plant_timing",
        (col("bomb_plant_start_tick").isNotNull()) &
        (col("bomb_plant_end_tick").isNotNull()) &
        (col("bomb_plant_start_tick") <= col("bomb_plant_end_tick"))
    ).withColumn(
        "has_valid_site",
        col("bomb_site").isNotNull() &
        (col("bomb_site") != "Unknown")
    ).withColumn(
        "has_valid_position",
        col("position").isNotNull() &
        col("position.x").isNotNull() &
        col("position.y").isNotNull() &
        col("position.z").isNotNull()
    ).withColumn(
        "status_consistent",
        (
            (col("plant_event_status") == "planted") &
            (col("event_type") == "plant")
        ) |
        (
            (col("plant_event_status") == "interrupted")
        )
    )
