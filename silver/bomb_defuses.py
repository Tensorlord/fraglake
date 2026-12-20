"""
Bomb defuse events transformation for silver layer - handles defuse/aborted/interrupted events.

This transformation creates a focused dataset for bomb defusing actions,
tracking defuse status, timing, and interruption events.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, broadcast, create_map, expr, lead, lag,
    round as _round, datediff, to_timestamp, row_number
)
from pyspark.sql.types import StringType, DoubleType
from pyspark.sql.window import Window

from .enum_mappings import TEAM_MAP, BOMB_SITE_MAP
from .common import add_round_time


def transform_bomb_defuses(df: DataFrame, tick_rate: float = 64.0) -> DataFrame:
    """
    Transform bomb defuse events into bomb_defuses.parquet.

    REFACTORED: Removed match_metadata_df parameter. In Databricks with partitioned tables,
    match_id and round_num are already present as partition columns in the DataFrame.

    Bronze layer provides player_clan_name directly from Team.ClanName(),
    so we just rename it to clan_name for consistency.

    Args:
        df: Raw bomb events DataFrame from bronze layer (includes match_id, round_num as partitions)
        tick_rate: Server tick rate for time conversion (default 64.0)

    Returns:
        DataFrame with bomb defuse events including status and timing information
    """

    # Filter for defuse-related events (include defuse_aborted from bronze)
    defuse_events = df.filter(
        col("event_type").isin(["defuse_start", "defuse", "defuse_aborted"])
    ).filter(
        col("round_num") > 0  # Exclude warmup rounds
    )
    

    # Transform bomb site code to string (KEEP bomb_site_code for ML!)
    site_mapping_expr = create_map([lit(x) for x in sum(BOMB_SITE_MAP.items(), ())])
    with_site_name = defuse_events.withColumn(
        "bomb_site",
        coalesce(site_mapping_expr[col("bomb_site_code")], lit("Unknown"))
    )
    # NOTE: Keep bomb_site_code for ML - don't drop it!

    # Remove unwanted fields (keep start_tick and end_tick - bronze now provides these correctly!)
    # NOTE: Keep is_bomb_planted for bomb context during defuse
    cleaned_df = with_site_name.drop(
        # "bomb_site_code",  # KEEP for ML (numeric ID)
        # "is_bomb_planted"  # KEEP for bomb context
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
    with_team_mapped = with_clan_name.withColumn(
        "player_team",
        when(
            team_col_str.isin(["T", "CT", "Spectator", "Unassigned", "Unknown"]),
            team_col_str
        ).otherwise(
            coalesce(team_mapping_expr[team_id], lit("Unknown"))
        )
    )

    # Join with plant events to get bomb_plant_tick using plant_attempt_id
    plant_events = df.filter(col("event_type") == "plant").select(
        col("plant_attempt_id").alias("plant_id"),
        col("tick").alias("plant_tick")
    )

    # Left join to get bomb_plant_tick (some defuses might not have matching plants)
    with_plant_tick = with_team_mapped.join(
        plant_events,
        with_team_mapped.plant_attempt_id == plant_events.plant_id,
        "left"
    ).drop("plant_id").withColumn(
        "bomb_plant_tick",
        coalesce(col("plant_tick"), col("bomb_plant_tick"))
    ).drop("plant_tick")

    # Determine defuse status and timing (simplified - bronze now provides start_tick/end_tick!)
    with_status = determine_defuse_status(with_plant_tick)
    if "event_id" not in with_status.columns:
        with_status = with_status.withColumn("event_id", lit(None).cast("string"))

    # Final column selection and reordering (include plant_attempt_id for linking to plants)
    final_columns = [
        "event_id",
        "tick", "round_num", "game_time", "round_start_tick",
        "event_type", "player_steam_id", "player_name", "player_team",
        "position", "bomb_site", "bomb_site_code", "is_bomb_planted", "clan_name", "round_time",
        "plant_attempt_id", "defuse_start_tick", "defuse_end_tick", "defuse_status",
        "bomb_plant_tick", "bomb_time_remaining", "bomb_time_since_plant", "match_id", "map_partition", "map_name"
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


def determine_defuse_status(df: DataFrame) -> DataFrame:
    """
    Determine defuse event status and calculate defuse timing.

    Simplified: Bronze layer now provides start_tick, end_tick, and explicit defuse_aborted events,
    so we don't need complex window logic anymore!

    Args:
        df: DataFrame with defuse events

    Returns:
        DataFrame with defuse status and timing information
    """
    # Determine defuse status based on event_type (bronze provides this explicitly now)
    result_df = df.withColumn(
        "defuse_status",
        when(col("event_type") == "defuse", lit("defused"))
        .when(col("event_type") == "defuse_aborted", lit("aborted"))
        .otherwise(lit("unknown"))
    ).withColumn(
        "defuse_start_tick",
        # Bronze provides start_tick directly - use it!
        coalesce(col("start_tick"), col("tick"))
    ).withColumn(
        "defuse_end_tick",
        # Bronze provides end_tick directly - use it!
        coalesce(col("end_tick"), col("tick"))
    )

    # Keep only defuse and defuse_aborted events (filter out defuse_start since we have the complete info in defuse/defuse_aborted)
    return result_df.filter(
        col("event_type").isin(["defuse", "defuse_aborted"])
    )


def create_defuse_interruption_analysis(df: DataFrame) -> DataFrame:
    """
    Analyze defuse interruptions to identify causes.

    Args:
        df: Bomb defuse events DataFrame

    Returns:
        DataFrame with interruption analysis
    """
    return df.withColumn(
        "interruption_reason",
        when(col("defuse_status") == "interrupted", lit("player_death_or_bomb_explode"))
        .when(col("defuse_status") == "aborted", lit("player_cancelled"))
        .otherwise(lit(None))
    ).withColumn(
        "defuse_duration_ticks",
        when(
            (col("defuse_start_tick").isNotNull()) &
            (col("defuse_end_tick").isNotNull()),
            col("defuse_end_tick") - col("defuse_start_tick")
        ).otherwise(lit(None))
    )


def validate_bomb_defuses_schema(df: DataFrame) -> bool:
    """
    Validate that the bomb_defuses DataFrame has the expected schema.

    Args:
        df: DataFrame to validate

    Returns:
        bool: True if schema contains all required columns
    """
    required_columns = {
        "event_id", "tick", "match_id", "round_num", "game_time", "round_start_tick",
        "event_type", "player_steam_id", "player_name", "player_team",
        "position", "bomb_site", "bomb_site_code", "is_bomb_planted", "clan_name", "round_time",
        "plant_attempt_id", "defuse_start_tick", "defuse_end_tick", "defuse_status",
        "bomb_plant_tick", "bomb_time_remaining", "bomb_time_since_plant"
    }

    actual_columns = set(df.columns)
    # Check that all required columns exist (allow extra metadata columns)
    return required_columns.issubset(actual_columns)


def create_bomb_defuses_quality_checks(df: DataFrame) -> DataFrame:
    """
    Create quality checks for bomb defuses data.

    Args:
        df: Bomb defuses DataFrame

    Returns:
        DataFrame with quality check flags
    """
    return df.withColumn(
        "has_valid_defuse_timing",
        when(
            col("defuse_status") == "defused",
            (col("defuse_start_tick").isNotNull()) &
            (col("defuse_end_tick").isNotNull()) &
            (col("defuse_start_tick") <= col("defuse_end_tick"))
        ).otherwise(lit(True))  # Interrupted/aborted may not have end tick
    ).withColumn(
        "has_valid_position",
        col("position").isNotNull() &
        col("position.x").isNotNull() &
        col("position.y").isNotNull() &
        col("position.z").isNotNull()
    ).withColumn(
        "status_consistent",
        (
            (col("defuse_status") == "defused") &
            (col("event_type") == "defuse")
        ) |
        (
            (col("defuse_status").isin(["interrupted", "aborted"]))
        )
    ).withColumn(
        "is_ct_defuse",
        col("player_team") == lit("CT")
    )
