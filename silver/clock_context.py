"""
Clock context transformation functions for silver layer.

These functions transform raw timing data from the bronze layer,
including round time calculations and bomb timing calculations.
"""

from pyspark.sql import DataFrame
import os
from pyspark.sql.functions import (
    col, when, lit, coalesce, round as _round, avg as _avg,
    max as _max, min as _min, count as _count
)
from pyspark.sql.types import DoubleType, IntegerType


def _use_bronze_round_time() -> bool:
    value = os.getenv("CS2_USE_BRONZE_ROUND_TIME")
    if value is None:
        return True
    return value.strip().lower() in {"1", "true", "yes", "y"}


def calculate_round_time(df: DataFrame, tick_rate: float = 64.0) -> DataFrame:
    """
    Calculate round elapsed time from ticks.

    Args:
        df: DataFrame with tick and round_start_tick columns
        tick_rate: Server tick rate (default 64.0 for CS2)

    Returns:
        DataFrame with round_time_seconds column added
    """
    if _use_bronze_round_time() and "round_time_from_freeze_end" in df.columns:
        return df.withColumn(
            "round_time_seconds",
            _round(col("round_time_from_freeze_end"), 3)
        )

    return df.withColumn(
        "round_time_seconds",
        _round((col("tick") - col("round_start_tick")) / lit(tick_rate), 3)
    )


def calculate_round_time_dynamic(df: DataFrame) -> DataFrame:
    """
    Calculate round time using per-match tick rate.

    Args:
        df: DataFrame with tick, round_start_tick, and tick_rate columns

    Returns:
        DataFrame with round_time_seconds column added
    """
    if _use_bronze_round_time() and "round_time_from_freeze_end" in df.columns:
        return df.withColumn(
            "round_time_seconds",
            _round(col("round_time_from_freeze_end"), 3)
        )

    return df.withColumn(
        "round_time_seconds",
        _round((col("tick") - col("round_start_tick")) / col("tick_rate"), 3)
    )


def calculate_bomb_times(df: DataFrame, bomb_timer_seconds: float = 40.0) -> DataFrame:
    """
    Calculate bomb timing information from raw data.

    Args:
        df: DataFrame with tick and bomb_plant_tick columns
        bomb_timer_seconds: Time until bomb explosion (default 40.0 for CS2)

    Returns:
        DataFrame with bomb timing columns added
    """
    # Calculate time since plant
    df_with_since = df.withColumn(
        "bomb_time_since_plant",
        when(
            col("bomb_plant_tick").isNotNull(),
            _round((col("tick") - col("bomb_plant_tick")) / col("tick_rate"), 3)
        ).otherwise(lit(None))
    )

    # Calculate time remaining until explosion
    return df_with_since.withColumn(
        "bomb_time_remaining",
        when(
            col("bomb_plant_tick").isNotNull(),
            _round(lit(bomb_timer_seconds) - col("bomb_time_since_plant"), 3)
        ).otherwise(lit(None))
    ).withColumn(
        "is_bomb_planted",
        col("bomb_plant_tick").isNotNull()
    ).withColumn(
        "bomb_exploded_imminent",
        when(
            col("bomb_time_remaining").isNotNull() &
            (col("bomb_time_remaining") <= 0),
            True
        ).otherwise(False)
    )


def calculate_bomb_defuse_windows(df: DataFrame, defuse_time_ct: float = 10.0,
                                defuse_time_t: float = 5.0) -> DataFrame:
    """
    Calculate bomb defuse windows and success probability.

    Args:
        df: DataFrame with bomb timing information
        defuse_time_ct: Defuse time for CT players (default 10.0 seconds)
        defuse_time_t: Defuse time for T players (default 5.0 seconds, for special cases)

    Returns:
        DataFrame with defuse window calculations
    """
    return df.withColumn(
        "defuse_time_needed",
        when(col("player_team") == "CT", lit(defuse_time_ct))
        .when(col("player_team") == "T", lit(defuse_time_t))
        .otherwise(lit(defuse_time_ct))  # Default to CT time
    ).withColumn(
        "can_defuse_in_time",
        when(
            col("bomb_time_remaining").isNotNull() &
            (col("bomb_time_remaining") >= col("defuse_time_needed")),
            True
        ).otherwise(False)
    ).withColumn(
        "defuse_success_probability",
        when(
            col("bomb_time_remaining").isNotNull() &
            (col("defuse_time_needed") > 0),
            _round(col("bomb_time_remaining") / col("defuse_time_needed"), 3)
        ).otherwise(lit(0.0))
    )


def calculate_freeze_time_durations(df: DataFrame) -> DataFrame:
    """
    Calculate freeze time durations from round start and freeze end events.

    Args:
        df: DataFrame with round start and freeze end events

    Returns:
        DataFrame with freeze time duration calculations
    """
    # This would typically join round start and freeze end events
    return df.withColumn(
        "freeze_time_duration_seconds",
        when(
            col("freeze_end_tick").isNotNull() & col("round_start_tick").isNotNull(),
            _round((col("freeze_end_tick") - col("round_start_tick")) / col("tick_rate"), 3)
        ).otherwise(lit(None))
    )


def calculate_time_pressure_metrics(df: DataFrame) -> DataFrame:
    """
    Calculate time pressure metrics for decision making analysis.

    Args:
        df: DataFrame with timing information

    Returns:
        DataFrame with time pressure analysis
    """
    return df.withColumn(
        "is_last_30_seconds",
        when(col("round_time_seconds") >= 105, True).otherwise(False)  # Assuming 135s round time
    ).withColumn(
        "is_last_10_seconds",
        when(col("round_time_seconds") >= 125, True).otherwise(False)
    ).withColumn(
        "is_overtime",
        when(col("round_time_seconds") > 135, True).otherwise(False)
    ).withColumn(
        "bomb_time_pressure_level",
        when(
            col("bomb_time_remaining").isNotNull(),
            when(col("bomb_time_remaining") <= 5, "Critical")
            .when(col("bomb_time_remaining") <= 10, "High")
            .when(col("bomb_time_remaining") <= 20, "Medium")
            .otherwise("Low")
        ).otherwise(lit("None"))
    )


def validate_timing_data(df: DataFrame) -> DataFrame:
    """
    Validate timing data for logical consistency.

    Args:
        df: DataFrame with timing information

    Returns:
        DataFrame with validation flags
    """
    return df.withColumn(
        "has_valid_tick_sequence",
        col("tick") >= col("round_start_tick")
    ).withColumn(
        "has_positive_round_time",
        coalesce(col("round_time_seconds"), lit(0)) >= 0
    ).withColumn(
        "has_valid_bomb_time",
        when(
            col("bomb_time_since_plant").isNotNull(),
            col("bomb_time_since_plant") >= 0
        ).otherwise(True)
    ).withColumn(
        "has_valid_time_remaining",
        when(
            col("bomb_time_remaining").isNotNull(),
            col("bomb_time_remaining") >= 0
        ).otherwise(True)
    )


def normalize_timestamps(df: DataFrame) -> DataFrame:
    """
    Normalize timestamps to standard units and handle edge cases.

    Args:
        df: DataFrame with raw timestamp data

    Returns:
        DataFrame with normalized timestamps
    """
    return df.withColumn(
        "tick_normalized",
        when(col("tick") < 0, 0).otherwise(col("tick"))
    ).withColumn(
        "game_time_normalized",
        when(col("game_time") < 0.0, 0.0).otherwise(col("game_time"))
    ).withColumn(
        "round_time_normalized",
        when(col("round_time") < 0.0, 0.0).otherwise(col("round_time"))
    )


def calculate_timing_efficiency(df: DataFrame) -> DataFrame:
    """
    Calculate timing efficiency metrics for player actions.

    Args:
        df: DataFrame with player actions and timing data

    Returns:
        DataFrame with timing efficiency metrics
    """
    return df.withColumn(
        "action_efficiency_score",
        when(
            col("round_time_seconds").isNotNull(),
            when(
                col("round_time_seconds") <= 30,  # Early round actions
                1.0
            ).when(
                col("round_time_seconds") <= 60,  # Mid round actions
                0.8
            ).when(
                col("round_time_seconds") <= 90,  # Late round actions
                0.6
            ).otherwise(0.4)  # Overtime actions
        ).otherwise(0.0)
    )


def analyze_timing_patterns(df: DataFrame) -> DataFrame:
    """
    Analyze timing patterns in the data.

    Args:
        df: DataFrame with timing information

    Returns:
        DataFrame with timing pattern analysis
    """
    # Group by time intervals to analyze action distribution
    return df.withColumn(
        "time_bucket",
        when(col("round_time_seconds") < 30, "0-30s")
        .when(col("round_time_seconds") < 60, "30-60s")
        .when(col("round_time_seconds") < 90, "60-90s")
        .when(col("round_time_seconds") < 120, "90-120s")
        .otherwise("120s+")
    ).withColumn(
        "bomb_phase",
        when(
            col("is_bomb_planted") == False,
            "Pre-Plant"
        ).when(
            col("bomb_time_remaining") > 10,
            "Post-Plant (Safe)"
        ).when(
            col("bomb_time_remaining") > 0,
            "Post-Plant (Critical)"
        ).otherwise("Post-Explode")
    )


def calculate_round_phase_metrics(df: DataFrame) -> DataFrame:
    """
    Calculate metrics for different phases of a round.

    Args:
        df: DataFrame with timing and event data

    Returns:
        DataFrame with round phase analysis
    """
    return df.groupBy("match_id", "round_num", "time_bucket", "bomb_phase").agg(
        _count("*").alias("events_in_phase"),
        _avg("round_time_seconds").alias("avg_phase_time"),
        _max("round_time_seconds").alias("max_phase_time"),
        _min("round_time_seconds").alias("min_phase_time")
    ).orderBy("match_id", "round_num", "avg_phase_time")
