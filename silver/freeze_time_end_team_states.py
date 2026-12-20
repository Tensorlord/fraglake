"""
Freeze time end team states transformation functions for silver layer.

Transforms team equipment state captured at freeze time end (after buy phase).
This provides accurate post-buy equipment values and remaining money.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, round as spark_round, create_map, coalesce
)

from .enum_mappings import TEAM_MAP
from .clock_context import calculate_round_time_dynamic


def transform_freeze_time_end_team_states(df: DataFrame) -> DataFrame:
    """
    Transform freeze time end team states from bronze to silver layer.

    Args:
        df: Bronze layer freeze time end team states DataFrame

    Returns:
        Transformed silver layer DataFrame with analytics
    """
    # Calculate round_time from ticks using dynamic tick rate
    df = calculate_round_time_dynamic(df)

    # Rename to round_time for consistency
    if "round_time_seconds" in df.columns:
        df = df.withColumnRenamed("round_time_seconds", "round_time")

    # Transform team integer code to team string
    team_mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])
    df = df.withColumn(
        "team",
        coalesce(
            team_mapping_expr[col("team")],
            lit("Unknown")
        )
    )

    # Calculate money per player (always 5 players at freeze end)
    df = df.withColumn(
        "money_per_player",
        spark_round(col("total_money") / lit(5), 2)
    )

    # Calculate equipment value per player
    df = df.withColumn(
        "equipment_value_per_player",
        spark_round(col("equipment_value_freeze_time_end") / lit(5), 2)
    )

    # Classify buy type based on equipment value per player
    df = df.withColumn(
        "buy_type",
        when(col("equipment_value_per_player") >= 4000, "Full Buy")
        .when(col("equipment_value_per_player") >= 2000, "Force Buy")
        .when(col("equipment_value_per_player") >= 1000, "Half Buy")
        .otherwise("Eco")
    )

    # Add validation flags
    df = df.withColumn(
        "has_valid_team_data",
        (col("team").isNotNull()) &
        (col("clan_name").isNotNull())
    )

    df = df.withColumn(
        "has_valid_economy",
        (col("total_money") >= 0) &
        (col("equipment_value_freeze_time_end") >= 0)
    )

    df = df.withColumn(
        "has_valid_round",
        (col("round_num") > 0)
    )

    # Remove alive_players field (always 5)
    if "alive_players" in df.columns:
        df = df.drop("alive_players")

    # Remove tick_rate field
    if "tick_rate" in df.columns:
        df = df.drop("tick_rate")

    return df
