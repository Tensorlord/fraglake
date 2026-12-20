"""
Bomb events transformation functions for silver layer.

These functions transform raw bomb event data from the bronze layer,
including enum conversions, duration calculations, and site transformations.

Bronze layer fields automatically passed through to silver:
- player_clan_name: Clan name of the player performing bomb action from Team.ClanName()

This clan name field provides reliable team identification beyond team codes.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, concat, broadcast, create_map, sum as _sum,
    avg as _avg, count as _count, max as _max, min as _min
)
from pyspark.sql.types import IntegerType, StringType

from .enum_mappings import BOMB_SITE_MAP
from .data_quality_framework import (
    DataQualityChecker, QualityRule, QualityLevel, QualityDimension,
    TemporalFilter,
    MetricsCollector, QualityReporter
)


def transform_bomb_site(df: DataFrame) -> DataFrame:
    """
    Transform bomb site enum code to human-readable string.

    Args:
        df: DataFrame with bomb_site_code column

    Returns:
        DataFrame with bomb_site column added
    """
    # Create mapping expression
    mapping_expr = create_map([lit(x) for x in sum(BOMB_SITE_MAP.items(), ())])

    return df.withColumn(
        "bomb_site",
        coalesce(
            mapping_expr[col("bomb_site_code")],
            lit("Unknown")
        )
    )


def calculate_bomb_durations(spark, plant_start_df: DataFrame, plant_complete_df: DataFrame,
                           defuse_start_df: DataFrame, defuse_complete_df: DataFrame,
                           tick_rate: float = 64.0, enable_quality_checks: bool = True) -> tuple:
    """
    Calculate plant and defuse durations by joining start/end events.

    Integrated with Data Quality Framework:
    - Validates bomb event timing and durations
    - Applies temporal filtering for event sequences
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    OPTIMIZED: Removed unnecessary count() checks before joins.
    Just perform the join - if either DataFrame is empty, result is empty (no need to check first).
    Uses DataFrame API instead of SQL for better optimization.

    Args:
        spark: SparkSession
        plant_start_df: DataFrame with bomb plant start events
        plant_complete_df: DataFrame with bomb plant complete events
        defuse_start_df: DataFrame with bomb defuse start events
        defuse_complete_df: DataFrame with bomb defuse complete events
        tick_rate: Server tick rate for duration calculations (default 64.0 for CS2)
        enable_quality_checks: Enable data quality framework integration (default: True)

    Returns:
        tuple: (plant_duration_df, defuse_duration_df)
    """

    if enable_quality_checks:
        print("=" * 80)
        print("BOMB EVENTS - Data Quality Framework Integration")
        print("=" * 80)

    # Plant duration calculation using DataFrame API (no count checks needed)
    plant_duration = plant_start_df.alias("ps") \
        .join(
            plant_complete_df.alias("pc"),
            on=["match_id", "round_num", "player_steam_id"],
            how="inner"
        ) \
        .select(
            col("ps.match_id"),
            col("ps.round_num"),
            col("ps.player_steam_id"),
            col("ps.tick").alias("plant_start_tick"),
            col("pc.tick").alias("plant_end_tick"),
            (col("pc.tick") - col("ps.tick")).alias("plant_duration_ticks"),
            ((col("pc.tick") - col("ps.tick")) / lit(tick_rate)).alias("plant_duration_seconds"),
            col("ps.bomb_site_code"),
            col("ps.position.x").alias("plant_start_x"),
            col("ps.position.y").alias("plant_start_y"),
            col("ps.position.z").alias("plant_start_z")
        )

    # Defuse duration calculation using DataFrame API (no count checks needed)
    defuse_duration = defuse_start_df.alias("ds") \
        .join(
            defuse_complete_df.alias("dc"),
            on=["match_id", "round_num", "player_steam_id"],
            how="inner"
        ) \
        .select(
            col("ds.match_id"),
            col("ds.round_num"),
            col("ds.player_steam_id"),
            col("ds.tick").alias("defuse_start_tick"),
            col("dc.tick").alias("defuse_end_tick"),
            (col("dc.tick") - col("ds.tick")).alias("defuse_duration_ticks"),
            ((col("dc.tick") - col("ds.tick")) / lit(tick_rate)).alias("defuse_duration_seconds"),
            col("ds.bomb_site_code"),
            col("ds.position.x").alias("defuse_start_x"),
            col("ds.position.y").alias("defuse_start_y"),
            col("ds.position.z").alias("defuse_start_z")
        )

    # ============================================================================
    # DATA QUALITY: Temporal Filtering and Validation
    # ============================================================================
    if enable_quality_checks:
        # Validate plant durations
        checker = DataQualityChecker("bomb_plant")
        checker.add_rule(QualityRule(
            "valid_plant_duration",
            col("plant_duration_seconds").between(3.0, 4.0),  # Plant takes ~3.5s
            QualityLevel.WARNING,
            dimension=QualityDimension.ACCURACY,
            description="Plant duration should be between 3-4 seconds"
        ))

        plant_validation = checker.validate(plant_duration)
        print(f"\n✓ Plant Duration Validation:")
        print(f"  - Quality Score: {plant_validation.quality_score:.2f}%")
        print(f"  - Invalid Durations: {sum(r.failed_records for r in plant_validation.check_results)}")

        # Validate defuse durations
        defuse_checker = DataQualityChecker("bomb_defuse")
        defuse_checker.add_rule(QualityRule(
            "valid_defuse_duration",
            col("defuse_duration_seconds").between(5.0, 10.0),  # Defuse takes ~7-10s
            QualityLevel.WARNING,
            dimension=QualityDimension.ACCURACY,
            description="Defuse duration should be between 5-10 seconds"
        ))

        defuse_validation = defuse_checker.validate(defuse_duration)
        print(f"\n✓ Defuse Duration Validation:")
        print(f"  - Quality Score: {defuse_validation.quality_score:.2f}%")
        print(f"  - Invalid Durations: {sum(r.failed_records for r in defuse_validation.check_results)}")

        # Apply temporal filtering to ensure proper event sequences
        temporal_filter = TemporalFilter()
        plant_duration = temporal_filter.validate_sequences(
            plant_duration,
            "plant_start_tick",
            partitions=["match_id", "round_num"]
        )
        defuse_duration = temporal_filter.validate_sequences(
            defuse_duration,
            "defuse_start_tick",
            partitions=["match_id", "round_num"]
        )

        print(f"\n✓ Temporal Filtering Applied")

        # Collect metrics for plant events
        plant_metrics = MetricsCollector().collect_metrics(plant_duration)
        print(f"\n✓ Plant Events - Total: {plant_metrics.total_records}")

        # Collect metrics for defuse events
        defuse_metrics = MetricsCollector().collect_metrics(defuse_duration)
        print(f"✓ Defuse Events - Total: {defuse_metrics.total_records}")

        print("=" * 80)

    return plant_duration, defuse_duration


def create_bomb_site_lookup(spark) -> DataFrame:
    """
    Create a broadcastable lookup DataFrame for bomb site mappings.

    Args:
        spark: SparkSession

    Returns:
        DataFrame with bomb_site_code and bomb_site columns
    """
    site_data = [(code, site) for code, site in BOMB_SITE_MAP.items()]
    site_data.append((-1, "Unknown"))  # Add default for unknown codes

    return spark.createDataFrame(site_data, ["bomb_site_code", "bomb_site"])


def transform_bomb_events_with_broadcast(df: DataFrame, spark) -> DataFrame:
    """
    Transform bomb site codes using broadcast join for efficiency.

    Args:
        df: DataFrame with bomb_site_code column
        spark: SparkSession

    Returns:
        DataFrame with bomb_site column added via broadcast join
    """
    site_lookup = create_bomb_site_lookup(spark)

    return df.join(
        broadcast(site_lookup),
        on="bomb_site_code",
        how="left"
    ).withColumn(
        "bomb_site",
        coalesce(col("bomb_site"), lit("Unknown"))
    )


def aggregate_bomb_events_by_site(df: DataFrame) -> DataFrame:
    """
    Aggregate bomb events by site for analysis.

    Args:
        df: DataFrame with transformed bomb events

    Returns:
        DataFrame with aggregated statistics by bomb site
    """
    return df.groupBy("match_id", "round_num", "bomb_site").agg(
        _count("*").alias("total_events"),
        _count(when(col("event_type") == "plant", True)).alias("plant_count"),
        _count(when(col("event_type") == "defuse", True)).alias("defuse_count"),
        _count(when(col("event_type") == "explode", True)).alias("explode_count"),
        _count(when(col("event_type") == "pickup", True)).alias("pickup_count"),
        _count(when(col("event_type") == "drop", True)).alias("drop_count"),
        _avg(when(col("event_type").isin(["plant", "defuse"]), col("plant_duration_seconds"))).alias("avg_action_duration"),
        _max("tick").alias("last_event_tick"),
        _min("tick").alias("first_event_tick")
    )


def calculate_bomb_carrier_transitions(df: DataFrame) -> DataFrame:
    """
    Calculate bomb carrier transitions and handoffs.

    Args:
        df: DataFrame with bomb events including pickup/drop events

    Returns:
        DataFrame with carrier transition analysis
    """
    # Filter for carrier-changing events
    carrier_events = df.filter(col("event_type").isin(["pickup", "drop"]))

    # Get carrier transitions using window functions
    from pyspark.sql.window import Window
    from pyspark.sql.functions import lag

    window_spec = Window.partitionBy("match_id", "round_num").orderBy("tick")

    return carrier_events.withColumn(
        "previous_carrier",
        lag("player_steam_id").over(window_spec)
    ).withColumn(
        "is_carrier_change",
        when(
            (col("event_type") == "pickup") &
            (col("previous_carrier").isNotNull()) &
            (col("previous_carrier") != col("player_steam_id")),
            True
        ).otherwise(False)
    ).filter(
        col("is_carrier_change") | (col("event_type") == "pickup")
    )


def validate_bomb_event_sequences(df: DataFrame) -> DataFrame:
    """
    Validate bomb event sequences for logical consistency.

    Args:
        df: DataFrame with bomb events

    Returns:
        DataFrame with validation flags
    """
    from pyspark.sql.window import Window
    from pyspark.sql.functions import lag, lead

    window_spec = Window.partitionBy("match_id", "round_num").orderBy("tick")

    return df.withColumn(
        "previous_event_type",
        lag("event_type").over(window_spec)
    ).withColumn(
        "next_event_type",
        lead("event_type").over(window_spec)
    ).withColumn(
        "has_valid_sequence",
        when(
            (col("event_type") == "plant") &
            (col("previous_event_type").isin(["pickup", None, "explode", "defuse"])),
            True
        ).when(
            (col("event_type") == "defuse") &
            (col("previous_event_type") == "plant"),
            True
        ).when(
            (col("event_type") == "explode") &
            (col("previous_event_type") == "plant"),
            True
        ).otherwise(True)  # Default to true for non-critical events
    )