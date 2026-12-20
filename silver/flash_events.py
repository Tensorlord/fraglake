"""
Flash events transformation functions for silver layer.

These functions transform raw flash event data from the bronze layer,
including duration calculations and team flash detection.

Bronze layer fields automatically passed through to silver:
- flasher_clan_name: Clan name of the player who threw the flashbang from Team.ClanName()
- flashed_clan_name: Clan name of the flashed player from Team.ClanName()

These clan name fields provide reliable team identification beyond team codes.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, broadcast, create_map,
    sum as _sum, count as _count, avg as _avg, max as _max, min as _min,
    round as _round
)
from pyspark.sql.types import DoubleType, BooleanType, IntegerType
from pyspark.sql.functions import udf

from .enum_mappings import TEAM_MAP
from .common import create_team_lookup
from .data_quality_framework import (
    DataQualityChecker, QualityRule, QualityLevel, QualityDimension,
    MetricsCollector, QualityReporter
)


def calculate_flash_duration(df: DataFrame) -> DataFrame:
    """
    Preserve flash duration in seconds from raw duration values.

    Bronze layer only has flash_duration_raw (in seconds).
    This function keeps flash_duration_seconds as a compatibility alias.

    Args:
        df: DataFrame with flash_duration_raw column (bronze schema)

    Returns:
        DataFrame with flash_duration_seconds column added
    """
    # Bronze schema has flash_duration_raw (already in seconds)
    if "flash_duration_raw" in df.columns:
        return df.withColumn(
            "flash_duration_seconds",
            col("flash_duration_raw").cast(DoubleType())
        )
    else:
        raise ValueError(
            "Missing required column 'flash_duration_raw' in bronze flash_events table. "
            "Check that you're reading from the correct bronze table."
        )


def detect_team_flash(df: DataFrame) -> DataFrame:
    """
    Detect team flash events with explicit valid team checks.

    Team flash occurs when:
    1. Flasher and flashed player are on the same team
    2. Both are on valid competitive teams (T or CT, not Unassigned or Spectator)
    3. Flashed teammate was blinded for at least 2 seconds

    IMPORTANT: This function expects flasher_team_id and flashed_team_id columns (integers)
    and flash_duration_raw.
    Call transform_team_column() on both flasher_team and flashed_team BEFORE calling this function.

    Args:
        df: DataFrame with flasher_team_id, flashed_team_id, and flash_duration_raw columns

    Returns:
        DataFrame with is_team_flash column added
    """
    # Validate required columns exist
    required_cols = ["flasher_team_id", "flashed_team_id", "flash_duration_raw"]
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(
            f"Missing required columns: {missing}. "
            f"Call transform_team_column() on flasher_team and flashed_team before calling detect_team_flash()."
        )

    # Define valid competitive teams
    TEAM_T = 2
    TEAM_CT = 3

    return df.withColumn(
        "is_team_flash",
        (col("flasher_team_id") == col("flashed_team_id")) &
        col("flasher_team_id").isin([TEAM_T, TEAM_CT]) &
        col("flashed_team_id").isin([TEAM_T, TEAM_CT]) &
        (col("flash_duration_raw") >= 2.0)
    )


def classify_flash_severity(df: DataFrame) -> DataFrame:
    """
    Classify flash events by severity based on duration.

    Args:
        df: DataFrame with flash_duration_seconds column

    Returns:
        DataFrame with flash_severity column added
    """
    return df.withColumn(
        "flash_severity",
        when(col("flash_duration_seconds") >= 4.0, "Full Flash")
        .when(col("flash_duration_seconds") >= 2.5, "Heavy Flash")
        .when(col("flash_duration_seconds") >= 1.5, "Medium Flash")
        .when(col("flash_duration_seconds") >= 0.5, "Light Flash")
        .when(col("flash_duration_seconds") > 0.0, "Minimal Flash")
        .otherwise("No Flash")
    ).withColumn(
        "is_effective_flash",
        col("flash_duration_seconds") >= 1.5  # Consider 1.5s+ as effective
    )


def calculate_flash_impact_metrics(df: DataFrame) -> DataFrame:
    """
    Calculate flash impact metrics for players.

    Args:
        df: DataFrame with flash events

    Returns:
        DataFrame with flash impact metrics
    """
    return df.groupBy("match_id", "round_num", "flasher_steam_id", "flasher_team").agg(
        _count("*").alias("total_flashes_thrown"),
        _count(when(col("is_team_flash"), True)).alias("team_flashes"),
        _count(when(col("is_effective_flash"), True)).alias("effective_flashes"),
        _avg("flash_duration_seconds").alias("avg_flash_duration"),
        _max("flash_duration_seconds").alias("max_flash_duration"),
        _sum("flash_duration_seconds").alias("total_flash_time")
    ).withColumn(
        "flash_effectiveness_rate",
        when(col("total_flashes_thrown") > 0,
             col("effective_flashes") / col("total_flashes_thrown")
        ).otherwise(0.0)
    ).withColumn(
        "team_flash_rate",
        when(col("total_flashes_thrown") > 0,
             col("team_flashes") / col("total_flashes_thrown")
        ).otherwise(0.0)
    )


def calculate_flash_received_metrics(df: DataFrame) -> DataFrame:
    """
    Calculate flash received metrics for players.

    Args:
        df: DataFrame with flash events

    Returns:
        DataFrame with flash received metrics
    """
    return df.groupBy("match_id", "round_num", "flashed_steam_id", "flashed_team").agg(
        _count("*").alias("times_flashed"),
        _count(when(col("is_team_flash"), True)).alias("times_team_flashed"),
        _count(when(col("is_effective_flash"), True)).alias("times_effectively_flashed"),
        _avg("flash_duration_seconds").alias("avg_flash_received_duration"),
        _max("flash_duration_seconds").alias("max_flash_received_duration"),
        _sum("flash_duration_seconds").alias("total_time_flashed")
    ).withColumn(
        "flash_vulnerability_rate",
        when(col("times_flashed") > 0,
             col("times_effectively_flashed") / col("times_flashed")
        ).otherwise(0.0)
    ).withColumn(
        "team_flash_vulnerability_rate",
        when(col("times_flashed") > 0,
             col("times_team_flashed") / col("times_flashed")
        ).otherwise(0.0)
    )


def analyze_flash_timing_patterns(df: DataFrame) -> DataFrame:
    """
    Analyze flash timing patterns in relation to bomb and round timing.

    NOTE: Requires round_time_seconds column to be calculated before calling this function.

    Args:
        df: DataFrame with flash events, timing data, and round_time_seconds column

    Returns:
        DataFrame with flash timing analysis
    """
    # Validate required column exists
    if "round_time_seconds" not in df.columns:
        raise ValueError(
            "Missing required column 'round_time_seconds'. "
            "Calculate it from (tick - round_start_tick) / 64 before calling this function."
        )

    return df.withColumn(
        "flash_timing_category",
        when(col("is_bomb_planted") == False, "Pre-Plant")
        .when(
            (col("is_bomb_planted") == True) &
            (col("bomb_time_remaining") > 10),
            "Post-Plant (Setup)"
        )
        .when(
            (col("is_bomb_planted") == True) &
            (col("bomb_time_remaining") > 0),
            "Post-Plant (Execute)"
        )
        .otherwise("Post-Plant (Critical)")
    ).withColumn(
        "round_timing_category",
        when(col("round_time_seconds") <= 30, "Early Round")
        .when(col("round_time_seconds") <= 60, "Mid Round")
        .when(col("round_time_seconds") <= 90, "Late Round")
        .otherwise("Overtime")
    )


def calculate_flash_success_rate(df: DataFrame) -> DataFrame:
    """
    Calculate flash success rate based on subsequent actions.

    Args:
        df: DataFrame with flash events

    Returns:
        DataFrame with flash success metrics
    """
    # This is a simplified version - full implementation would need
    # to join with kill/damage events that occur shortly after flashes
    return df.withColumn(
        "flash_success_score",
        when(
            (col("flash_duration_seconds") >= 2.0) &
            (col("is_team_flash") == False),
            1.0
        ).when(
            (col("flash_duration_seconds") >= 1.0) &
            (col("is_team_flash") == False),
            0.7
        ).when(
            col("is_team_flash") == True,
            -0.5  # Penalty for team flashes
        ).otherwise(0.0)
    )


def identify_flash_combos(df: DataFrame, tick_rate: int = 64, combo_window_seconds: float = 1.0) -> DataFrame:
    """
    Identify coordinated flash combos from multiple players.

    Args:
        df: DataFrame with flash events
        tick_rate: Demo tick rate (default: 64, use 128 for high-tick demos)
        combo_window_seconds: Time window in seconds to consider flashes as combo (default: 1.0)

    Returns:
        DataFrame with flash combo analysis
    """
    from pyspark.sql.window import Window
    from pyspark.sql.functions import lag, lead

    # Window for ordering flashes by time within rounds
    window_spec = Window.partitionBy("match_id", "round_num").orderBy("tick")

    # Calculate tick threshold: combo_window_seconds * tick_rate
    # E.g., 1.0 second at 64 tick = 64 ticks, 1.0 second at 128 tick = 128 ticks
    tick_threshold = tick_rate * combo_window_seconds

    return df.withColumn(
        "previous_flash_time",
        lag("tick").over(window_spec)
    ).withColumn(
        "next_flash_time",
        lead("tick").over(window_spec)
    ).withColumn(
        "time_to_next_flash",
        col("next_flash_time") - col("tick")
    ).withColumn(
        "is_combo_flash",
        when(
            col("time_to_next_flash") <= tick_threshold,
            True
        ).otherwise(False)
    ).withColumn(
        "combo_size",
        when(col("is_combo_flash"), 2).otherwise(1)
    )


def analyze_team_flash_impact(df: DataFrame) -> DataFrame:
    """
    Analyze the impact of team flashes on round outcomes.

    Args:
        df: DataFrame with flash events and round outcomes

    Returns:
        DataFrame with team flash impact analysis
    """
    return df.groupBy("match_id", "round_num", "flasher_team").agg(
        _count("*").alias("total_team_flashes"),
        _count(when(col("is_team_flash"), True)).alias("friendly_flashes"),
        _count(when(col("is_team_flash") == False, True)).alias("enemy_flashes"),
        _avg(when(col("is_team_flash"), col("flash_duration_seconds"))).alias("avg_friendly_flash_duration"),
        _avg(when(col("is_team_flash") == False, col("flash_duration_seconds"))).alias("avg_enemy_flash_duration")
    ).withColumn(
        "team_flash_ratio",
        when(col("total_team_flashes") > 0,
             col("friendly_flashes") / col("total_team_flashes")
        ).otherwise(0.0)
    ).withColumn(
        "flash_discipline_score",
        1.0 - col("team_flash_ratio")  # Lower team flash ratio = higher discipline
    )


def validate_flash_events(df: DataFrame) -> DataFrame:
    """
    Validate flash events for logical consistency.

    Args:
        df: DataFrame with flash events

    Returns:
        DataFrame with validation flags
    """
    return df.withColumn(
        "has_valid_flash_duration",
        (col("flash_duration_seconds") >= 0.0) & (col("flash_duration_seconds") <= 5.5)
    ).withColumn(
        "has_valid_participants",
        (col("flasher_steam_id") != col("flashed_steam_id")) &
        (col("flasher_steam_id").isNotNull()) &
        (col("flashed_steam_id").isNotNull())
    ).withColumn(
        "has_valid_timing",
        col("tick") >= 0
    ).withColumn(
        "is_self_flash",
        col("flasher_steam_id") == col("flashed_steam_id")
    ).withColumn(
        "has_valid_teams",
        (col("flasher_team").isNotNull()) &
        (col("flashed_team").isNotNull())
    )


def calculate_flash_position_analysis(df: DataFrame) -> DataFrame:
    """
    Analyze flash positions and their effectiveness.

    Bronze schema has positions as STRUCT<x, y, z>, not flat columns.

    Args:
        df: DataFrame with flash events and position data (flasher_pos, flashed_pos as STRUCTs)

    Returns:
        DataFrame with position-based flash analysis
    """
    return df.withColumn(
        "flash_zone",
        when(
            (col("flasher_pos.x").between(-1000, 1000)) &
            (col("flasher_pos.y").between(-1000, 1000)),
            "Map Center"
        ).when(
            (col("flasher_pos.x").abs() > 2000) | (col("flasher_pos.y").abs() > 2000),
            "Map Edge"
        ).otherwise("Map Mid-Range")
    ).withColumn(
        "distance_to_victim",
        _round(
            ((col("flasher_pos.x") - col("flashed_pos.x")) ** 2 +
             (col("flasher_pos.y") - col("flashed_pos.y")) ** 2 +
             (col("flasher_pos.z") - col("flashed_pos.z")) ** 2) ** 0.5, 2
        )
    ).withColumn(
        "is_long_range_flash",
        col("distance_to_victim") > 1000
    ).withColumn(
        "is_close_range_flash",
        col("distance_to_victim") <= 500
    )


def transform_flash_events_silver(df: DataFrame, enable_quality_checks: bool = True, tick_rate: int = 64) -> DataFrame:
    """
    Complete transformation pipeline for flash events from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates flash event data with quality rules
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Bronze Schema Columns Used:
    - tick, round_start_tick (for round_time calculation)
    - flash_duration_raw (for flash_duration_seconds)
    - flasher_pos, flashed_pos (STRUCTs with x, y, z)
    - flasher_team, flashed_team, flasher_steam_id, flashed_steam_id

    Args:
        df: Bronze layer DataFrame with raw flash events
        enable_quality_checks: Enable data quality framework integration (default: True)
        tick_rate: Demo tick rate for time calculations (default: 64, use 128 for high-tick demos)

    Returns:
        Transformed silver layer DataFrame with flash event analytics
    """

    # ============================================================================
    # STEP 0: Calculate derived fields from bronze schema
    # ============================================================================
    # Calculate round_time_seconds (not in bronze schema)
    if "round_time_seconds" not in df.columns:
        df = df.withColumn(
            "round_time_seconds",
            (col("tick") - col("round_start_tick")) / lit(tick_rate)
        )

    # Apply transformations
    df = calculate_flash_duration(df)

    # Transform team columns: flasher_team and flashed_team (bronze integers -> silver strings)
    from .common import transform_team_column
    team_mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])

    if "flasher_team" in df.columns:
        df = transform_team_column(df, team_column="flasher_team")
    elif "flasher_team_id" in df.columns:
        df = df.withColumn(
            "flasher_team",
            coalesce(team_mapping_expr[col("flasher_team_id")], lit("Unknown"))
        )

    if "flashed_team" in df.columns:
        df = transform_team_column(df, team_column="flashed_team")
    elif "flashed_team_id" in df.columns:
        df = df.withColumn(
            "flashed_team",
            coalesce(team_mapping_expr[col("flashed_team_id")], lit("Unknown"))
        )

    # Detect team flashes (uses flasher_team_id and flashed_team_id integers)
    df = detect_team_flash(df)

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("FLASH EVENTS - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("flash_events")

        # Add custom validation rules
        checker.add_rule(QualityRule(
            "valid_duration",
            col("flash_duration_seconds").between(0.0, 5.5),
            QualityLevel.ERROR,
            dimension=QualityDimension.ACCURACY,
            description="Flash duration should be between 0-5.5 seconds"
        ))
        checker.add_rule(QualityRule(
            "valid_flasher",
            col("flasher_steam_id").isNotNull() & (col("flasher_steam_id") > 0),
            QualityLevel.CRITICAL,
            dimension=QualityDimension.COMPLETENESS,
            description="Flasher must be identified"
        ))
        checker.add_rule(QualityRule(
            "valid_victim",
            col("flashed_steam_id").isNotNull() & (col("flashed_steam_id") > 0),
            QualityLevel.CRITICAL,
            dimension=QualityDimension.COMPLETENESS,
            description="Flashed player must be identified"
        ))

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")

    # Add validation flags
    df = validate_flash_events(df)

    # ============================================================================
    # DATA QUALITY: Step 2 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("flash")
        metrics = metrics_collector.collect_metrics(df)

        print(f"\n✓ Quality Metrics Collected:")
        print(f"  - Total Rows: {metrics.total_records}")
        print(f"  - Columns: {metrics.total_columns}")
        print(f"  - Completeness: {metrics.overall_completeness:.2f}%")
        # Handle potential None values in null_count
        total_nulls = sum(m.null_count for m in metrics.column_metrics if m.null_count is not None)
        print(f"  - Null Values: {total_nulls}")

        # Report team flash statistics
        team_flash_count = df.filter(col("is_team_flash") == True).count()
        total_count = df.count()
        team_flash_pct = (team_flash_count / total_count * 100) if total_count > 0 else 0

        print(f"\n✓ Team Flashes: {team_flash_count}/{total_count} ({team_flash_pct:.2f}%)")

    # ============================================================================
    # DATA QUALITY: Step 3 - Quality Report Generation
    # ============================================================================
    if enable_quality_checks:
        # Generate quality report
        reporter = QualityReporter()
        reporter.add_validation_result(validation_result)
        reporter.add_metrics(metrics)
        report = reporter.generate_report()

        print(f"\n✓ Quality Report Generated:")
        print(f"  - Overall Score: {report.overall_quality_score:.2f}%")
        print(f"  - Status: {'''PASSED''' if report.validation_passed else '''FAILED'''}")

        print("=" * 80)

    return df
