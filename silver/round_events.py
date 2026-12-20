"""
Round events transformation functions for silver layer.

These functions transform raw round event data from the bronze layer,
including duration calculations and winner/round end reason transformations.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, broadcast, create_map,
    sum as _sum, count as _count, avg as _avg, max as _max, min as _min,
    round as _round, concat as _concat, row_number
)
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, StringType, DoubleType

from .enum_mappings import TEAM_MAP, ROUND_END_REASON_MAP
from .common import create_team_lookup
from .data_quality_framework import (
    DataQualityChecker, QualityRule, QualityLevel, QualityDimension,
    MetricsCollector, QualityReporter
)


def calculate_round_duration(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Calculate round duration from start/end ticks with validation.

    Validates that end_tick >= start_tick before calculating duration.
    Returns 0 for invalid durations (prevents negative durations).

    Args:
        df: DataFrame with start_tick and end_tick columns
        tick_rate: Server tick rate for time conversion (default: 64)

    Returns:
        DataFrame with round_duration_ticks and round_duration_seconds columns added
    """
    return df.withColumn(
        "round_duration_ticks",
        when(
            col("end_tick") >= col("start_tick"),
            col("end_tick") - col("start_tick")
        ).otherwise(0)
    ).withColumn(
        "round_duration_seconds",
        when(
            col("round_duration_ticks") > 0,
            _round(col("round_duration_ticks") / lit(tick_rate), 3)
        ).otherwise(0.0)
    )





def transform_round_winner(df: DataFrame, spark) -> DataFrame:
    """
    Transform round winner team code to name.

    Args:
        df: DataFrame with winner_team_code and round_end_reason_code columns
        spark: SparkSession

    Returns:
        DataFrame with round_winner column added
    """
    team_lookup = create_team_lookup(spark)

    # Round end reason codes
    ROUND_END_DRAW = 5

    return df.withColumn(
        "round_winner",
        when(col("round_end_reason") == ROUND_END_DRAW, "Draw")
        .when(col("winner_team") == 3, "CT")      # TeamCounterTerrorists
        .when(col("winner_team") == 2, "T")       # TeamTerrorists
        .when(col("winner_team") == 1, "Spectator")
        .when(col("winner_team") == 0, "Unassigned")
        .otherwise("Unknown")
    )


def transform_round_winner_explicit(df: DataFrame) -> DataFrame:
    """
    Transform winner with explicit draw checking.
    Preserves original winner_team as winner_team_id.

    Args:
        df: DataFrame with winner_team and round_end_reason columns (bronze BIGINT codes)

    Returns:
        DataFrame with winner_team_id (BIGINT), round_winner (STRING) columns added
    """
    return df.withColumnRenamed("winner_team", "winner_team_id") \
             .withColumn(
        "round_winner",
        when(
            (col("winner_team_id") == 1) &
            (col("round_end_reason") == 5),
            "Draw"
        )
        .when(col("winner_team_id") == 3, "CT")
        .when(col("winner_team_id") == 2, "T")
        .otherwise("Unknown")
    )


def create_round_end_reason_lookup(spark) -> DataFrame:
    """
    Create a broadcastable lookup DataFrame for round end reason mappings.

    Args:
        spark: SparkSession

    Returns:
        DataFrame with round_end_reason_code and round_end_reason columns
    """
    reason_data = [(code, reason) for code, reason in ROUND_END_REASON_MAP.items()]
    reason_data.append((-1, "Unknown"))  # Add default for unknown codes

    return spark.createDataFrame(reason_data, ["round_end_reason_code", "round_end_reason"])


def transform_round_end_reason(df: DataFrame, spark) -> DataFrame:
    """
    Transform round end reason enum to name.

    Args:
        df: DataFrame with round_end_reason column (numeric codes)
        spark: SparkSession

    Returns:
        DataFrame with round_end_reason column replaced with string names
    """
    reason_lookup = create_round_end_reason_lookup(spark)

    # Rename original column to preserve numeric codes, then join
    # Finally drop the code and keep only the string name as "round_end_reason"
    return df.withColumnRenamed("round_end_reason", "round_end_reason_code") \
        .join(
            broadcast(reason_lookup),
            on="round_end_reason_code",
            how="left"
        ).withColumn(
            "round_end_reason",
            coalesce(col("round_end_reason"), lit("Unknown"))
        ).drop("round_end_reason_code")


def transform_round_end_reason_simple(df: DataFrame) -> DataFrame:
    """
    Transform round end reason using when/when expressions.
    Maps numeric codes to human-readable strings based on demoinfocs-golang v5.0.4 enum values.
    Preserves original numeric code as round_end_reason_code.

    Args:
        df: DataFrame with round_end_reason column (numeric codes)

    Returns:
        DataFrame with round_end_reason_code (numeric) and round_end_reason (string) columns
    """
    return df.withColumnRenamed("round_end_reason", "round_end_reason_code") \
             .withColumn(
        "round_end_reason",
        when(col("round_end_reason_code") == 0, "StillInProgress")
        .when(col("round_end_reason_code") == 1, "TargetBombed")            # Bomb exploded
        .when(col("round_end_reason_code") == 2, "VIPEscaped")
        .when(col("round_end_reason_code") == 3, "VIPKilled")
        .when(col("round_end_reason_code") == 4, "TerroristsEscaped")
        .when(col("round_end_reason_code") == 5, "CTStoppedEscape")
        .when(col("round_end_reason_code") == 6, "TerroristsStopped")
        .when(col("round_end_reason_code") == 7, "BombDefused")
        .when(col("round_end_reason_code") == 8, "CTWin")
        .when(col("round_end_reason_code") == 9, "TerroristsWin")
        .when(col("round_end_reason_code") == 10, "Draw")
        .when(col("round_end_reason_code") == 11, "HostagesRescued")
        .when(col("round_end_reason_code") == 12, "TargetSaved")           # Time expired, CT defended
        .when(col("round_end_reason_code") == 13, "HostagesNotRescued")
        .when(col("round_end_reason_code") == 14, "TerroristsNotEscaped")
        .when(col("round_end_reason_code") == 15, "VIPNotEscaped")
        .when(col("round_end_reason_code") == 16, "GameStart")
        .when(col("round_end_reason_code") == 17, "TerroristsSurrender")
        .when(col("round_end_reason_code") == 18, "CTSurrender")
        .when(col("round_end_reason_code") == 19, "TerroristsPlanted")
        .when(col("round_end_reason_code") == 20, "CTsReachedHostage")
        .otherwise("Unknown")
    )


def calculate_round_statistics(df: DataFrame) -> DataFrame:
    """
    Calculate comprehensive round statistics.

    Args:
        df: DataFrame with round events

    Returns:
        DataFrame with round statistics
    """
    return df.groupBy("match_id", "round_winner", "round_end_reason").agg(
        _count("*").alias("round_count"),
        _avg("round_duration_seconds").alias("avg_duration"),
        _min("round_duration_seconds").alias("min_duration"),
        _max("round_duration_seconds").alias("max_duration"),
        _sum("ct_score").alias("total_ct_wins"),
        _sum("t_score").alias("total_t_wins")
    ).withColumn(
        "win_rate_percentage",
        when(col("round_count") > 0,
             (col("round_count") / 100.0) * 100  # Convert to percentage
        ).otherwise(0.0)
    )


def analyze_round_outcomes_by_team(df: DataFrame) -> DataFrame:
    """
    Analyze round outcomes by team.

    Args:
        df: DataFrame with round events

    Returns:
        DataFrame with team-specific round analysis
    """
    return df.groupBy("match_id", "round_winner").agg(
        _count("*").alias("rounds_won"),
        _avg("round_duration_seconds").alias("avg_win_duration"),
        _count(when(col("round_end_reason") == "BombExploded", True)).alias("bomb_explosion_wins"),
        _count(when(col("round_end_reason") == "BombDefused", True)).alias("bomb_defuse_wins"),
        _count(when(col("round_end_reason") == "TimeExpired", True)).alias("time_expiration_wins"),
        _count(when(col("round_end_reason") == "Draw", True)).alias("draws")
    )


def calculate_economic_round_classification(df: DataFrame) -> DataFrame:
    """
    Classify rounds based on economic patterns (requires economy data).

    Args:
        df: DataFrame with round events

    Returns:
        DataFrame with economic round classification
    """
    return df.withColumn(
        "round_economic_type",
        when(
            (col("round_num") == 1) |
            (col("round_num") == 13) |
            (col("round_num") == 16) |
            (col("round_num") == 25),
            "Buy Round"  # Typical buy rounds
        ).when(
            col("round_num") % 2 == 0,
            "Eco Round"  # Simplified eco pattern
        ).otherwise("Force Buy")
    )


def detect_round_streaks(df: DataFrame) -> DataFrame:
    """
    Detect winning streaks for teams.

    Args:
        df: DataFrame with round events

    Returns:
        DataFrame with streak analysis
    """
    from pyspark.sql.window import Window
    from pyspark.sql.functions import lag, lead, sum as _sum

    window_spec = Window.partitionBy("match_id").orderBy("round_num")

    return df.withColumn(
        "previous_winner",
        lag("round_winner").over(window_spec)
    ).withColumn(
        "is_streak_continuation",
        col("round_winner") == col("previous_winner")
    ).withColumn(
        "streak_indicator",
        when(col("is_streak_continuation"), 1).otherwise(0)
    ).withColumn(
        "streak_number",
        _sum("streak_indicator").over(
            Window.partitionBy("match_id", "round_winner").orderBy("round_num")
        ) + 1
    )


def validate_round_events(df: DataFrame) -> DataFrame:
    """
    Validate round events for logical consistency.

    Args:
        df: DataFrame with round events

    Returns:
        DataFrame with validation flags
    """
    return df.withColumn(
        "has_valid_round_sequence",
        (col("round_num") >= 1) & (col("round_num") <= 99)
    ).withColumn(
        "has_valid_duration",
        (col("round_duration_seconds") >= 0) & (col("round_duration_seconds") <= 180)
    ).withColumn(
        "has_valid_scores",
        (col("ct_score") >= 0) & (col("ct_score") <= 50) &
        (col("t_score") >= 0) & (col("t_score") <= 50)
    ).withColumn(
        "has_consistent_winner",
        when(
            (col("round_winner") == "CT") & (col("ct_score") > col("t_score")),
            True
        ).when(
            (col("round_winner") == "T") & (col("t_score") > col("ct_score")),
            True
        ).when(
            col("round_winner") == "Draw",
            True
        ).otherwise(False)
    )


def create_round_summary(df: DataFrame) -> DataFrame:
    """
    Create comprehensive round summary.

    Args:
        df: DataFrame with round events

    Returns:
        DataFrame with round summary statistics
    """
    return df.groupBy("match_id").agg(
        _count("*").alias("total_rounds"),
        _count(when(col("round_winner") == "CT", True)).alias("ct_wins"),
        _count(when(col("round_winner") == "T", True)).alias("t_wins"),
        _count(when(col("round_winner") == "Draw", True)).alias("draws"),
        _avg("round_duration_seconds").alias("avg_round_duration"),
        _max("round_duration_seconds").alias("max_round_duration"),
        _min("round_duration_seconds").alias("min_round_duration"),
        _max("ct_score").alias("final_ct_score"),
        _max("t_score").alias("final_t_score")
    ).withColumn(
        "match_outcome",
        when(col("final_ct_score") > col("final_t_score"), "CT Victory")
        .when(col("final_t_score") > col("final_ct_score"), "T Victory")
        .otherwise("Draw")
    ).withColumn(
        "is_regulation_win",
        (col("total_rounds") <= 30) & (col("draws") == 0)
    ).withColumn(
        "round_competitiveness",
        when(
            col("avg_round_duration") > 100,  # Long rounds suggest close matches
            "High"
        ).when(
            col("avg_round_duration") > 60,
            "Medium"
        ).otherwise("Low")
    )


def transform_round_events_silver(df: DataFrame, enable_quality_checks: bool = True,
                                   tick_rate: int = 64, time_limit: int = 130) -> DataFrame:
    """
    Complete transformation pipeline for round events from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates round event data with quality rules
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Args:
        df: Bronze layer DataFrame with raw round events
        spark: SparkSession for broadcast joins
        enable_quality_checks: Enable data quality framework integration (default: True)
        tick_rate: Server tick rate for duration calculations (default: 64)
        time_limit: Default round time limit in seconds if not in bronze (default: 130)

    Returns:
        Transformed silver layer DataFrame with round event analytics
    """

    if "winner_team" not in df.columns and "winner_team_id" in df.columns:
        df = df.withColumnRenamed("winner_team_id", "winner_team")

    if "round_end_reason" not in df.columns and "round_end_reason_code" in df.columns:
        df = df.withColumnRenamed("round_end_reason_code", "round_end_reason")

    # ========================================================================
    # DEDUPLICATION: Drop exact duplicates and keep a single row per round key
    # ========================================================================
    df = df.dropDuplicates()
    dedupe_window = Window.partitionBy("match_id", "map_partition", "round_num").orderBy(
        col("end_tick").desc_nulls_last(),
        col("start_tick").desc_nulls_last()
    )
    df = df.withColumn("_rn", row_number().over(dedupe_window)) \
           .filter(col("_rn") == 1) \
           .drop("_rn")

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("ROUND EVENTS - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("round_events")

        # Add custom validation rules (only for fields that exist in bronze)
        checker.add_rule(QualityRule(
            "valid_round_number",
            (col("round_num") >= 1) & (col("round_num") <= 99),
            QualityLevel.CRITICAL,
            dimension=QualityDimension.VALIDITY,
            description="Round number must be between 1-99"
        ))
        checker.add_rule(QualityRule(
            "valid_scores",
            (col("ct_score") >= 0) & (col("ct_score") <= 50) &
            (col("t_score") >= 0) & (col("t_score") <= 50),
            QualityLevel.ERROR,
            dimension=QualityDimension.VALIDITY,
            description="Team scores must be between 0-50"
        ))
        # Note: round_duration_seconds and round_winner are created during transformation
        # and validated later via validate_round_events()

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")

    # Apply transformations
    df = calculate_round_duration(df, tick_rate=tick_rate)
    df = transform_round_winner_explicit(df)
    df = df.withColumn(
        "winner_clan_name",
        when(col("winner_team_id") == 2, col("t_clan_name"))
        .when(col("winner_team_id") == 3, col("ct_clan_name"))
        .otherwise(lit(None))
    )
    df = transform_round_end_reason_simple(df)
    df = validate_round_events(df)

    # ============================================================================
    # DATA QUALITY: Step 2 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("round")
        metrics = metrics_collector.collect_metrics(df)

        print(f"\n✓ Quality Metrics Collected:")
        print(f"  - Total Rows: {metrics.total_records}")
        print(f"  - Columns: {metrics.total_columns}")
        print(f"  - Completeness: {metrics.overall_completeness:.2f}%")
        print(f"  - Null Values: {sum(m.null_count for m in metrics.column_metrics)}")

        # Report round validation statistics
        valid_rounds = df.filter(
            (col("has_valid_round_sequence") == True) &
            (col("has_valid_duration") == True) &
            (col("has_valid_scores") == True)
        ).count()
        total_count = df.count()
        valid_pct = (valid_rounds / total_count * 100) if total_count > 0 else 0

        print(f"\n✓ Valid Rounds: {valid_rounds}/{total_count} ({valid_pct:.2f}%)")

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
