"""
Game flow events transformation functions for silver layer.

These functions transform raw game flow event data from the bronze layer,
including game phase transformations and value sanitization.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, broadcast, create_map,
    sum as _sum, count as _count, avg as _avg, max as _max, min as _min,
    concat as _concat
)
from pyspark.sql.types import IntegerType, StringType, DoubleType

from .enum_mappings import GAME_PHASE_MAP
from .data_quality_framework import (
    DataQualityChecker, QualityRule, QualityLevel, QualityDimension,
    MetricsCollector, QualityReporter
)


def create_game_phase_lookup(spark) -> DataFrame:
    """
    Create a broadcastable lookup DataFrame for game phase mappings.

    Args:
        spark: SparkSession

    Returns:
        DataFrame with game_phase_code and game_phase columns
    """
    phase_data = [(code, name) for code, name in GAME_PHASE_MAP.items()]
    phase_data.append((-1, "Unknown"))  # Add default for unknown codes

    return spark.createDataFrame(phase_data, ["game_phase_code", "game_phase"])


def transform_game_phase(df: DataFrame, spark) -> DataFrame:
    """
    Transform game phase enum codes to strings.

    Args:
        df: DataFrame with previous_phase_code and new_phase_code columns
        spark: SparkSession

    Returns:
        DataFrame with previous_phase and new_phase columns added
    """
    phase_lookup = create_game_phase_lookup(spark)

    # Transform previous phase
    df_with_prev = df.join(
        broadcast(phase_lookup).alias("prev_phase_map"),
        col("previous_phase_code") == col("prev_phase_map.game_phase_code"),
        "left"
    ).withColumn(
        "previous_phase",
        coalesce(
            col("prev_phase_map.game_phase"),
            _concat(lit("GamePhase("), col("previous_phase_code").cast("string"), lit(")"))
        )
    ).drop("prev_phase_map.game_phase_code", "prev_phase_map.game_phase")

    # Transform new phase
    return df_with_prev.join(
        broadcast(phase_lookup).alias("new_phase_map"),
        col("new_phase_code") == col("new_phase_map.game_phase_code"),
        "left"
    ).withColumn(
        "new_phase",
        coalesce(
            col("new_phase_map.game_phase"),
            _concat(lit("GamePhase("), col("new_phase_code").cast("string"), lit(")"))
        )
    ).drop("new_phase_map.game_phase_code", "new_phase_map.game_phase")


def transform_game_phase_simple(df: DataFrame) -> DataFrame:
    """
    Transform game phase enum codes using when/when expressions.

    Args:
        df: DataFrame with previous_phase_code and new_phase_code columns

    Returns:
        DataFrame with previous_phase and new_phase columns added
    """
    return df.withColumn(
        "previous_phase",
        when(col("previous_phase_code") == 0, "Init")
        .when(col("previous_phase_code") == 1, "Pregame")
        .when(col("previous_phase_code") == 2, "StartGamePhase")
        .when(col("previous_phase_code") == 3, "Preround")
        .when(col("previous_phase_code") == 4, "TeamWin")
        .when(col("previous_phase_code") == 5, "Restart")
        .when(col("previous_phase_code") == 6, "Stalemate")
        .when(col("previous_phase_code") == 7, "GameOver")
        .otherwise(_concat(lit("GamePhase("), col("previous_phase_code").cast("string"), lit(")")))
    ).withColumn(
        "new_phase",
        when(col("new_phase_code") == 0, "Init")
        .when(col("new_phase_code") == 1, "Pregame")
        .when(col("new_phase_code") == 2, "StartGamePhase")
        .when(col("new_phase_code") == 3, "Preround")
        .when(col("new_phase_code") == 4, "TeamWin")
        .when(col("new_phase_code") == 5, "Restart")
        .when(col("new_phase_code") == 6, "Stalemate")
        .when(col("new_phase_code") == 7, "GameOver")
        .otherwise(_concat(lit("GamePhase("), col("new_phase_code").cast("string"), lit(")")))
    )


def sanitize_game_flow_values(df: DataFrame) -> DataFrame:
    """
    Sanitize tick and time values.

    Args:
        df: DataFrame with tick and game_time columns

    Returns:
        DataFrame with sanitized values
    """
    return df.withColumn(
        "tick_sanitized",
        when(col("tick") < 0, 0).otherwise(col("tick"))
    ).withColumn(
        "game_time_clamped",
        when(col("game_time") < 0.0, 0.0).otherwise(col("game_time"))
    )


def sanitize_game_flow_values_inplace(df: DataFrame) -> DataFrame:
    """
    Sanitize values and replace original columns.

    Args:
        df: DataFrame with tick and game_time columns

    Returns:
        DataFrame with sanitized values replacing original columns
    """
    return df.withColumn("tick", when(col("tick") < 0, 0).otherwise(col("tick"))) \
             .withColumn("game_time", when(col("game_time") < 0.0, 0.0).otherwise(col("game_time")))


def analyze_phase_transitions(df: DataFrame) -> DataFrame:
    """
    Analyze game phase transitions and their timing.

    Args:
        df: DataFrame with game phase events

    Returns:
        DataFrame with phase transition analysis
    """
    from pyspark.sql.window import Window
    from pyspark.sql.functions import lag, lead

    window_spec = Window.partitionBy("match_id").orderBy("tick")

    return df.withColumn(
        "previous_phase_timestamp",
        lag("game_time").over(window_spec)
    ).withColumn(
        "phase_duration",
        coalesce(col("game_time"), lit(0.0)) - coalesce(col("previous_phase_timestamp"), lit(0.0))
    ).withColumn(
        "transition_type",
        _concat(col("previous_phase"), lit(" → "), col("new_phase"))
    )


def calculate_match_timeline(df: DataFrame) -> DataFrame:
    """
    Calculate comprehensive match timeline from game flow events.

    Args:
        df: DataFrame with game flow events

    Returns:
        DataFrame with match timeline analysis
    """
    return df.filter(col("new_phase") != "Init").groupBy("match_id").agg(
        _min("game_time").alias("match_start_time"),
        _max("game_time").alias("match_end_time"),
        (_max("game_time") - _min("game_time")).alias("total_match_duration"),
        _count("*").alias("total_phase_transitions"),
        _count(when(col("new_phase") == "TeamWin", True)).alias("rounds_completed"),
        _count(when(col("new_phase") == "GameOver", True)).alias("match_completion")  # Should be 1
    ).withColumn(
        "match_completed",
        col("match_completion") == 1
    )


def analyze_freeze_time_windows(df: DataFrame) -> DataFrame:
    """
    Analyze freeze time windows and their efficiency.

    Args:
        df: DataFrame with freeze time events

    Returns:
        DataFrame with freeze time analysis
    """
    return df.filter(col("event_type") == "freeze_time").groupBy(
        "match_id", "round_num"
    ).agg(
        _min("start_tick").alias("freeze_start_tick"),
        _max("end_tick").alias("freeze_end_tick"),
        (_max("end_tick") - _min("start_tick")).alias("freeze_duration_ticks"),
        (_max("end_game_time") - _min("start_game_time")).alias("freeze_duration_seconds"),
        _count("*").alias("freeze_events_count")
    ).withColumn(
        "is_valid_freeze_time",
        (col("freeze_duration_seconds") >= 10) & (col("freeze_duration_seconds") <= 20)
    )


def analyze_side_switches(df: DataFrame) -> DataFrame:
    """
    Analyze team side switches and their impact.

    Args:
        df: DataFrame with side switch events

    Returns:
        DataFrame with side switch analysis
    """
    return df.filter(col("event_type") == "side_switch").groupBy(
        "match_id"
    ).agg(
        _count("*").alias("total_side_switches"),
        _min("game_time").alias("first_switch_time"),
        _max("game_time").alias("last_switch_time"),
        _avg("game_time").alias("avg_switch_time")
    ).withColumn(
        "switch_frequency",
        col("total_side_switches") / coalesce(col("last_switch_time"), lit(1.0))
    )


def calculate_game_flow_metrics(df: DataFrame) -> DataFrame:
    """
    Calculate comprehensive game flow metrics.

    Args:
        df: DataFrame with game flow events

    Returns:
        DataFrame with game flow metrics
    """
    return df.groupBy("match_id", "round_num").agg(
        _min("tick").alias("round_start_tick"),
        _max("tick").alias("round_end_tick"),
        (_max("tick") - _min("tick")).alias("round_duration_ticks"),
        _min("game_time").alias("round_start_time"),
        _max("game_time").alias("round_end_time"),
        (_max("game_time") - _min("game_time")).alias("round_duration_seconds"),
        _count("*").alias("game_flow_events"),
        _count(when(col("event_type") == "phase_change", True)).alias("phase_changes"),
        _count(when(col("event_type") == "freeze_time", True)).alias("freeze_events")
    )


def validate_game_flow_events(df: DataFrame) -> DataFrame:
    """
    Validate game flow events for logical consistency.

    Args:
        df: DataFrame with game flow events

    Returns:
        DataFrame with validation flags
    """
    return df.withColumn(
        "has_valid_tick_sequence",
        col("tick_sanitized") >= 0
    ).withColumn(
        "has_valid_time_sequence",
        col("game_time_clamped") >= 0.0
    ).withColumn(
        "has_valid_phase_transition",
        col("previous_phase_code") != col("new_phase_code")
    ).withColumn(
        "has_valid_match_context",
        (col("match_id").isNotNull()) & (col("match_id") != "")
    ).withColumn(
        "has_valid_round_context",
        (col("round_num") >= 0) & (col("round_num") <= 30)  # Reasonable round limit
    )


def detect_anomalous_game_flow(df: DataFrame) -> DataFrame:
    """
    Detect anomalous game flow patterns.

    Args:
        df: DataFrame with game flow events

    Returns:
        DataFrame with anomaly detection flags
    """
    return df.withColumn(
        "is_unusual_phase_duration",
        when(
            (col("phase_duration") > 300) |  # Phase lasting more than 5 minutes
            (col("phase_duration") < 0),     # Negative duration
            True
        ).otherwise(False)
    ).withColumn(
        "is_rapid_phase_change",
        when(col("phase_duration") < 1, True).otherwise(False)
    ).withColumn(
        "is_missing_phase_data",
        when(
            (col("previous_phase").isNull()) |
            (col("new_phase").isNull()),
            True
        ).otherwise(False)
    )


def create_game_flow_summary(df: DataFrame) -> DataFrame:
    """
    Create a comprehensive game flow summary.

    Args:
        df: DataFrame with game flow events

    Returns:
        DataFrame with game flow summary
    """
    return df.groupBy("match_id").agg(
        _min("game_time").alias("match_start"),
        _max("game_time").alias("match_end"),
        (_max("game_time") - _min("game_time")).alias("match_duration"),
        _countDistinct("round_num").alias("total_rounds"),
        _count(when(col("event_type") == "phase_change", True)).alias("total_phase_changes"),
        _count(when(col("event_type") == "side_switch", True)).alias("total_side_switches"),
        _count(when(col("event_type") == "freeze_time", True)).alias("total_freeze_periods"),
        _avg("round_duration_seconds").alias("avg_round_duration"),
        _max("round_duration_seconds").alias("max_round_duration"),
        _min("round_duration_seconds").alias("min_round_duration")
    ).withColumn(
        "is_overtime_match",
        col("total_rounds") > 30  # 30 = CS:GO-era MR15 cap; CS2 default is MR12 (24 regulation rounds)
    )


def transform_game_flow_events_silver(df: DataFrame, spark, enable_quality_checks: bool = True) -> DataFrame:
    """
    Complete transformation pipeline for game flow events from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates game flow event data with quality rules
    - Detects anomalous game flow patterns
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Args:
        df: Bronze layer DataFrame with raw game flow events
        spark: SparkSession for broadcast joins
        enable_quality_checks: Enable data quality framework integration (default: True)

    Returns:
        Transformed silver layer DataFrame with game flow analytics
    """

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("GAME FLOW EVENTS - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("game_flow_events")

        # Add custom validation rules
        checker.add_rule(QualityRule(
            "valid_tick",
            col("tick") >= 0,
            QualityLevel.CRITICAL,
            dimension=QualityDimension.VALIDITY,
            description="Tick must be non-negative"
        ))
        checker.add_rule(QualityRule(
            "valid_game_time",
            col("game_time") >= 0.0,
            QualityLevel.ERROR,
            dimension=QualityDimension.ACCURACY,
            description="Game time must be non-negative"
        ))
        checker.add_rule(QualityRule(
            "valid_phase_codes",
            col("previous_phase_code").isNotNull() & col("new_phase_code").isNotNull(),
            QualityLevel.ERROR,
            dimension=QualityDimension.COMPLETENESS,
            description="Phase codes must be present"
        ))
        checker.add_rule(QualityRule(
            "valid_phase_transition",
            col("previous_phase_code") != col("new_phase_code"),
            QualityLevel.WARNING,
            dimension=QualityDimension.CONSISTENCY,
            description="Phase transition must involve different phases"
        ))

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")

    # Apply transformations
    df = sanitize_game_flow_values_inplace(df)
    df = transform_game_phase_simple(df)
    df = analyze_phase_transitions(df)
    df = validate_game_flow_events(df)
    df = detect_anomalous_game_flow(df)

    # ============================================================================
    # DATA QUALITY: Step 2 - Anomaly Detection Reporting
    # ============================================================================
    if enable_quality_checks:
        # Report anomalies detected
        anomalous_count = df.filter(
            (col("is_unusual_phase_duration") == True) |
            (col("is_rapid_phase_change") == True) |
            (col("is_missing_phase_data") == True)
        ).count()
        total_count = df.count()
        anomaly_pct = (anomalous_count / total_count * 100) if total_count > 0 else 0

        print(f"\n✓ Anomalies Detected: {anomalous_count}/{total_count} ({anomaly_pct:.2f}%)")

        # Break down by anomaly type
        unusual_duration = df.filter(col("is_unusual_phase_duration") == True).count()
        rapid_change = df.filter(col("is_rapid_phase_change") == True).count()
        missing_data = df.filter(col("is_missing_phase_data") == True).count()

        print(f"  - Unusual Phase Duration: {unusual_duration}")
        print(f"  - Rapid Phase Change: {rapid_change}")
        print(f"  - Missing Phase Data: {missing_data}")

    # ============================================================================
    # DATA QUALITY: Step 3 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("game_flow")
        metrics = metrics_collector.collect_metrics(df)

        print(f"\n✓ Quality Metrics Collected:")
        print(f"  - Total Rows: {metrics.total_records}")
        print(f"  - Columns: {metrics.total_columns}")
        print(f"  - Completeness: {metrics.overall_completeness:.2f}%")
        print(f"  - Null Values: {sum(m.null_count for m in metrics.column_metrics)}")

    # ============================================================================
    # DATA QUALITY: Step 4 - Quality Report Generation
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