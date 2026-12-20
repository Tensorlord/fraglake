"""
Freeze events transformation functions for silver layer.

Transforms freeze time state change events with state transition tracking
and round time analysis.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import col, when, lit, current_timestamp, row_number, max as _max
from .data_quality_framework import (
    DataQualityChecker, FreezeEventsQualityRules,
    MetricsCollector, QualityReporter
)


def transform_freeze_events(df: DataFrame, enable_quality_checks: bool = True) -> DataFrame:
    """
    Transform freeze time state change events from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates freeze event data with FreezeEventsQualityRules
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Args:
        df: Bronze layer freeze events DataFrame
        enable_quality_checks: Enable data quality framework integration (default: True)

    Returns:
        Transformed silver layer DataFrame with freeze state analysis
    """

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("FREEZE EVENTS - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("freeze_events")
        checker.add_rules(FreezeEventsQualityRules.get_rules())

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")

    # ============================================================================
    # DATA QUALITY: Apply Filters from config.yaml
    # ============================================================================
    # Filter: valid_round
    df = df.filter(col("round_num") > 0)

    # Filter: valid_freeze_state_change
    # Only keep rows where freeze state actually changed
    df = df.filter(col("old_is_freezetime") != col("new_is_freezetime"))

    if enable_quality_checks:
        print(f"✓ Applied data quality filters")

    # ============================================================================
    # TRANSFORMATIONS: Round 1 knife round refresh handling
    # ============================================================================
    # For round_num == 1: keep only the 2 latest events by tick.
    # For other rounds: keep only the 2 earliest events by tick.
    window_desc = Window.partitionBy("match_id", "map_partition", "round_num").orderBy(col("tick").desc())
    window_asc = Window.partitionBy("match_id", "map_partition", "round_num").orderBy(col("tick").asc())

    df = df.withColumn(
        "_rn",
        when(col("round_num") == 1, row_number().over(window_desc))
        .otherwise(row_number().over(window_asc))
    ).filter(col("_rn") <= 2).drop("_rn")

    # ============================================================================
    # TRANSFORMATIONS: Tactical pause detection
    # ============================================================================
    # If the freeze end tick - freeze start tick is between 3000 and 5200 ticks,
    # mark the round as a tactical pause. Computed per (match_id, map_partition, round_num).
    window_round = Window.partitionBy("match_id", "map_partition", "round_num")
    df = df.withColumn(
        "_freeze_start_tick",
        _max(when(col("new_is_freezetime") == True, col("tick"))).over(window_round)
    ).withColumn(
        "_freeze_end_tick",
        _max(when(col("new_is_freezetime") == False, col("tick"))).over(window_round)
    ).withColumn(
        "is_tactical_pause",
        (col("_freeze_end_tick") - col("_freeze_start_tick")).between(3000, 5200)
    ).drop("_freeze_start_tick", "_freeze_end_tick")

    # ============================================================================
    # TRANSFORMATIONS: Calculated Fields from config.yaml
    # ============================================================================

    # Calculate freeze_state_change: 'started' or 'ended'
    df = df.withColumn(
        "freeze_state_change",
        when(col("new_is_freezetime") == True, lit("started"))
        .when(col("new_is_freezetime") == False, lit("ended"))
        .otherwise("unknown")
    )

    # Calculate round_time in seconds (assuming 64 ticks per second for CS2)
    # For production with 128 ticks, this will be handled by config tick_rate
    df = df.withColumn(
        "round_time",
        (col("tick") - col("round_start_tick")) / 64.0
    )

    print("✓ Added calculated fields: freeze_state_change, round_time")

    # ============================================================================
    # METADATA: Add pipeline metadata columns
    # ============================================================================
    df = df.withColumn("transformation_timestamp", current_timestamp())
    df = df.withColumn("source_system", lit("bronze_cs_data"))
    df = df.withColumn("pipeline_version", lit("1.0.0"))

    print("✓ Added metadata columns")

    # ============================================================================
    # DATA QUALITY: Step 2 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("freeze_events")
        metrics = metrics_collector.collect_metrics(df)

        print(f"\n✓ Quality Metrics Collected:")
        print(f"  - Total Rows: {metrics.total_records}")
        print(f"  - Columns: {metrics.total_columns}")
        print(f"  - Completeness: {metrics.overall_completeness:.2f}%")
        print(f"  - Null Values: {sum(m.null_count for m in metrics.column_metrics)}")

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
        print(f"  - Status: {'PASSED' if report.validation_passed else 'FAILED'}")

        print("=" * 80)

    return df
