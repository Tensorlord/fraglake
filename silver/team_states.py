"""
Team states transformation functions for silver layer.

Transforms team state snapshots with economy analysis, equipment efficiency,
and team status classification.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, round as spark_round, create_map, coalesce,
    sum as _sum, count as _count
)

from .enum_mappings import TEAM_MAP
from .clock_context import calculate_round_time
from .data_quality_framework import (
    DataQualityChecker, TeamStatesQualityRules,
    OutlierFilter,
    MetricsCollector, QualityReporter
)


def transform_team_states(df: DataFrame, enable_quality_checks: bool = True, tick_rate: int = 64) -> DataFrame:
    """
    Transform team state snapshots from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates team state data with TeamStatesQualityRules
    - Detects outliers in economy values
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Args:
        df: Bronze layer team states DataFrame
        enable_quality_checks: Enable data quality framework integration (default: True)
        tick_rate: Server tick rate for time conversion (default: 64)

    Returns:
        Transformed silver layer DataFrame with additional analytics
    """

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("TEAM STATES - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("team_states")
        checker.add_rules(TeamStatesQualityRules.get_rules())

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")

    df = df.filter(col("round_num") > 0)

    # Transform team integer to team_id and team string
    from .common import transform_team_column
    if "team" in df.columns:
        df = transform_team_column(df, team_column="team")
    elif "team_id" in df.columns:
        team_mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])
        df = df.withColumn(
            "team",
            coalesce(team_mapping_expr[col("team_id")], lit("Unknown"))
        )

    # Calculate round_time from ticks using tick rate parameter
    df = calculate_round_time(df, tick_rate=tick_rate)

    # Rename to round_time for consistency
    if "round_time_seconds" in df.columns:
        df = df.withColumnRenamed("round_time_seconds", "round_time")

    # Calculate money per alive player
    df = df.withColumn(
        "money_per_player",
        when(col("alive_players") > 0,
             spark_round(col("money") / col("alive_players"), 2)
        ).otherwise(lit(0.0))
    )

    # Calculate equipment value per alive player
    df = df.withColumn(
        "equipment_value_per_player",
        when(col("alive_players") > 0,
             spark_round(col("equipment_value") / col("alive_players"), 2)
        ).otherwise(lit(0.0))
    )

    # Add validation flags
    df = df.withColumn(
        "has_valid_team_data",
        (col("team").isNotNull()) &
        (col("clan_name").isNotNull())
    )

    df = df.withColumn(
        "has_valid_economy",
        (col("money") >= 0) &
        (col("equipment_value") >= 0)
    )

    df = df.withColumn(
        "has_valid_player_count",
        (col("alive_players") >= 0) & (col("alive_players") <= 5)
    )

    df = df.withColumn(
        "has_valid_score",
        (col("score") >= 0)
    )

    # ============================================================================
    # DATA QUALITY: Step 2 - Outlier Detection
    # ============================================================================
    if enable_quality_checks:
        # Detect outliers in equipment values
        outlier_filter = OutlierFilter(track_metrics=True)
        df_equipment_check = outlier_filter.detect_outliers(df, "equipment_value", method="iqr", factor=2.5)
        df_money_check = outlier_filter.detect_outliers(df_equipment_check, "money", method="iqr", factor=2.5)

        stats_row = df_money_check.agg(
            _count("*").alias("total_records"),
            _sum(when(col("equipment_value_is_outlier") == True, 1).otherwise(0)).alias("equipment_outliers"),
            _sum(when(col("money_is_outlier") == True, 1).otherwise(0)).alias("money_outliers")
        ).first()
        total_count = stats_row["total_records"]
        equipment_outliers = stats_row["equipment_outliers"]
        money_outliers = stats_row["money_outliers"]
        equipment_pct = (equipment_outliers / total_count * 100) if total_count > 0 else 0
        money_pct = (money_outliers / total_count * 100) if total_count > 0 else 0

        print(
            f"\nEquipment Value Outliers: {equipment_outliers}/{total_count} ({equipment_pct:.2f}%)"
        )
        print(f"Money Outliers: {money_outliers}/{total_count} ({money_pct:.2f}%)")

        # Use the version with outlier flags
        df = df_money_check

    # ============================================================================
    # DATA QUALITY: Step 3 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("team_states")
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
