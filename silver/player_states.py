"""
Player states transformation functions for silver layer.

Transforms player state snapshots with health categories, movement analysis,
and player status classification.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, sqrt, coalesce, to_json, struct, filter, transform, create_map, expr
)
from .enum_mappings import EQUIPMENT_CLASS_MAP, TEAM_MAP
from .data_quality_framework import (
    DataQualityChecker, PlayerStatesQualityRules,
    MetricsCollector, QualityReporter
)


def transform_player_states(df: DataFrame, enable_quality_checks: bool = True) -> DataFrame:
    """
    Transform player state snapshots from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates player state data with PlayerStatesQualityRules
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Args:
        df: Bronze layer player states DataFrame
        enable_quality_checks: Enable data quality framework integration (default: True)

    Returns:
        Transformed silver layer DataFrame with additional analytics
    """

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("PLAYER STATES - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("player_states")
        checker.add_rules(PlayerStatesQualityRules.get_rules())

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")

    # Transform team integer code to team string using common utility
    # This preserves original code as team_id and creates new team as string
    from .common import transform_team_column
    if "team" in df.columns:
        df = transform_team_column(df, team_column="team")
    elif "team_id" in df.columns:
        team_mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])
        df = df.withColumn(
            "team",
            coalesce(team_mapping_expr[col("team_id")], lit("Unknown"))
        )

    # Note: armor_type is already provided by bronze layer - using as-is

    df = df.filter(col("round_num") > 0)

    # Add player action status
    df = df.withColumn(
        "action_status",
        when(~col("is_alive"), "Dead")
        .when(col("is_planting"), "Planting")
        .when(col("is_defusing"), "Defusing")
        .when(col("is_scoped"), "Scoped")
        .otherwise("Normal")
    )

    # ============================================================================
    # INVENTORY TRANSFORM: Remove knife from inventory, drop has_defuse
    # ============================================================================
    if "inventory" in df.columns:
        # Step 1: Extract weapons array and drop has_defuse
        df = df.withColumn("inventory", col("inventory.weapons"))

        # Step 2: Filter out Knife using SQL expression (more reliable than lambda)
        df = df.withColumn(
            "inventory",
            when(col("inventory").isNotNull(),
                expr("filter(inventory, x -> x.name != 'Knife')")
            ).otherwise(lit(None))
        )

        print("✓ Transformed inventory (Knife removed, has_defuse dropped)")

    # Convert complex nested inventory to JSON string for parquet compatibility
    if "inventory" in df.columns:
        df = df.withColumn("inventory", to_json(col("inventory")))

    # Remove unwanted fields (only those that exist in bronze and are redundant)
    fields_to_remove = [
        # "has_helmet",  # KEEP for ML! Not redundant - needed for equipment analysis
        # Note: Other fields in original list don't exist in bronze schema
    ]

    for field in fields_to_remove:
        if field in df.columns:
            df = df.drop(field)

    # ============================================================================
    # DATA QUALITY: Step 2 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("player_states")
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
        print(f"  - Status: {'''PASSED''' if report.validation_passed else '''FAILED'''}")

        print("=" * 80)

    return df
