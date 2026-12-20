"""
Weapon Fire Events Silver Layer Transformations

This module transforms weapon fire events from the bronze layer to the silver layer.
It adds weapon classification, ammo analysis, and combat context.

Created: 2025-11-09
Purpose: Transform raw weapon fire events into analytical silver layer data
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, create_map, isnan, isnull,
    round as spark_round, abs, concat_ws, count, avg, sum as spark_sum,
    max as spark_max, min as spark_min, sum as _sum, count as _count
)
from pyspark.sql.types import IntegerType, StringType, BooleanType, DoubleType

from .enum_mappings import (
    TEAM_MAP,
    WEAPON_TYPE_MAP,
    EQUIPMENT_CLASS_MAP
)
from .data_quality_framework import (
    DataQualityChecker, QualityRule, QualityLevel, QualityDimension,
    OutlierFilter,
    MetricsCollector, QualityReporter
)


def transform_weapon_name(df: DataFrame) -> DataFrame:
    """
    Transform weapon_type enum to human-readable weapon name.

    Args:
        df: DataFrame with weapon_type column (integer enum)

    Returns:
        DataFrame with weapon column (string name)
    """
    # Create weapon mapping expression
    weapon_mapping_expr = create_map([lit(x) for x in sum(WEAPON_TYPE_MAP.items(), ())])

    return df.withColumn(
        "weapon",
        coalesce(weapon_mapping_expr[col("weapon_type")], lit("Unknown"))
    )


def transform_weapon_class_name(df: DataFrame) -> DataFrame:
    """
    Transform weapon_class enum to human-readable class name.

    Args:
        df: DataFrame with weapon_class column (integer enum)

    Returns:
        DataFrame with weapon_class_name column (string name)
    """
    # Create weapon class mapping expression
    class_mapping_expr = create_map([lit(x) for x in sum(EQUIPMENT_CLASS_MAP.items(), ())])

    return df.withColumn(
        "weapon_class_name",
        coalesce(class_mapping_expr[col("weapon_class")], lit("Unknown"))
    )


def transform_shooter_team(df: DataFrame) -> DataFrame:
    """
    Transform shooter_team integer to shooter_team_id and shooter_team string.

    DEPRECATED: Use transform_team_column() from common.py instead.
    This wrapper is kept for backward compatibility.

    Args:
        df: DataFrame with shooter_team column (integer: 0=Unassigned, 1=Spectator, 2=T, 3=CT)

    Returns:
        DataFrame with shooter_team renamed to shooter_team_id and new shooter_team column (string)
    """
    from .common import transform_team_column
    return transform_team_column(df, team_column="shooter_team")


def calculate_round_time(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Calculate round time in seconds based on tick information.

    Args:
        df: DataFrame with tick and round_start_tick columns
        tick_rate: Server tick rate for time conversion (default: 64)

    Returns:
        DataFrame with round_time column (seconds)
    """
    from .common import add_round_time

    df = add_round_time(df, tick_rate=tick_rate)
    return df.withColumn("round_time", spark_round(col("round_time"), 3))


def classify_fire_timing(df: DataFrame) -> DataFrame:
    """
    Classify weapon fire timing within round context.

    Args:
        df: DataFrame with round_time and is_bomb_planted columns

    Returns:
        DataFrame with fire_timing_category column
    """
    return df.withColumn(
        "fire_timing_category",
        when(col("is_bomb_planted") == False,
            when(col("round_time") <= 30, "Early Round")
            .when(col("round_time") <= 60, "Mid Round")
            .when(col("round_time") <= 90, "Late Round")
            .otherwise("Overtime")
        ).when(col("is_bomb_planted") == True,
            when(col("bomb_time_remaining") > 35, "Pre-Plant")
            .when(col("bomb_time_remaining") > 20, "Post-Plant (Early)")
            .when(col("bomb_time_remaining") > 5, "Post-Plant (Mid)")
            .otherwise("Post-Plant (Late)")
        ).otherwise("Unknown")
    )


def calculate_ammo_efficiency(df: DataFrame) -> DataFrame:
    """
    Calculate ammunition efficiency metrics.

    Args:
        df: DataFrame with ammo_in_clip and ammo_reserve columns

    Returns:
        DataFrame with ammo efficiency metrics
    """
    return df.withColumn(
        "total_ammo",
        col("ammo_in_clip") + col("ammo_reserve")
    ).withColumn(
        "ammo_reserve_ratio",
        when(col("ammo_in_clip") > 0,
            spark_round(col("ammo_reserve") / col("ammo_in_clip"), 2)
        ).otherwise(lit(0.0))
    ).withColumn(
        "is_low_ammo",
        (col("ammo_in_clip") <= 3) & (col("weapon_class") != 5)  # Not equipment
    ).withColumn(
        "ammo_usage_category",
        when(col("ammo_in_clip") <= 0, "Empty")
        .when(col("ammo_in_clip") <= 3, "Low")
        .when(col("ammo_in_clip") <= 10, "Medium")
        .otherwise("High")
    )


def calculate_combat_readiness(df: DataFrame) -> DataFrame:
    """
    Calculate combat readiness based on weapon and ammo state.

    Args:
        df: DataFrame with weapon and ammo information

    Returns:
        DataFrame with combat readiness metrics
    """
    return df.withColumn(
        "is_combat_ready",
        when(col("weapon_class") == 5, lit(False))  # Equipment is not combat ready
        .when(col("weapon_class") == 6, lit(True))   # Grenades are always ready
        .when(col("ammo_in_clip") > 0, lit(True))   # Weapons with ammo are ready
        .otherwise(lit(False))
    ).withColumn(
        "combat_readiness_level",
        when(col("weapon_class") == 5, "Equipment")
        .when(col("weapon_class") == 6, "Grenade")
        .when(col("ammo_in_clip") == 0, "No Ammo")
        .when(col("ammo_in_clip") <= 3, "Low Ammo")
        .otherwise("Ready")
    )


def classify_weapon_category(df: DataFrame) -> DataFrame:
    """
    Classify weapons into broader categories for analysis.

    Args:
        df: DataFrame with weapon_class_name column

    Returns:
        DataFrame with weapon_category column
    """
    return df.withColumn(
        "weapon_category",
        when(col("weapon_class_name") == "Pistol", "Sidearm")
        .when(col("weapon_class_name").isin(["SMG", "Heavy"]), "Close Combat")
        .when(col("weapon_class_name") == "Rifle", "Primary Weapon")
        .when(col("weapon_class_name") == "Grenade", "Utility")
        .when(col("weapon_class_name") == "Equipment", "Gear")
        .otherwise("Other")
    )


def detect_eco_rounds(df: DataFrame) -> DataFrame:
    """
    Detect if weapon fire occurs during eco rounds (using weapon class as proxy).

    Args:
        df: DataFrame with weapon_class_name column

    Returns:
        DataFrame with is_eco_round column
    """
    return df.withColumn(
        "is_eco_round",
        when(col("weapon_class_name").isin(["Pistol", "Equipment"]), lit(True))
        .otherwise(lit(False))
    )


def validate_weapon_fire_events(df: DataFrame) -> DataFrame:
    """
    Validate weapon fire events for logical consistency.

    Args:
        df: DataFrame with weapon fire events

    Returns:
        DataFrame with validation flags
    """
    return df.withColumn(
        "has_valid_weapon",
        col("weapon").isNotNull() & (col("weapon") != "Unknown")
    ).withColumn(
        "has_valid_shooter",
        (col("shooter_steam_id").isNotNull()) &
        (col("shooter_steam_id") > 0) &
        (col("shooter_name").isNotNull())
    ).withColumn(
        "has_valid_ammo_data",
        (col("ammo_in_clip").isNotNull()) &
        (col("ammo_reserve").isNotNull()) &
        (col("ammo_in_clip") >= 0) &
        (col("ammo_reserve") >= 0)
    ).withColumn(
        "has_valid_position",
        (col("shooter_pos").isNotNull()) &
        (col("shooter_pos.x").isNotNull()) &
        (col("shooter_pos.y").isNotNull()) &
        (col("shooter_pos.z").isNotNull())
    ).withColumn(
        "has_valid_timing",
        (col("tick") >= 0) &
        (col("round_time") >= 0)
    )


def transform_weapon_fire_events_silver(df: DataFrame, enable_quality_checks: bool = True, tick_rate: int = 64) -> DataFrame:
    """
    Complete transformation pipeline for weapon fire events from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates weapon fire data with quality rules
    - Detects outliers in ammo values
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    This function applies all transformations to convert raw weapon fire data
    into analytical silver layer data with enhanced context and classifications.

    Args:
        df: Bronze layer DataFrame with raw weapon fire events
        enable_quality_checks: Enable data quality framework integration (default: True)
        tick_rate: Server tick rate for time conversion (default: 64)

    Returns:
        Transformed silver layer DataFrame with enhanced weapon fire analytics

    Filtering Rules:
        - Removes records with round_num = 0 (warmup rounds)
        - Removes records with weapon_type = 405 (knife attacks)
    """

    if "weapon_type" not in df.columns and "weapon_type_id" in df.columns:
        df = df.withColumnRenamed("weapon_type_id", "weapon_type")

    if "weapon_class" not in df.columns and "weapon_class_id" in df.columns:
        df = df.withColumnRenamed("weapon_class_id", "weapon_class")

    if "shooter_team" not in df.columns and "shooter_team_id" in df.columns:
        team_mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])
        df = df.withColumn(
            "shooter_team",
            coalesce(team_mapping_expr[col("shooter_team_id")], lit("Unknown"))
        )

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("WEAPON FIRE EVENTS - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("weapon_fire")

        # Add custom validation rules
        checker.add_rule(QualityRule(
            "valid_ammo",
            (col("ammo_in_clip") >= 0) & (col("ammo_reserve") >= 0),
            QualityLevel.ERROR,
            dimension=QualityDimension.VALIDITY,
            description="Ammo values must be non-negative"
        ))
        checker.add_rule(QualityRule(
            "valid_weapon",
            col("weapon_type").isNotNull(),
            QualityLevel.CRITICAL,
            dimension=QualityDimension.COMPLETENESS,
            description="Weapon type must be present"
        ))
        checker.add_rule(QualityRule(
            "valid_shooter",
            col("shooter_steam_id").isNotNull() & (col("shooter_steam_id") > 0),
            QualityLevel.CRITICAL,
            dimension=QualityDimension.COMPLETENESS,
            description="Shooter must be identified"
        ))

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")
        print(f"✓ Failed Checks: {sum(1 for r in validation_result.rule_results if r.failed)}")

    # Step 0: Apply data quality filters
    # Filter out warmup rounds (round_num = 0)
    df = df.filter(col("round_num") > 0)

    # Filter out knife attacks (weapon_type = 405)
    df = df.filter(col("weapon_type") != 405)

    # Step 1: Transform enum values to human-readable strings
    df = transform_weapon_name(df)
    df = transform_weapon_class_name(df)
    df = transform_shooter_team(df)

    # Step 2: Calculate timing metrics (basic round_time only)
    df = calculate_round_time(df, tick_rate=tick_rate)
    # REMOVED: classify_fire_timing - fire_timing_category not needed

    # Step 3: Calculate basic ammo totals (removed efficiency metrics)
    df = df.withColumn(
        "total_ammo",
        col("ammo_in_clip") + col("ammo_reserve")
    )
    # REMOVED: calculate_ammo_efficiency - ammo_reserve_ratio, is_low_ammo, ammo_usage_category not needed

    # REMOVED: Step 4: calculate_combat_readiness - is_combat_ready, combat_readiness_level not needed

    # REMOVED: Step 5: classify_weapon_category - weapon_category not needed
    # REMOVED: detect_eco_rounds - is_eco_round not needed

    # Step 6: Validate events
    df = validate_weapon_fire_events(df)

    # ============================================================================
    # DATA QUALITY: Step 2 - Outlier Detection
    # ============================================================================
    if enable_quality_checks:
        # Detect outliers in ammo values for reporting
        outlier_filter = OutlierFilter(track_metrics=True)
        df_ammo_check = outlier_filter.detect_outliers(df, "ammo_in_clip", method="iqr", factor=2.0)

        stats_row = df_ammo_check.agg(
            _count("*").alias("total_records"),
            _sum(when(col("ammo_in_clip_is_outlier") == True, 1).otherwise(0)).alias("outlier_count")
        ).first()
        total_count = stats_row["total_records"]
        ammo_outliers = stats_row["outlier_count"]
        ammo_pct = (ammo_outliers / total_count * 100) if total_count > 0 else 0

        print(f"\n✓ Ammo Outliers Detected: {ammo_outliers}/{total_count} ({ammo_pct:.2f}%)")

        # Use the version with outlier flags
        df = df_ammo_check

    # ============================================================================
    # DATA QUALITY: Step 3 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("weapon_fire_events")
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
        print(f"  - Status: {'PASSED' if report.validation_passed else 'FAILED'}")

        print("=" * 80)

    return df


def create_weapon_fire_summary(df: DataFrame) -> DataFrame:
    """
    Create comprehensive weapon fire summary statistics.

    Args:
        df: Transformed silver layer DataFrame

    Returns:
        Summary DataFrame with weapon fire statistics
    """
    return df.groupBy(
        "shooter_team", "shooter_clan_name", "weapon_class_name"
    ).agg(
        count("*").alias("total_shots"),
        avg("round_time").alias("avg_round_time"),
        avg("ammo_in_clip").alias("avg_ammo_in_clip"),
        avg("ammo_reserve").alias("avg_ammo_reserve"),
        avg("total_ammo").alias("avg_total_ammo")
    ).orderBy(
        col("shooter_team"),
        col("total_shots").desc()
    )


def analyze_weapon_usage_patterns(df: DataFrame) -> DataFrame:
    """
    Analyze weapon usage patterns by weapon type.

    Args:
        df: Transformed silver layer DataFrame

    Returns:
        DataFrame with weapon usage pattern analysis
    """
    return df.groupBy(
        "weapon", "weapon_class_name"
    ).agg(
        count("*").alias("usage_count"),
        avg("round_time").alias("avg_round_time"),
        avg("ammo_in_clip").alias("avg_ammo_at_fire"),
        avg("total_ammo").alias("avg_total_ammo")
    ).orderBy(
        col("weapon"),
        col("usage_count").desc()
    )
