"""
Kill events transformation functions for silver layer.

These functions transform raw kill event data from the bronze layer,
including filtering, kill classifications, team transformations, and weapon classifications.

Bronze layer fields automatically passed through to silver:
- killer_clan_name: Clan name of the killer from Team.ClanName()
- victim_clan_name: Clan name of the victim from Team.ClanName()

These clan name fields provide reliable team identification beyond team codes.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, concat, broadcast, create_map,
    sum as _sum, count as _count, avg as _avg, max as _max, min as _min
)
from pyspark.sql.types import IntegerType, StringType, BooleanType

from .enum_mappings import TEAM_MAP, EQUIPMENT_CLASS_MAP, WEAPON_TYPE_MAP
from .common import add_round_time, create_team_lookup
from pyspark.sql.functions import map_filter, lit
from .data_quality_framework import (
    DataQualityChecker, KillEventsQualityRules, QualityLevel, QualityRule, QualityDimension,
    OutlierFilter, BusinessRuleFilter, NullHandler,
    MetricsCollector, QualityReporter
)


def remove_knife_from_inventory_map(df: DataFrame, input_col: str) -> DataFrame:
    """
    Remove knife (key '405') from inventory MAP column.

    Args:
        df: Input DataFrame
        input_col: Name of column with inventory MAP

    Returns:
        DataFrame with knife removed from the MAP
    """
    return df.withColumn(
        input_col,
        when(col(input_col).isNotNull(),
            map_filter(col(input_col), lambda k, v: k != lit("405"))
        ).otherwise(lit(None))
    )





def transform_inventory_map_to_names(df: DataFrame, input_col: str, output_col: str) -> DataFrame:
    """
    Transform inventory MAP from item IDs to item names, removing knife (405).
    Does NOT drop the input column - keeps both original and transformed.

    Args:
        df: Input DataFrame
        input_col: Name of input column with item ID MAP
        output_col: Name for output column with item name MAP

    Returns:
        DataFrame with both input and output columns
    """
    # Build CASE WHEN expression for each ID to name mapping
    # Skip knife (405) - everyone has it, it's not dropped
    transform_expr_parts = []
    for item_id, item_name in sorted(WEAPON_TYPE_MAP.items()):
        if item_id != 405:  # Skip knife
            # Escape single quotes in item names if any
            escaped_name = item_name.replace("'", "''")  # Double escape for SQL
            transform_expr_parts.append(f"WHEN cast(k as int) = {item_id} THEN '{escaped_name}'")

    case_when_expr = " ".join(transform_expr_parts)

    # Use selectExpr to transform the map, keeping original column
    return df.selectExpr(
        "*",
        f"""
        CASE
            WHEN {input_col} IS NULL THEN NULL
            ELSE map_from_arrays(
                transform(map_keys({input_col}), k -> CASE {case_when_expr} ELSE cast(k as string) END),
                map_values({input_col})
            )
        END AS {output_col}
        """
    )


def transform_kill_events_silver(df: DataFrame, match_metadata_df: DataFrame = None,
                                  enable_quality_checks: bool = True, tick_rate: int = 64) -> DataFrame:
    """
    Transform kill events from bronze layer to silver layer with all requested field transformations.

    Integrated with Data Quality Framework:
    - Validates data quality using KillEventsQualityRules
    - Detects and handles outliers in distance measurements
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Args:
        df: Raw kill events DataFrame from bronze layer
        match_metadata_df: DataFrame with match metadata (deprecated, kept for compatibility)
        enable_quality_checks: Enable data quality framework integration (default: True)
        tick_rate: Server tick rate for time calculations (default: 64)

    Returns:
        Transformed DataFrame with updated fields as requested
    """

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("KILL EVENTS - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("kill_events")
        checker.add_rules(KillEventsQualityRules.get_rules())

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")
        print(f"✓ Failed Checks: {sum(1 for r in validation_result.rule_results if r.failed)}")

        if not validation_result.passed:
            print("\n⚠ WARNING: Some quality checks failed:")
            for check in validation_result.rule_results:
                if check.failed:
                    print(f"  - {check.rule_name}: {check.failed_records} failures")

    # ============================================================================
    # DATA QUALITY: Step 2 - Handle Nulls
    # ============================================================================
    if enable_quality_checks:
        # Handle null values in critical fields
        null_handler = NullHandler()
        # Flag rows with null victims (but keep for analysis)
        df = null_handler.flag_nulls(df, columns=["victim_steam_id"], flag_column="has_null_victim")

    # Calculate is_wallbang while KEEPING penetrated_objects for ML!
    with_wallbang = df.withColumn(
        "is_wallbang",
        when(col("penetrated_objects") > 0, True).otherwise(False)
    )
    # NOTE: Keep penetrated_objects for ML depth analysis - don't drop it!

    # Remove unwanted fields as requested (but keep penetrated_objects!)
    cleaned_df = with_wallbang
    # penetrated_objects is now preserved for ML (alongside is_wallbang)

    # Transform team codes from int to T/CT strings using common utility
    # This preserves original codes as killer_team_id, victim_team_id
    # and creates new killer_team, victim_team as strings
    from .common import transform_team_column
    with_teams = transform_team_column(cleaned_df, team_column="killer_team")
    with_teams = transform_team_column(with_teams, team_column="victim_team")

    # Transform weapon_class: preserve numeric ID as weapon_class_id, create weapon_class as string
    weapon_class_mapping_expr = create_map([lit(x) for x in sum(EQUIPMENT_CLASS_MAP.items(), ())])
    with_weapon_class = with_teams.withColumnRenamed("weapon_class", "weapon_class_id") \
        .withColumn(
            "weapon_class",
            coalesce(weapon_class_mapping_expr[col("weapon_class_id")], lit("Unknown"))
        )

    # Transform weapon_type: preserve numeric ID as weapon_type_id, create weapon as string
    # NOTE: We keep both weapon_type_id (int) for ML and weapon (string) for readability
    weapon_type_mapping_expr = create_map([lit(x) for x in sum(WEAPON_TYPE_MAP.items(), ())])
    with_weapon = with_weapon_class.withColumnRenamed("weapon_type", "weapon_type_id") \
        .withColumn(
            "weapon",
            coalesce(weapon_type_mapping_expr[col("weapon_type_id")], lit("Unknown"))
        )

    # Add round time calculation
    with_round_time = add_round_time(with_weapon, tick_rate=tick_rate)

    # Note: killer_clan_name and victim_clan_name are now provided directly by bronze layer
    # No need to derive from team codes - bronze provides Team.ClanName() directly

    # Recalculate kill classifications without penetration fields
    with_classifications = calculate_kill_classifications_silver(with_round_time)

    # ============================================================================
    # DATA QUALITY: Step 3 - Outlier Detection
    # ============================================================================
    if enable_quality_checks:
        # Detect and handle outliers in distance (CS2 map size limit is 4096 units)
        outlier_filter = OutlierFilter(track_metrics=True)

        # First detect outliers for reporting
        with_outlier_flags = outlier_filter.detect_outliers(
            with_classifications,
            "distance",
            method="iqr",
            factor=3.0  # More lenient for distance (allows wider range)
        )

        stats_row = with_outlier_flags.agg(
            _count("*").alias("total_records"),
            _sum(when(col("distance_is_outlier") == True, 1).otherwise(0)).alias("outlier_count")
        ).first()
        total_count = stats_row["total_records"]
        outlier_count = stats_row["outlier_count"]
        outlier_pct = (outlier_count / total_count * 100) if total_count > 0 else 0

        print(f"\n✓ Distance Outliers Detected: {outlier_count}/{total_count} ({outlier_pct:.2f}%)")

        # Apply business rules filter
        business_filter = BusinessRuleFilter.for_kill_events()
        with_classifications = business_filter.apply(with_outlier_flags)

        print(f"✓ Business Rules Applied")

    # ============================================================================
    # DATA QUALITY: Step 4 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("kill_events")
        metrics = metrics_collector.collect_metrics(with_classifications)

        print(f"\n✓ Quality Metrics Collected:")
        print(f"  - Total Rows: {metrics.total_records}")
        print(f"  - Columns: {metrics.total_columns}")
        print(f"  - Completeness: {metrics.overall_completeness:.2f}%")
        print(f"  - Null Values: {sum(m.null_count for m in metrics.column_metrics)}")

    # ============================================================================
    # DATA QUALITY: Step 5 - Quality Report Generation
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

    # ============================================================================
    # INVENTORY MAPPING: Transform inventory MAP columns (remove knife, preserve IDs)
    # ============================================================================
    # Transform killer_inventory_snapshot
    if "killer_inventory_snapshot" in with_classifications.columns:
        # Step 1: Remove knife from the column (keep original column name)
        with_classifications = remove_knife_from_inventory_map(
            with_classifications,
            "killer_inventory_snapshot"
        )
        # Step 2: Create NEW column with item names (knife already removed from original)
        with_classifications = transform_inventory_map_to_names(
            with_classifications,
            "killer_inventory_snapshot",  # Source: item IDs
            "killer_inventory_snapshot_name"  # Target: item names
        )
        print("✓ Transformed killer_inventory_snapshot (removed knife, added _name version)")

    # Transform victim_inventory_snapshot
    if "victim_inventory_snapshot" in with_classifications.columns:
        # Step 1: Remove knife from the column (keep original column name)
        with_classifications = remove_knife_from_inventory_map(
            with_classifications,
            "victim_inventory_snapshot"
        )
        # Step 2: Create NEW column with item names (knife already removed from original)
        with_classifications = transform_inventory_map_to_names(
            with_classifications,
            "victim_inventory_snapshot",  # Source: item IDs
            "victim_inventory_snapshot_name"  # Target: item names
        )
        print("✓ Transformed victim_inventory_snapshot (removed knife, added _name version)")

    # Ensure *_last_place_name and armor-related columns exist for final select
    required_columns = [
        "killer_last_place_name",
        "victim_last_place_name",
        "assister_last_place_name",
        "killer_armor",
        "killer_has_helmet",
        "killer_has_defuse_kit",
        "killer_armor_type",
        "victim_armor",
        "victim_has_helmet",
        "victim_has_defuse_kit",
        "victim_armor_type",
    ]
    for col_name in required_columns:
        if col_name not in with_classifications.columns:
            with_classifications = with_classifications.withColumn(col_name, lit(None))

    if "event_id" not in with_classifications.columns:
        with_classifications = with_classifications.withColumn("event_id", lit(None).cast("string"))

    # Final column selection and reordering (including is_wallbang, clan names, and mapped inventories)
    # Note: match_id is a partition column and should be accessed separately if needed
    final_columns = [
        "event_id",
        "tick", "round_num", "game_time", "round_start_tick",
        "round_time_from_freeze_start", "round_time_from_freeze_end", "round_time_from_freeze_end_source",
        "killer_steam_id", "killer_name", "killer_team", "killer_team_id", "killer_clan_name", "killer_last_place_name",
        "killer_armor", "killer_has_helmet", "killer_has_defuse_kit", "killer_armor_type",
        "killer_pos", "killer_view_x", "killer_view_y",
        "victim_steam_id", "victim_name", "victim_team", "victim_team_id", "victim_clan_name", "victim_last_place_name",
        "victim_armor", "victim_has_helmet", "victim_has_defuse_kit", "victim_armor_type",
        "victim_pos", "victim_view_x", "victim_view_y",
        "assister_steam_id", "assister_name", "assister_last_place_name",
        "weapon_type_id", "weapon_class_id", "weapon_class", "weapon",
        "is_headshot", "no_scope", "through_smoke",
        "assisted_flash", "attacker_blind", "distance", "is_wallbang", "penetrated_objects",
        "is_knife_kill", "is_suicide", "is_team_kill", "kill_type",
        "is_bomb_planted", "bomb_plant_tick", "bomb_time_remaining", "bomb_time_since_plant",  # Bomb context
        "round_time", "match_id", "map_partition", "map_name",
    ]

    # Add inventory columns if they exist (both _id and _name versions)
    inventory_columns = [
        "killer_inventory_snapshot",  # Item IDs (knife removed)
        "killer_inventory_snapshot_name",  # Item names
        "victim_inventory_snapshot",  # Item IDs (knife removed)
        "victim_inventory_snapshot_name",  # Item names
    ]

    # Only add inventory columns that actually exist in the DataFrame
    existing_inventory_columns = [col for col in inventory_columns if col in with_classifications.columns]
    final_columns.extend(existing_inventory_columns)

    enrichment_columns = [
        "match_key",
        "match_date_key",
        "match_datetime",
        "match_date",
        "event_key",
        "event_name",
        "team1_key",
        "team2_key",
        "team1_name",
        "team2_name",
        "team1_hltv_id",
        "team2_hltv_id",
        "killer_hltv_id",
        "victim_hltv_id",
        "assister_hltv_id",
    ]
    extra_columns = [c for c in enrichment_columns if c in with_classifications.columns]

    return with_classifications.select(*final_columns, *extra_columns)


def calculate_kill_classifications_silver(df: DataFrame) -> DataFrame:
    """
    Calculate kill classification flags from raw data (updated for silver layer).

    Args:
        df: DataFrame with raw kill event data

    Returns:
        DataFrame with kill classification flags calculated
    """
    if "weapon" in df.columns:
        is_knife_expr = col("weapon") == "Knife"
    elif "weapon_type_id" in df.columns:
        is_knife_expr = col("weapon_type_id") == lit(405)
    elif "weapon_type" in df.columns:
        is_knife_expr = col("weapon_type") == "Knife"
    else:
        is_knife_expr = lit(False)

    return df.withColumn(
        "is_knife_kill",
        is_knife_expr
    ).withColumn(
        "is_suicide",
        col("killer_steam_id") == col("victim_steam_id")
    ).withColumn(
        "is_team_kill",
        (col("killer_team_id") == col("victim_team_id")) &
        ~col("is_suicide")
    ).withColumn(
        "kill_type",
        when(col("is_suicide"), "Suicide")
        .when(col("is_team_kill"), "TeamKill")
        .when(col("is_knife_kill"), "KnifeKill")
        .otherwise("NormalKill")
    )


def filter_valid_kills(df: DataFrame) -> DataFrame:
    """
    Filter out kill events with missing victim.

    Args:
        df: DataFrame with kill events

    Returns:
        Filtered DataFrame containing only valid kills
    """
    return df.filter(col("victim_steam_id").isNotNull())


def filter_valid_kills_with_metrics(df: DataFrame) -> DataFrame:
    """
    Filter kills and log data quality metrics.

    Args:
        df: DataFrame with kill events

    Returns:
        Filtered DataFrame and prints quality metrics
    """
    total_count = df.count()
    invalid_count = df.filter(col("victim_steam_id").isNull()).count()

    if invalid_count > 0:
        print(f"Warning: {invalid_count}/{total_count} kill events have null victim")

    return filter_valid_kills(df)


def calculate_kill_classifications(df: DataFrame) -> DataFrame:
    """
    Calculate kill classification flags from raw data.

    Args:
        df: DataFrame with raw kill event data

    Returns:
        DataFrame with kill classification flags calculated
    """
    if "weapon" in df.columns:
        is_knife_expr = col("weapon") == "Knife"
    elif "weapon_type_id" in df.columns:
        is_knife_expr = col("weapon_type_id") == lit(405)
    elif "weapon_type" in df.columns:
        is_knife_expr = col("weapon_type").isin(["Knife"])
    else:
        is_knife_expr = lit(False)

    return df.withColumn(
        "is_knife_kill",
        is_knife_expr
    ).withColumn(
        "is_suicide",
        col("killer_steam_id") == col("victim_steam_id")
    ).withColumn(
        "is_team_kill",
        (col("killer_team_id") == col("victim_team_id")) &
        ~col("is_suicide")
    ).withColumn(
        "kill_type",
        when(col("is_suicide"), "Suicide")
        .when(col("is_team_kill"), "TeamKill")
        .when(col("is_knife_kill"), "KnifeKill")
        .otherwise("NormalKill")
    )


def transform_team_codes(df: DataFrame, spark=None) -> DataFrame:
    """
    Transform team codes to team_id and team string columns.

    DEPRECATED: Use transform_team_column() from common.py instead.
    This wrapper is kept for backward compatibility.

    Args:
        df: DataFrame with killer_team and victim_team columns (integers)
        spark: SparkSession (ignored, kept for backward compatibility)

    Returns:
        DataFrame with killer_team_id, killer_team (string), victim_team_id, victim_team (string)
    """
    from .common import transform_team_column
    df = transform_team_column(df, team_column="killer_team")
    df = transform_team_column(df, team_column="victim_team")
    return df


def create_equipment_class_lookup(spark) -> DataFrame:
    """
    Create a broadcastable lookup DataFrame for equipment class mappings.

    Args:
        spark: SparkSession

    Returns:
        DataFrame with equipment_class_code and equipment_class columns
    """
    class_data = [(code, name) for code, name in EQUIPMENT_CLASS_MAP.items()]
    class_data.append((-1, "Unknown"))  # Add default for unknown codes

    return spark.createDataFrame(class_data, ["equipment_class_code", "equipment_class"])


def transform_weapon_class(df: DataFrame, spark) -> DataFrame:
    """
    Transform weapon class enum to category name.

    Args:
        df: DataFrame with weapon_class_code column
        spark: SparkSession

    Returns:
        DataFrame with weapon_class column added
    """
    class_lookup = create_equipment_class_lookup(spark)

    return df.join(
        broadcast(class_lookup).alias("weapon_class_map"),
        col("weapon_class") == col("weapon_class_map.equipment_class_code"),
        how="left"
    ).withColumn(
        "weapon_class_name",
        coalesce(col("weapon_class_map.equipment_class"), lit("Unknown"))
    ).drop("weapon_class_map.equipment_class_code", "weapon_class_map.equipment_class")


def calculate_kill_distance_statistics(df: DataFrame) -> DataFrame:
    """
    Calculate kill distance statistics by weapon type and team.

    Args:
        df: DataFrame with kill events including distance

    Returns:
        DataFrame with distance statistics
    """
    return df.groupBy("match_id", "weapon_class", "killer_team").agg(
        _avg("distance").alias("avg_kill_distance"),
        _max("distance").alias("max_kill_distance"),
        _min("distance").alias("min_kill_distance"),
        _count("*").alias("kill_count"),
        _count(when(col("is_headshot"), True)).alias("headshot_count"),
        _count(when(col("is_wallbang"), True)).alias("wallbang_count")
    ).withColumn(
        "headshot_percentage",
        when(col("kill_count") > 0, col("headshot_count") / col("kill_count")).otherwise(0.0)
    )


def calculate_player_kill_performance(df: DataFrame) -> DataFrame:
    """
    Calculate kill performance metrics per player.

    Args:
        df: DataFrame with kill events

    Returns:
        DataFrame with player performance metrics
    """
    return df.groupBy("match_id", "round_num", "killer_steam_id", "killer_team").agg(
        _count("*").alias("kills"),
        _count(when(col("is_headshot"), True)).alias("headshots"),
        _count(when(col("is_team_kill"), True)).alias("team_kills"),
        _count(when(col("is_suicide"), True)).alias("suicides"),
        _count(when(col("is_knife_kill"), True)).alias("knife_kills"),
        _avg("distance").alias("avg_kill_distance"),
        _max("distance").alias("max_kill_distance")
    ).withColumn(
        "headshot_percentage",
        when(col("kills") > 0, col("headshots") / col("kills")).otherwise(0.0)
    ).withColumn(
        "effective_kills",  # Kills minus team kills and suicides
        col("kills") - col("team_kills") - col("suicides")
    )


def calculate_multi_kill_sequences(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Calculate multi-kill sequences for players within rounds.

    Args:
        df: DataFrame with kill events
        tick_rate: Server tick rate (default: 64)

    Returns:
        DataFrame with multi-kill analysis
    """
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, lead, lag

    # Window spec for ordering kills within each round per player
    window_spec = Window.partitionBy("match_id", "round_num", "killer_steam_id").orderBy("tick")

    # Add sequence numbers
    kills_with_sequence = df.withColumn(
        "kill_sequence",
        row_number().over(window_spec)
    ).withColumn(
        "next_kill_time",
        lead("tick").over(window_spec)
    ).withColumn(
        "time_to_next_kill",
        col("next_kill_time") - col("tick")
    )

    # Identify multi-kills (kills within 5 seconds)
    multi_kill_window_ticks = int(5 * tick_rate)  # 5 seconds in ticks
    return kills_with_sequence.withColumn(
        "is_multi_kill",
        (col("time_to_next_kill") <= multi_kill_window_ticks) & (col("time_to_next_kill").isNotNull())
    ).withColumn(
        "multi_kill_streak",
        when(col("is_multi_kill"), 1).otherwise(0)
    )


def calculate_weapon_effectiveness(df: DataFrame) -> DataFrame:
    """
    Calculate weapon effectiveness statistics.

    Args:
        df: DataFrame with kill events

    Returns:
        DataFrame with weapon effectiveness metrics
    """
    return df.groupBy("weapon", "weapon_class").agg(
        _count("*").alias("total_kills"),
        _count(when(col("is_headshot"), True)).alias("headshot_kills"),
        _count(when(col("is_wallbang"), True)).alias("wallbang_kills"),
        _count(when(col("is_knife_kill"), True)).alias("knife_kills"),
        _avg("distance").alias("avg_kill_distance"),
        _max("distance").alias("max_kill_distance"),
        _min("distance").alias("min_kill_distance")
    ).withColumn(
        "headshot_percentage",
        when(col("total_kills") > 0, col("headshot_kills") / col("total_kills")).otherwise(0.0)
    ).withColumn(
        "one_shot_percentage",  # Percentage of kills that are one-shots (HS or knife)
        when(col("total_kills") > 0,
             (col("headshot_kills") + col("knife_kills")) / col("total_kills")
        ).otherwise(0.0)
    )


def analyze_clutch_situations(df: DataFrame) -> DataFrame:
    """
    Analyze clutch situations (1vX scenarios).

    Args:
        df: DataFrame with kill events

    Returns:
        DataFrame with clutch analysis
    """
    # This is a simplified version - a full implementation would need
    # alive player counts at the time of each kill
    return df.filter(col("tick").isNotNull()).withColumn(
        "is_potential_clutch",
        when(col("tick") > 0, True).otherwise(False)
    )
    # Note: Full clutch analysis requires additional context about
    # alive players that would need to be reconstructed from events


def validate_kill_events(df: DataFrame) -> DataFrame:
    """
    Validate kill events for logical consistency.

    Args:
        df: DataFrame with kill events

    Returns:
        DataFrame with validation flags
    """
    return df.withColumn(
        "has_valid_killer",
        col("killer_steam_id").isNotNull() & (col("killer_steam_id") > 0)
    ).withColumn(
        "has_valid_victim",
        col("victim_steam_id").isNotNull() & (col("victim_steam_id") > 0)
    ).withColumn(
        "has_valid_distance",
        (col("distance") >= 0) & (col("distance") <= 4096)  # CS2 map size limit
    ).withColumn(
        "is_same_team_kill",
        col("killer_team_id") == col("victim_team_id")
    )


def calculate_round_outcomes(df: DataFrame) -> DataFrame:
    """
    Calculate round outcomes based on kill events.

    Args:
        df: DataFrame with kill events

    Returns:
        DataFrame with round outcome analysis
    """
    return df.groupBy("match_id", "round_num").agg(
        _count("*").alias("total_kills"),
        _count(when(col("killer_team") == "T", True)).alias("t_kills"),
        _count(when(col("killer_team") == "CT", True)).alias("ct_kills"),
        _count(when(col("is_team_kill"), True)).alias("team_kills"),
        _count(when(col("is_suicide"), True)).alias("suicides"),
        _max("tick").alias("last_kill_tick"),
        _min("tick").alias("first_kill_tick"),
        (_max("tick") - _min("tick")).alias("round_duration_ticks")
    ).withColumn(
        "dominant_team",
        when(col("t_kills") > col("ct_kills"), "T")
        .when(col("ct_kills") > col("t_kills"), "CT")
        .otherwise("Even")
    )
