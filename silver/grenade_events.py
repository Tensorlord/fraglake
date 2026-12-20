"""
Grenade events transformation functions for silver layer.

These functions transform raw grenade event data from the bronze layer,
including grenade type transformations and damage association.

Bronze layer fields automatically passed through to silver:
- thrower_clan_name: Clan name of the player who threw the grenade from Team.ClanName()

This clan name field provides reliable team identification beyond team codes.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, broadcast, create_map, collect_list,
    sum as _sum, count as _count, avg as _avg, max as _max, min as _min,
    concat as _concat, explode, size, sort_array
)
from pyspark.sql.types import IntegerType, StringType, ArrayType

from .enum_mappings import GRENADE_TYPE_MAP, WEAPON_TO_GRENADE_TYPE_MAP, WEAPON_TYPE_MAP
from .common import add_round_time
from .data_quality_framework import (
    DataQualityChecker, QualityRule, QualityLevel, QualityDimension,
    OutlierFilter,
    MetricsCollector, QualityReporter
)


def transform_grenade_type(df: DataFrame) -> DataFrame:
    """
    Transform grenade type enum to string name while preserving numeric code.

    Args:
        df: DataFrame with grenade_type column (BIGINT code from bronze layer)

    Returns:
        DataFrame with grenade_name column added (keeps grenade_type as int)
    """
    # Create mapping expression using WEAPON_TYPE_MAP which has the correct codes
    mapping_expr = create_map([lit(x) for x in sum(WEAPON_TYPE_MAP.items(), ())])

    # Add grenade_name while keeping original grenade_type (int) column
    return df.withColumn(
        "grenade_name",
        coalesce(
            mapping_expr[col("grenade_type")],
            lit("Unknown Grenade")
        )
    )


def add_flight_timing(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Calculate grenade flight time from throw to explosion.

    Args:
        df: DataFrame with grenade events
        tick_rate: Server tick rate in ticks per second (default: 64 for CS2)

    Returns:
        DataFrame with flight_time_ticks and flight_time_seconds columns added

    Use cases:
        - Analyze throw techniques (bouncing vs. direct throws)
        - Identify unusual delays
        - Detect throw patterns
    """
    return df.withColumn(
        "flight_time_ticks",
        when(col("explode_tick") > 0, col("explode_tick") - col("tick")).otherwise(None)
    ).withColumn(
        "flight_time_seconds",
        when(col("explode_tick") > 0, (col("explode_tick") - col("tick")) / lit(tick_rate)).otherwise(None)
    )


def add_effect_duration(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Calculate effect duration for grenades with lasting effects.

    Only applicable to Smoke, Molotov, Incendiary, Decoy grenades.
    HE and Flash grenades have instant effects and won't have these fields populated.

    Args:
        df: DataFrame with grenade events
        tick_rate: Server tick rate in ticks per second (default: 64 for CS2)

    Returns:
        DataFrame with effect_duration_ticks and effect_duration_seconds columns added

    Use cases:
        - Detect early extinguishment (smoke shot out, molotov extinguished)
        - Analyze positioning effectiveness
        - Identify optimal utility usage timing
    """
    return df.withColumn(
        "effect_duration_ticks",
        when(
            (col("start_tick") > 0) & (col("end_tick") > 0),
            col("end_tick") - col("start_tick")
        ).otherwise(None)
    ).withColumn(
        "effect_duration_seconds",
        when(
            (col("start_tick") > 0) & (col("end_tick") > 0),
            (col("end_tick") - col("start_tick")) / lit(tick_rate)
        ).otherwise(None)
    )


def create_grenade_type_lookup(spark) -> DataFrame:
    """
    Create a broadcastable lookup DataFrame for grenade type mappings.

    Args:
        spark: SparkSession

    Returns:
        DataFrame with grenade_type (int code) and grenade_name (string) columns
    """
    grenade_data = [(code, name) for code, name in GRENADE_TYPE_MAP.items()]
    grenade_data.append((-1, "Unknown"))  # Add default for unknown codes

    return spark.createDataFrame(grenade_data, ["grenade_type", "grenade_name"])


def map_weapon_to_grenade_type(df: DataFrame) -> DataFrame:
    """
    Map weapon names to grenade types for damage association.

    IMPORTANT: This function is designed for damage_events DataFrames, NOT grenade_events.

    The damage_events table from bronze layer contains a weapon_name field.
    The grenade_events table from bronze layer contains a grenade_type field (BIGINT code).

    Use this function when processing damage_df in associate_grenade_damage() to identify
    which damage events were caused by grenades.

    Args:
        df: DataFrame with weapon_name column (from damage_events table)

    Returns:
        DataFrame with grenade_type_from_weapon column added

    Schema Requirements:
        - Input: requires weapon_name column (STRING) - exists in damage_events
        - Output: adds grenade_type_from_weapon column (STRING)
    """
    return df.withColumn(
        "grenade_type_from_weapon",
        when(col("weapon_name") == "HE Grenade", "HE")
        .when(col("weapon_name") == "Molotov", "Molotov")
        .when(col("weapon_name").isin(["Incendiary Grenade", "Fire"]), "Incendiary")
        .when(col("weapon_name") == "Flashbang", "Flash")
        .when(col("weapon_name") == "Smoke Grenade", "Smoke")
        .when(col("weapon_name") == "Decoy Grenade", "Decoy")
        .otherwise(None)
    )


def enhance_grenade_data_with_damage_stats(spark, grenade_df: DataFrame, damage_df: DataFrame) -> DataFrame:
    """
    Enhance grenade events with damage statistics using bronze layer's pre-computed damage_ticks.

    This optimized approach trusts the bronze layer's precise damage association instead of
    recomputing it from scratch, providing better performance and consistency.

    Args:
        spark: SparkSession
        grenade_df: DataFrame with grenade events (including pre-computed damage_ticks from bronze layer)
        damage_df: DataFrame with damage events (for additional statistics only)

    Returns:
        DataFrame with enhanced grenade events including damage statistics

    Performance Benefits:
        - No expensive grenade-damage joins (O(n²) complexity)
        - Leverages pre-computed damage associations from bronze layer
        - Maintains consistent timing logic across pipeline
        - Reduced computational overhead
    """

    # Enhance grenade events with damage metrics using pre-computed damage_ticks
    enhanced_grenades = grenade_df.withColumn(
        "damage_count",
        when(col("damage_ticks").isNotNull(), size(col("damage_ticks"))).otherwise(0)
    ).withColumn(
        "has_damage",
        col("damage_count") > 0
    ).withColumn(
        "first_damage_tick",
        when(col("damage_count") > 0, col("damage_ticks")[0]).otherwise(None)
    ).withColumn(
        "last_damage_tick",
        when(col("damage_count") > 0, col("damage_ticks")[col("damage_count") - 1]).otherwise(None)
    ).withColumn(
        "damage_duration_ticks",
        when(col("damage_count") > 1, col("last_damage_tick") - col("first_damage_tick")).otherwise(0)
    )

    # Optional: Add damage statistics from damage events for additional analysis
    # This join is much more efficient since we're not doing the complex association logic
    if damage_df is not None:
        # Filter damage events for basic weapon classification
        weapon_classified_damage = damage_df.withColumn(
            "weapon_class",
            when(col("weapon_type").isin([506, 502, 503, 504, 505, 501]), "Grenade")
            .otherwise("Other")
        ).filter(col("weapon_class") == "Grenade")

        # Register temp views for efficient join
        enhanced_grenades.createOrReplaceTempView("enhanced_grenades")
        weapon_classified_damage.createOrReplaceTempView("grenade_damage_stats")

        # Add aggregate damage statistics (much more efficient join)
        grenades_with_stats = spark.sql("""
            SELECT
                g.*,
                COALESCE(stats.total_health_damage, 0) as additional_health_damage,
                COALESCE(stats.total_armor_damage, 0) as additional_armor_damage,
                COALESCE(stats.victims_count, 0) as additional_victims_count
            FROM enhanced_grenades g
            LEFT JOIN (
                SELECT
                    d.match_id,
                    d.round_num,
                    d.attacker_steam_id,
                    SUM(d.health_damage) as total_health_damage,
                    SUM(d.armor_damage) as total_armor_damage,
                    COUNT(DISTINCT d.victim_steam_id) as victims_count
                FROM grenade_damage_stats d
                GROUP BY d.match_id, d.round_num, d.attacker_steam_id
            ) stats ON g.match_id = stats.match_id
                  AND g.round_num = stats.round_num
                  AND g.thrower_steam_id = stats.attacker_steam_id
        """)

        return grenades_with_stats

    return enhanced_grenades


def associate_grenade_damage_optimized(spark, grenade_df: DataFrame, damage_df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Optimized grenade damage association that trusts bronze layer's pre-computed damage_ticks.

    This is a drop-in replacement for the old associate_grenade_damage function that
    leverages the precise damage associations from the bronze layer instead of recomputing them.

    Args:
        spark: SparkSession
        grenade_df: DataFrame with grenade events (including pre-computed damage_ticks)
        damage_df: DataFrame with damage events (for additional statistics only)
        tick_rate: Server tick rate (kept for backward compatibility)

    Returns:
        DataFrame with enhanced grenade events including damage statistics

    Performance Improvement:
        - Eliminates O(n²) grenade-damage join complexity
        - Uses pre-computed damage associations from bronze layer
        - Maintains consistent logic across pipeline
    """
    return enhance_grenade_data_with_damage_stats(spark, grenade_df, damage_df)


def calculate_grenade_effectiveness(df: DataFrame) -> DataFrame:
    """
    Calculate grenade effectiveness metrics using pre-computed damage data.

    Args:
        df: DataFrame with grenade events and associated damage

    Returns:
        DataFrame with effectiveness metrics
    """
    grenade_name_col = col("grenade_name") if "grenade_name" in df.columns else col("grenade_type")
    return df.withColumn(
        "caused_damage",
        when(col("damage_count") > 0, True).otherwise(False)
    ).withColumn(
        "hit_multiple_players",
        when(col("damage_count") > 1, True).otherwise(False)
    ).withColumn(
        "effectiveness_score",
        when(
            grenade_name_col == "HE Grenade",
            coalesce(col("additional_health_damage"), lit(0)) / 100.0  # Normalize to max 100 damage
        ).when(
            grenade_name_col.isin(["Molotov", "Incendiary Grenade", "Molotov/Incendiary"]),
            coalesce(col("additional_health_damage"), lit(0)) / 150.0  # Fire can do more damage
        ).when(
            grenade_name_col == "Flashbang",
            when(col("victims_count") > 0, col("victims_count") * 0.2).otherwise(0.0)
        ).when(
            grenade_name_col == "Smoke Grenade",
            0.1  # Smoke effectiveness not measured in damage
        ).otherwise(0.0)
    )


def analyze_grenade_damage_patterns(df: DataFrame) -> DataFrame:
    """
    Analyze damage patterns from pre-computed damage_ticks data.

    This function provides insights into grenade effectiveness using the bronze layer's
    precise damage associations without recomputing them.

    Args:
        df: DataFrame with grenade events including damage_ticks

    Returns:
        DataFrame with damage pattern analysis
    """
    grenade_name_col = col("grenade_name") if "grenade_name" in df.columns else col("grenade_type")
    return df.withColumn(
        "damage_pattern_type",
        when(
            col("damage_count") == 0, "No Damage"
        ).when(
            col("damage_count") == 1, "Single Hit"
        ).when(
            (grenade_name_col == "HE Grenade") & (col("damage_count") > 1), "Multi-Hit Explosion"
        ).when(
            grenade_name_col.isin(["Molotov", "Incendiary Grenade", "Molotov/Incendiary"]) &
            (col("damage_count") > 1), "Fire Damage Over Time"
        ).otherwise("Complex Pattern")
    ).withColumn(
        "average_damage_interval_ticks",
        when(
            col("damage_count") > 1,
            col("damage_duration_ticks") / (col("damage_count") - 1)
        ).otherwise(0)
    ).withColumn(
        "is_fire_grenade",
        grenade_name_col.isin(["Molotov", "Incendiary Grenade", "Molotov/Incendiary"])
    ).withColumn(
        "expected_fire_pattern",
        when(
            col("is_fire_grenade") &
            (col("average_damage_interval_ticks").between(10, 20)),  # ~0.15-0.3s at 64-tick
            True
        ).otherwise(False)
    )


def get_grenade_damage_summary(df: DataFrame) -> DataFrame:
    """
    Generate summary statistics for grenade damage patterns.

    Args:
        df: DataFrame with enhanced grenade events

    Returns:
        DataFrame with summary statistics
    """
    return df.groupBy("grenade_type", "match_id").agg(
        _count("*").alias("total_grenades"),
        _sum("damage_count").alias("total_damage_events"),
        _avg("damage_count").alias("avg_damage_events_per_grenade"),
        _max("damage_count").alias("max_damage_events_single_grenade"),
        _sum("additional_health_damage").alias("total_health_damage"),
        _avg("additional_health_damage").alias("avg_health_damage_per_grenade"),
        _sum("additional_victims_count").alias("total_victims")
    ).withColumn(
        "damage_hit_rate",
        col("total_damage_events") / col("total_grenades")
    ).withColumn(
        "effectiveness_rating",
        when(
            col("avg_damage_events_per_grenade") == 0, "No Damage"
        ).when(
            col("avg_damage_events_per_grenade") <= 1, "Low Effectiveness"
        ).when(
            col("avg_damage_events_per_grenade") <= 3, "Medium Effectiveness"
        ).when(
            col("avg_damage_events_per_grenade") <= 6, "High Effectiveness"
        ).otherwise("Very High Effectiveness")
    )


def analyze_grenade_trajectories(df: DataFrame) -> DataFrame:
    """
    Analyze grenade throwing patterns and trajectories.

    Args:
        df: DataFrame with grenade events including trajectory data

    Returns:
        DataFrame with trajectory analysis
    """
    return df.withColumn(
        "throw_distance",
        when(
            col("throw_position").isNotNull() & col("explode_position").isNotNull(),
            ((col("explode_position.x") - col("throw_position.x")) ** 2 +
             (col("explode_position.y") - col("throw_position.y")) ** 2) ** 0.5
        ).otherwise(0)
    )


def calculate_grenade_timing_patterns(df: DataFrame, match_metadata_df: DataFrame = None, tick_rate: int = 64) -> DataFrame:
    """
    Calculate grenade timing patterns in relation to round and bomb timing.

    Args:
        df: DataFrame with grenade events and timing data
        match_metadata_df: DataFrame with match metadata (optional, unused - kept for compatibility)
        tick_rate: Server tick rate for time conversion (default 64)

    Returns:
        DataFrame with round_time column added
    """
    # Add round time using common function (match_metadata_df parameter removed from add_round_time)
    return add_round_time(df, tick_rate)


def group_grenades_by_type_and_position(df: DataFrame) -> DataFrame:
    """
    Group grenades by type and position for pattern analysis.

    Args:
        df: DataFrame with grenade events

    Returns:
        DataFrame with position-based grenade grouping
    """
    return df.groupBy(
        "match_id", "round_num", "grenade_type"
    ).agg(
        _count("*").alias("grenade_count"),
        _count(when(col("caused_damage"), True)).alias("damage_causing_grenades"),
        _sum("total_health_damage").alias("total_type_damage"),
        _avg("throw_distance").alias("avg_throw_distance"),
        _max("throw_distance").alias("max_throw_distance"),
        _countDistinct("thrower_steam_id").alias("unique_throwers")
    ).withColumn(
        "damage_success_rate",
        when(col("grenade_count") > 0,
             col("damage_causing_grenades") / col("grenade_count")
        ).otherwise(0.0)
    )


def calculate_smoke_screen_effectiveness(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Calculate smoke screen effectiveness metrics.

    Args:
        df: DataFrame with smoke grenade events
        tick_rate: Server tick rate in ticks per second (default: 64 for CS2)

    Returns:
        DataFrame with smoke effectiveness analysis

    Note:
        Filters to smoke grenades where start_tick and end_tick are both populated (> 0).
        Fields are BIGINT (not nullable), so use > 0 checks instead of isNotNull().
    """
    return df.filter(
        (col("grenade_name") == "Smoke") &
        (col("start_tick") > 0) &
        (col("end_tick") > 0)
    ).groupBy(
        "match_id", "round_num", "thrower_steam_id"
    ).agg(
        _count("*").alias("completed_smokes"),
        _avg("round_time_seconds").alias("avg_smoke_time"),
        _avg((col("end_tick") - col("start_tick")) / lit(tick_rate)).alias("avg_smoke_duration_seconds"),
        _sum(col("end_tick") - col("start_tick")).alias("total_smoke_duration_ticks")
    ).withColumn(
        "total_smoke_duration_seconds",
        col("total_smoke_duration_ticks") / lit(tick_rate)
    )


def analyze_molotov_patterns(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Analyze molotov/incendiary grenade patterns and effectiveness.

    Args:
        df: DataFrame with molotov/incendiary events
        tick_rate: Server tick rate in ticks per second (default: 64 for CS2)

    Returns:
        DataFrame with molotov pattern analysis

    Note:
        Filters to completed fires where start_tick and end_tick are both populated (> 0).
        Analyzes fire duration to detect early extinguishment.
    """
    return df.filter(
        col("grenade_name").isin(["Molotov", "Incendiary"]) &
        (col("start_tick") > 0) &
        (col("end_tick") > 0)
    ).groupBy(
        "match_id", "round_num", "grenade_name", "thrower_steam_id"
    ).agg(
        _count("*").alias("fire_grenades_thrown"),
        _sum("total_health_damage").alias("total_fire_damage"),
        _sum("victims_count").alias("total_fire_victims"),
        _avg("total_health_damage").alias("avg_fire_damage"),
        _max("total_health_damage").alias("max_fire_damage"),
        _count(when(col("total_health_damage") > 40, True)).alias("high_damage_grenades"),
        # Duration analysis
        _avg((col("end_tick") - col("start_tick")) / lit(tick_rate)).alias("avg_fire_duration_seconds"),
        _min((col("end_tick") - col("start_tick")) / lit(tick_rate)).alias("min_fire_duration_seconds"),
        _max((col("end_tick") - col("start_tick")) / lit(tick_rate)).alias("max_fire_duration_seconds"),
        _count(when((col("end_tick") - col("start_tick")) / lit(tick_rate) < 5, True)).alias("early_extinguished_count")
    ).withColumn(
        "fire_effectiveness",
        when(col("fire_grenades_thrown") > 0,
             col("total_fire_victims") / col("fire_grenades_thrown")
        ).otherwise(0.0)
    ).withColumn(
        "early_extinguish_rate",
        when(col("fire_grenades_thrown") > 0,
             col("early_extinguished_count") / col("fire_grenades_thrown")
        ).otherwise(0.0)
    )


def analyze_decoy_effectiveness(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Analyze decoy grenade effectiveness.

    Decoys create fake gunfire sounds for ~15 seconds to confuse enemies.
    Effectiveness is measured by duration (early destruction indicates enemy awareness)
    and timing within the round.

    Args:
        df: DataFrame with decoy events
        tick_rate: Server tick rate in ticks per second (default: 64 for CS2)

    Returns:
        DataFrame with decoy effectiveness analysis

    Note:
        Filters to completed decoys where start_tick and end_tick are both populated (> 0).
    """
    grenade_name_col = col("grenade_name") if "grenade_name" in df.columns else col("grenade_type")
    return df.filter(
        (grenade_name_col == "Decoy") &
        (col("start_tick") > 0) &
        (col("end_tick") > 0)
    ).groupBy(
        "match_id", "round_num", "thrower_team", "thrower_steam_id"
    ).agg(
        _count("*").alias("decoys_thrown"),
        _avg((col("end_tick") - col("start_tick")) / lit(tick_rate)).alias("avg_decoy_duration_seconds"),
        _min((col("end_tick") - col("start_tick")) / lit(tick_rate)).alias("min_decoy_duration_seconds"),
        _max((col("end_tick") - col("start_tick")) / lit(tick_rate)).alias("max_decoy_duration_seconds"),
        _avg("round_time_seconds").alias("avg_decoy_timing"),
        _count(when((col("end_tick") - col("start_tick")) / lit(tick_rate) < 10, True)).alias("early_destroyed_count")
    ).withColumn(
        "early_destroyed_rate",
        when(col("decoys_thrown") > 0,
             col("early_destroyed_count") / col("decoys_thrown")
        ).otherwise(0.0)
    )


def calculate_flashbang_coordination(df: DataFrame) -> DataFrame:
    """
    Calculate flashbang coordination and team effectiveness.

    Args:
        df: DataFrame with flashbang events

    Returns:
        DataFrame with flashbang coordination analysis
    """
    grenade_name_col = col("grenade_name") if "grenade_name" in df.columns else col("grenade_type")
    return df.filter(grenade_name_col == "Flashbang").groupBy(
        "match_id", "round_num", "thrower_team"
    ).agg(
        _count("*").alias("total_flashes"),
        _countDistinct("thrower_steam_id").alias("flash_users"),
        _sum("victims_count").alias("total_players_flashed"),
        _avg("victims_count").alias("avg_players_flashed"),
        _count(when(col("victims_count") > 2, True)).alias("multi_flashes")
    ).withColumn(
        "flash_coordination_score",
        when(col("total_flashes") > 0,
             (col("flash_users") * col("avg_players_flashed")) / col("total_flashes")
        ).otherwise(0.0)
    )


def validate_grenade_events(df: DataFrame, tick_rate: int = 64) -> DataFrame:
    """
    Validate grenade events for logical consistency.

    Args:
        df: DataFrame with grenade events
        tick_rate: Server tick rate in ticks per second (default: 64 for CS2)

    Returns:
        DataFrame with validation flags

    Validation checks:
        - has_valid_grenade_type: Grenade type is recognized
        - has_valid_thrower: Thrower is identified
        - has_valid_timing: Explosion happens at or after throw
        - has_valid_trajectory: Trajectory has valid structure
        - has_valid_effect_duration: Effect starts at/after explosion and ends after start
        - has_realistic_effect_duration: Effect duration is within expected ranges per grenade type
    """
    return df.withColumn(
        "has_valid_grenade_type",
        col("grenade_name").isin(["HE", "Flash", "Smoke", "Molotov", "Incendiary", "Decoy"])
    ).withColumn(
        "has_valid_thrower",
        (col("thrower_steam_id").isNotNull()) & (col("thrower_steam_id") > 0)
    ).withColumn(
        "has_valid_timing",
        (col("tick") >= 0) &
        (col("explode_tick") > 0) &
        (col("explode_tick") >= col("tick"))
    ).withColumn(
        "has_valid_trajectory",
        col("trajectory").isNull() | (size(col("trajectory")) > 1)  # Valid if null or has multiple points
    ).withColumn(
        "has_valid_effect_duration",
        when(
            (col("start_tick") > 0) & (col("end_tick") > 0),
            (col("end_tick") > col("start_tick")) &
            (col("start_tick") >= col("explode_tick"))  # Effect starts at/after explosion
        ).otherwise(True)  # Valid if fields not populated (HE/Flash don't have effects)
    ).withColumn(
        "has_realistic_effect_duration",
        when(
            col("grenade_name") == "Smoke",
            when(
                (col("start_tick") > 0) & (col("end_tick") > 0),
                ((col("end_tick") - col("start_tick")) / lit(tick_rate)).between(10, 25)  # 10-25 seconds
            ).otherwise(True)
        ).when(
            col("grenade_name").isin(["Molotov", "Incendiary"]),
            when(
                (col("start_tick") > 0) & (col("end_tick") > 0),
                ((col("end_tick") - col("start_tick")) / lit(tick_rate)).between(3, 10)  # 3-10 seconds
            ).otherwise(True)
        ).when(
            col("grenade_name") == "Decoy",
            when(
                (col("start_tick") > 0) & (col("end_tick") > 0),
                ((col("end_tick") - col("start_tick")) / lit(tick_rate)).between(5, 20)  # 5-20 seconds
            ).otherwise(True)
        ).otherwise(True)  # HE and Flash don't have effect durations
    )


def create_grenade_summary(df: DataFrame) -> DataFrame:
    """
    Create comprehensive grenade summary per round and team.

    Args:
        df: DataFrame with grenade events

    Returns:
        DataFrame with grenade summary statistics
    """
    group_col = "grenade_name" if "grenade_name" in df.columns else "grenade_type"
    return df.groupBy("match_id", "round_num", "thrower_team", group_col).agg(
        _count("*").alias("grenade_count"),
        _sum("total_health_damage").alias("total_damage"),
        _sum("victims_count").alias("total_victims"),
        _avg("throw_distance").alias("avg_throw_distance"),
        _count(when(col("caused_damage"), True)).alias("successful_grenades"),
        _countDistinct("thrower_steam_id").alias("unique_users")
    ).withColumn(
        "success_rate",
        when(col("grenade_count") > 0,
             col("successful_grenades") / col("grenade_count")
        ).otherwise(0.0)
    ).withColumn(
        "damage_per_grenade",
        when(col("grenade_count") > 0,
             col("total_damage") / col("grenade_count")
        ).otherwise(0.0)
    )


def transform_grenade_events_silver(df: DataFrame, match_metadata_df: DataFrame = None, enable_quality_checks: bool = True, tick_rate: int = 64) -> DataFrame:
    """
    Complete transformation pipeline for grenade events from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates grenade event data with quality rules
    - Detects outliers in throw distances
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Args:
        df: Bronze layer DataFrame with raw grenade events
        match_metadata_df: DataFrame with match metadata (optional)
        enable_quality_checks: Enable data quality framework integration (default: True)
        tick_rate: Server tick rate in ticks per second (default: 64 for CS2)

    Returns:
        Transformed silver layer DataFrame with grenade event analytics

    New transformations added:
        - Flight timing (throw to explosion)
        - Effect duration (smoke/fire/decoy lifetime)
        - Enhanced validation with realistic duration ranges
    """

    if "grenade_type" not in df.columns and "grenade_type_id" in df.columns:
        df = df.withColumnRenamed("grenade_type_id", "grenade_type")

    # ============================================================================
    # DATA QUALITY: Step 1 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("GRENADE EVENTS - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality
        checker = DataQualityChecker("grenade_events")

        # Add custom validation rules
        # Check grenade_type (int code) since grenade_name is created by transform_grenade_type()
        checker.add_rule(QualityRule(
            "valid_grenade_type",
            col("grenade_type").isNotNull() & (col("grenade_type") >= 0),
            QualityLevel.ERROR,
            dimension=QualityDimension.VALIDITY,
            description="Grenade type code must be valid (non-null and non-negative)"
        ))
        checker.add_rule(QualityRule(
            "valid_thrower",
            col("thrower_steam_id").isNotNull() & (col("thrower_steam_id") > 0),
            QualityLevel.CRITICAL,
            dimension=QualityDimension.COMPLETENESS,
            description="Thrower must be identified"
        ))

        validation_result = checker.validate(df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")
        print(f"✓ Total Checks: {len(validation_result.rule_results)}")

    # Apply transformations
    # Step 1: Type and basic enrichment
    df = transform_grenade_type(df)

    # Step 2: Timing calculations (flight time and effect duration)
    df = add_flight_timing(df, tick_rate)
    df = add_effect_duration(df, tick_rate)

    # Step 3: Trajectory and position analysis
    df = analyze_grenade_trajectories(df)

    # Step 4: Round timing patterns
    df = calculate_grenade_timing_patterns(df, match_metadata_df)

    # Step 5: Enhanced validation with duration range checks
    df = validate_grenade_events(df, tick_rate)

    # ============================================================================
    # DATA QUALITY: Step 2 - Outlier Detection
    # ============================================================================
    if enable_quality_checks:
        # Detect outliers in throw distance
        outlier_filter = OutlierFilter(track_metrics=True)
        df_distance_check = outlier_filter.detect_outliers(df, "throw_distance", method="iqr", factor=2.5)

        stats_row = df_distance_check.agg(
            _count("*").alias("total_records"),
            _sum(when(col("throw_distance_is_outlier") == True, 1).otherwise(0)).alias("outlier_count")
        ).first()
        total_count = stats_row["total_records"]
        distance_outliers = stats_row["outlier_count"]
        distance_pct = (distance_outliers / total_count * 100) if total_count > 0 else 0

        print(f"\n✓ Throw Distance Outliers: {distance_outliers}/{total_count} ({distance_pct:.2f}%)")

        # Use the version with outlier flags
        df = df_distance_check

    # ============================================================================
    # DATA QUALITY: Step 3 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("grenade")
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
