"""
Economy events transformation functions for silver layer.

These functions transform raw economy event data from the bronze layer,
including equipment class transformations and inventory analysis.

Bronze layer fields automatically passed through to silver:
- player_clan_name: Clan name of the player in the economy event from Team.ClanName()

This clan name field provides reliable team identification beyond team codes.

LEGACY: this Spark transform is outside maintenance (the active path is the DuckDB pipeline,
``silver/pipeline/duckdb_entity_pipelines.py``). Its ``item_value`` prices were switched anyway to the
same source as the DuckDB path (``silver/item_values.py`` -> ``cs_platform_common.weapon_prices``) so
the repository holds no second price table. The switch is not run-tested here (no Spark run).
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, coalesce, broadcast, create_map, size,
    sum as _sum, count as _count, avg as _avg, max as _max, min as _min,
    stddev as _stddev,
    explode, split, regexp_replace, map_keys, map_values, map_from_arrays,
    transform, expr, map_filter
)
from pyspark.sql.types import (
    IntegerType, LongType, DoubleType, StringType,
    ArrayType, MapType, StructType, StructField
)
from pyspark.sql.functions import udf

from .enum_mappings import EQUIPMENT_CLASS_MAP, TEAM_MAP, WEAPON_TYPE_MAP
from .item_values import item_value_by_id
from .data_quality_framework import (
    DataQualityChecker, QualityRule, QualityLevel, QualityDimension,
    OutlierFilter,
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


# ============================================================================
# SCHEMA DEFINITIONS
# ============================================================================

def get_economy_events_bronze_schema():
    """
    Get the explicit schema for economy events bronze layer.

    This schema ensures inventory_snapshot is read as MapType(StringType, LongType)
    instead of being inferred as a STRUCT with fixed fields.

    IMPORTANT NOTES:
    - match_id is NOT included here - it's a partition column added automatically by Spark
    - tick_rate is NOT in bronze - we use constant value (64) for calculations
    - Matches the bronze.cs_data.economy_events table schema exactly

    Returns:
        StructType schema for economy events bronze layer data columns only
    """
    return StructType([
        StructField("tick", LongType(), True),
        StructField("round_num", LongType(), True),
        StructField("game_time", DoubleType(), True),
        StructField("round_start_tick", LongType(), True),
        StructField("player_steam_id", LongType(), True),
        StructField("player_name", StringType(), True),
        StructField("player_team", LongType(), True),  # Will become player_team_id
        StructField("player_clan_name", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("item_type", LongType(), True),
        StructField("item_class", LongType(), True),
        # IMPORTANT: inventory_snapshot as MAP not STRUCT
        StructField("inventory_snapshot", MapType(StringType(), LongType()), True),
    ])


# ============================================================================
# DATA QUALITY FILTERS
# ============================================================================

# Equipment type IDs for filtering (from enum_mappings.py WEAPON_TYPE_MAP)
KNIFE_ID = 405
C4_ID = 404
GLOCK_18_ID = 2
P2000_ID = 1
USP_S_ID = 9

# Starting pistols that spawn with players
STARTING_PISTOL_IDS = [GLOCK_18_ID, P2000_ID, USP_S_ID]


def filter_invalid_rounds(df: DataFrame) -> DataFrame:
    """
    Filter out records from invalid rounds (round_num = 0).

    Round 0 represents warmup, pre-game, or invalid round data.

    Args:
        df: DataFrame with round_num column

    Returns:
        DataFrame with round_num = 0 records removed
    """
    return df.filter(col("round_num") != 0)


def filter_knife_pickups(df: DataFrame) -> DataFrame:
    """
    Filter out knife pickup events from economy data.

    Knife pickups are noise - players spawn with knives and can't drop them
    (except in weapon_expert mode which is not competitive).

    Args:
        df: DataFrame with event_type and item_type columns

    Returns:
        DataFrame with knife pickup events removed
    """
    # Use item_type if available, otherwise use weapon_type
    item_type_col = col("item_type") if "item_type" in df.columns else col("weapon_type")
    
    return df.filter(
        ~((col("event_type") == "pickup") & (item_type_col == KNIFE_ID))
    )


def filter_c4_pickups_drops(df: DataFrame) -> DataFrame:
    """
    Filter out C4 pickup and drop events from economy data.

    C4 is automatically given to a random T at round start and isn't purchased.
    Pickups/drops are not meaningful economy events (only bomb plant/defuse events matter).

    Args:
        df: DataFrame with event_type and item_type columns

    Returns:
        DataFrame with C4 pickup/drop events removed
    """
    # Use item_type if available, otherwise use weapon_type
    item_type_col = col("item_type") if "item_type" in df.columns else col("weapon_type")
    
    return df.filter(
        ~(
            ((col("event_type") == "pickup") | (col("event_type") == "drop")) &
            (item_type_col == C4_ID)
        )
    )


def filter_starting_pistol_pickups(df: DataFrame, round_time_seconds: int = 130, tick_rate: int = 64) -> DataFrame:
    """
    Filter out starting pistol pickups during freeze time/early round.

    Players spawn with Glock-18 (T) or P2000/USP-S (CT). Pickups of these
    weapons in the first 130 seconds are just players picking up their spawn weapons,
    not meaningful economy events.

    IMPROVED: Added explicit error handling - fails loudly instead of silently returning unfiltered data.

    Args:
        df: DataFrame with event_type, item_type, and timing columns
        round_time_seconds: Time threshold in seconds (default: 130)
        tick_rate: Tick rate for time calculations (default: 64)

    Returns:
        DataFrame with early starting pistol pickups removed

    Raises:
        ValueError: If required columns are missing
    """
    # Validate required columns for filtering
    # Use item_type if available, otherwise use weapon_type
    item_type_col_name = "item_type" if "item_type" in df.columns else "weapon_type"
    required_cols = ["event_type", item_type_col_name]
    missing_cols = [c for c in required_cols if c not in df.columns]

    if missing_cols:
        raise ValueError(f"Missing required columns for starting pistol filter: {missing_cols}")

    # Calculate round_time if not present, or validate timing columns exist
    if "round_time" not in df.columns:
        timing_cols = ["tick", "round_start_tick"]
        missing_timing = [c for c in timing_cols if c not in df.columns]

        if missing_timing:
            raise ValueError(
                f"Cannot calculate round_time. Missing columns: {missing_timing}. "
                f"Need either 'round_time' or all of ['tick', 'round_start_tick']"
            )
            
        df = df.withColumn(
            "round_time",
            (col("tick") - col("round_start_tick")) / lit(tick_rate)
        )

    # Use item_type if available, otherwise use weapon_type
    item_type_col = col("item_type") if "item_type" in df.columns else col("weapon_type")

    return df.filter(
        ~(
            (col("event_type") == "pickup") &
            (item_type_col.isin(STARTING_PISTOL_IDS)) &
            (col("round_time") < round_time_seconds)
        )
    )


def filter_economy_noise(df: DataFrame, round_time_threshold: int = 130, tick_rate: int = 64) -> DataFrame:
    """
    Apply all economy-related filters in one pass.

    Removes:
    - Round 0 events (warmup/invalid rounds)
    - Knife pickups
    - C4 pickups and drops
    - Starting pistol pickups before threshold

    Args:
        df: DataFrame with economy events
        round_time_threshold: Time threshold for starting pistol filter (default: 130)
        tick_rate: Demo tick rate for time calculations (default: 64)

    Returns:
        Filtered DataFrame
    """
    df = filter_invalid_rounds(df)
    df = filter_knife_pickups(df)
    df = filter_c4_pickups_drops(df)
    df = filter_starting_pistol_pickups(df, round_time_threshold, tick_rate)
    return df


# ============================================================================
# ECONOMY EVENT TRANSFORMATIONS
# ============================================================================


def transform_player_team(df: DataFrame) -> DataFrame:
    """
    Transform player_team integer to player_team_id and player_team string.

    DEPRECATED: Use transform_team_column() from common.py instead.
    This wrapper is kept for backward compatibility.

    Args:
        df: DataFrame with player_team column (integer: 0=Unassigned, 1=Spectator, 2=T, 3=CT)

    Returns:
        DataFrame with player_team renamed to player_team_id and new player_team column (string)
    """
    from .common import transform_team_column

    if "player_team" in df.columns:
        return transform_team_column(df, team_column="player_team")

    if "player_team_id" in df.columns:
        team_mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])
        return df.withColumn(
            "player_team",
            coalesce(team_mapping_expr[col("player_team_id")], lit("Unknown"))
        )

    return df


def transform_item_class(df: DataFrame) -> DataFrame:
    """
    Transform item class enum to category name.

    Args:
        df: DataFrame with item_class column (integer equipment class code)

    Returns:
        DataFrame with item_class_name column added
    """
    # Create mapping expression
    mapping_expr = create_map([lit(x) for x in sum(EQUIPMENT_CLASS_MAP.items(), ())])

    return df.withColumn(
        "item_class_name",
        coalesce(
            mapping_expr[col("item_class")],
            lit("Unknown")
        )
    )


def transform_item_type_to_name(df: DataFrame) -> DataFrame:
    """
    Transform item_type integer to item_name string.

    Args:
        df: DataFrame with item_type column (integer weapon/equipment ID)

    Returns:
        DataFrame with item_name column added
    """
    # Create mapping expression for weapon/item names
    weapon_mapping_expr = create_map([lit(x) for x in sum(WEAPON_TYPE_MAP.items(), ())])

    # Use item_type if available, otherwise use weapon_type
    item_type_col = col("item_type") if "item_type" in df.columns else col("weapon_type")

    return df.withColumn(
        "item_name",
        coalesce(
            weapon_mapping_expr[item_type_col],
            lit("Unknown")
        )
    )


def transform_inventory_snapshot_to_names(df: DataFrame, input_col: str, output_col: str) -> DataFrame:
    """
    Transform inventory_snapshot MAP keys from item_type IDs to item names, removing knife (405).
    Does NOT drop the input column - keeps both original and transformed.

    Converts inventory_snapshot from:
        {"2": 1, "405": 1} (item IDs)
    To:
        {"Glock-18": 1} (item names, without knife)

    Args:
        df: DataFrame with inventory_snapshot column (MapType(StringType, LongType))
        input_col: Name of input column with item ID MAP
        output_col: Name for output column with item name MAP

    Returns:
        DataFrame with both input and output columns
    """
    from pyspark.sql.functions import map_from_arrays, map_keys, map_values, transform as spark_transform

    # Build mapping literal for all items except knife
    mapping_items = []
    for item_id, item_name in sorted(WEAPON_TYPE_MAP.items()):
        if item_id != 405:  # Skip knife
            mapping_items.append((lit(str(item_id)), lit(item_name)))

    # Create map for ID to name lookup
    id_to_name_map = create_map([lit(x) for x in sum(mapping_items, ())])

    # Transform the MAP using SQL expr (more reliable for map transformations)
    transform_expr_parts = []
    for item_id, item_name in sorted(WEAPON_TYPE_MAP.items()):
        if item_id != 405:  # Skip knife
            escaped_name = item_name.replace("'", "''")  # Escape single quotes for SQL
            transform_expr_parts.append(f"WHEN cast(k as int) = {item_id} THEN '{escaped_name}'")

    case_when_expr = " ".join(transform_expr_parts)

    # Use selectExpr with explicit case statement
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


def transform_equipment_class_broadcast(df: DataFrame, spark) -> DataFrame:
    """
    Transform equipment class codes using broadcast join for efficiency.

    Args:
        df: DataFrame with equipment_class_code column
        spark: SparkSession

    Returns:
        DataFrame with equipment_class column added via broadcast join
    """
    class_lookup = create_equipment_class_lookup(spark)

    return df.join(
        broadcast(class_lookup),
        on="equipment_class_code",
        how="left"
    ).withColumn(
        "equipment_class",
        coalesce(col("equipment_class"), lit("Unknown"))
    )


def parse_inventory_snapshot(df: DataFrame) -> DataFrame:
    """
    Parse inventory snapshot JSON/structured data into individual items.

    Args:
        df: DataFrame with inventory_snapshot column (JSON or struct)

    Returns:
        DataFrame with exploded inventory items
    """
    # Handle different input formats
    df_parsed = df.withColumn(
        "inventory_clean",
        when(col("inventory_snapshot").isNotNull(),
             regexp_replace(col("inventory_snapshot"), r"[{}\"]", ""))
        .otherwise(lit(""))
    )

    # Split into individual item entries
    return df_parsed.withColumn(
        "inventory_items",
        split(col("inventory_clean"), ",")
    ).withColumn(
        "inventory_count",
        size(col("inventory_items"))
    )


def calculate_item_value(df: DataFrame, price_map: dict) -> DataFrame:
    """
    Calculate item value based on item type.

    Args:
        df: DataFrame with item_type column
        price_map: Dictionary mapping item type IDs or names to prices

    Returns:
        DataFrame with item_value column
    """
    # Create price mapping expression from price_map
    from pyspark.sql.functions import create_map, lit, coalesce

    price_mapping_expr = create_map([lit(x) for x in sum(price_map.items(), ())])

    # Use item_type if available, otherwise use weapon_type
    item_type_col = col("item_type") if "item_type" in df.columns else col("weapon_type")

    return df.withColumn(
        "item_value",
        coalesce(price_mapping_expr[item_type_col], lit(0))
    )


def analyze_economy_transitions(df: DataFrame) -> DataFrame:
    """
    Analyze economy transitions between rounds and player actions.

    Args:
        df: DataFrame with economy events

    Returns:
        DataFrame with economy transition analysis
    """
    from pyspark.sql.window import Window
    from pyspark.sql.functions import lag, lead

    # Window for ordering events by player and time
    window_spec = Window.partitionBy("match_id", "player_steam_id", "round_num").orderBy("tick")

    return df.withColumn(
        "previous_inventory_value",
        lag("inventory_value").over(window_spec)
    ).withColumn(
        "inventory_change",
        coalesce(col("inventory_value"), lit(0)) - coalesce(col("previous_inventory_value"), lit(0))
    ).withColumn(
        "is_major_purchase",
        when(col("inventory_change") <= -1000, True).otherwise(False)
    ).withColumn(
        "is_force_buy",
        when(
            (col("inventory_change") <= -2000) &
            (col("round_time_seconds") <= 20),  # Early round purchases
            True
        ).otherwise(False)
    )


def calculate_economy_efficiency(df: DataFrame) -> DataFrame:
    """
    Calculate economy efficiency metrics for players.

    Args:
        df: DataFrame with economy and performance data

    Returns:
        DataFrame with economy efficiency metrics
    """
    return df.groupBy("match_id", "player_steam_id", "round_num").agg(
        _sum("inventory_value").alias("total_investment"),
        _avg("inventory_value").alias("avg_inventory_value"),
        _max("inventory_value").alias("max_inventory_value"),
        _min("inventory_value").alias("min_inventory_value"),
        _count(when(col("event_type") == "pickup", True)).alias("items_picked_up"),
        _count(when(col("event_type") == "drop", True)).alias("items_dropped"),
        _count(when(col("event_type") == "equip", True)).alias("items_equipped")
    ).withColumn(
        "investment_efficiency",
        when(col("total_investment") > 0,
             col("items_picked_up") / col("total_investment")
        ).otherwise(0.0)
    )


def classify_buy_rounds(df: DataFrame) -> DataFrame:
    """
    Classify rounds based on economic patterns (buy, eco, force, semi-buy).

    Args:
        df: DataFrame with team economy data

    Returns:
        DataFrame with round buy type classifications
    """
    return df.withColumn(
        "round_economy_type",
        when(
            (col("team_total_value") >= 35000),  # Full buy
            "Full Buy"
        ).when(
            (col("team_total_value") >= 20000) & (col("team_total_value") < 35000),  # Semi-buy
            "Semi Buy"
        ).when(
            (col("team_total_value") >= 10000) & (col("team_total_value") < 20000),  # Force buy
            "Force Buy"
        ).otherwise("Eco Round")
    ).withColumn(
        "is_economic_advantage",
        when(
            col("team_total_value") > lit(1.5 * col("enemy_team_total_value")),
            True
        ).otherwise(False)
    )


def calculate_weapon_utilization(df: DataFrame) -> DataFrame:
    """
    Calculate weapon utilization rates from equipment data.

    Args:
        df: DataFrame with equipment usage data

    Returns:
        DataFrame with weapon utilization metrics
    """
    return df.groupBy("match_id", "weapon_name", "equipment_class").agg(
        _count("*").alias("usage_count"),
        _count(when(col("event_type") == "pickup", True)).alias("pickup_count"),
        _count(when(col("event_type") == "drop", True)).alias("drop_count"),
        _count(when(col("event_type") == "equip", True)).alias("equip_count")
    ).withColumn(
        "utilization_rate",
        when(col("pickup_count") > 0,
             col("equip_count") / col("pickup_count")
        ).otherwise(0.0)
    ).withColumn(
        "retention_rate",
        when(col("equip_count") > 0,
             1 - (col("drop_count") / col("equip_count"))
        ).otherwise(1.0)
    )


def analyze_grenade_economy(df: DataFrame) -> DataFrame:
    """
    Analyze grenade economy patterns and effectiveness.

    Args:
        df: DataFrame with grenade equipment data

    Returns:
        DataFrame with grenade economy analysis
    """
    return df.filter(col("equipment_class") == "Grenade").groupBy(
        "match_id", "round_num", "player_steam_id", "grenade_type"
    ).agg(
        _count("*").alias("grenade_count"),
        _sum("grenade_price").alias("total_grenade_cost"),
        _avg("grenade_price").alias("avg_grenade_price")
    ).withColumn(
        "grenade_investment_ratio",
        col("total_grenade_cost") / 1600  # Full buy cost reference
    )


def calculate_team_economy_synergy(df: DataFrame) -> DataFrame:
    """
    Calculate team economy synergy and coordination metrics.

    Args:
        df: DataFrame with team economy data

    Returns:
        DataFrame with team economy synergy metrics
    """
    return df.groupBy("match_id", "round_num", "team").agg(
        _sum("inventory_value").alias("team_total_value"),
        _avg("inventory_value").alias("team_avg_value"),
        _count("*").alias("team_players"),
        _stddev("inventory_value").alias("value_variance")  # Economic equality
    ).withColumn(
        "economic_equality",
        when(col("value_variance").isNotNull(),
             1 / (1 + col("value_variance"))  # Lower variance = higher equality
        ).otherwise(1.0)
    ).withColumn(
        "coordination_score",
        when(col("team_avg_value") > 0,
             col("economic_equality") * (col("team_total_value") / (col("team_players") * 4000))
        ).otherwise(0.0)
    )


def predict_economy_outcomes(df: DataFrame) -> DataFrame:
    """
    Predict round outcomes based on economy patterns.

    Args:
        df: DataFrame with economy and round outcome data

    Returns:
        DataFrame with economy-based outcome predictions
    """
    return df.withColumn(
        "economy_advantage_score",
        when(col("team_total_value") > 0,
             col("team_total_value") / (col("team_total_value") + col("enemy_total_value"))
        ).otherwise(0.5)
    ).withColumn(
        "predicted_win_probability",
        when(
            (col("economy_advantage_score") >= 0.6) &
            (col("round_economy_type") == "Full Buy"),
            0.8
        ).when(
            (col("economy_advantage_score") >= 0.6),
            0.7
        ).when(
            (col("economy_advantage_score") <= 0.4) &
            (col("round_economy_type") == "Eco Round"),
            0.2
        ).when(
            col("economy_advantage_score") <= 0.4,
            0.3
        ).otherwise(0.5)
    )


# ============================================================================
# COMPLETE ECONOMY EVENTS TRANSFORMATION PIPELINE
# ============================================================================

def transform_economy_events_silver(bronze_df: DataFrame, enable_quality_checks: bool = True, tick_rate: int = 64) -> DataFrame:
    """
    Complete transformation pipeline for economy events from bronze to silver layer.

    Integrated with Data Quality Framework:
    - Validates economy data with custom quality rules
    - Collects comprehensive quality metrics
    - Generates quality reports for monitoring

    Applies all required transformations according to schema requirements:
    - Filters out invalid data (warmup rounds, knife pickups, starting pistol pickups)
    - Transforms player_team integer to player_team_id + player_team string
    - Transforms item_class to item_class_name
    - Transforms item_type to item_name (handles both item_type and weapon_type column names)
    - Calculates item_value based on weapon prices
    - Calculates round_time from tick data
    - Removes tick_rate field
    - Adds validation flags

    Args:
        bronze_df: Raw economy events DataFrame from bronze layer
        enable_quality_checks: Enable data quality framework integration (default: True)
        tick_rate: Demo tick rate for time calculations (default: 64, use 128 for high-tick demos)

    Returns:
        Transformed silver layer DataFrame
    """

    # ============================================================================
    # DATA QUALITY: Step 0 - Initial Validation
    # ============================================================================
    if enable_quality_checks:
        print("=" * 80)
        print("ECONOMY EVENTS - Data Quality Framework Integration")
        print("=" * 80)

        # Validate input data quality with custom rules for economy
        checker = DataQualityChecker("economy_events")

        # Add custom economy-specific validation rules
        # Check for either item_type or weapon_type column
        item_type_col = col("item_type") if "item_type" in bronze_df.columns else col("weapon_type")
        checker.add_rule(QualityRule(
            "valid_item_value",
            item_type_col.isNotNull(),
            QualityLevel.CRITICAL,
            dimension=QualityDimension.COMPLETENESS,
            description="Item type must be present"
        ))

        validation_result = checker.validate(bronze_df)
        print(f"\n✓ Initial Quality Score: {validation_result.quality_score:.2f}%")
        print(f"✓ Validation Status: {'PASSED' if validation_result.passed else 'FAILED'}")

    # Step 1: Apply data quality filters
    df = filter_economy_noise(bronze_df, round_time_threshold=130, tick_rate=tick_rate)

    # Step 2: Transform player_team to player_team_id and player_team string
    df = transform_player_team(df)

    # Step 3: Handle column name inconsistencies for item type
    if "item_type" not in df.columns and "item_type_id" in df.columns:
        df = df.withColumnRenamed("item_type_id", "item_type")

    # Rename weapon_type to item_type if needed
    if "weapon_type" in df.columns and "item_type" not in df.columns:
        df = df.withColumnRenamed("weapon_type", "item_type")
    df = transform_item_type_to_name(df)

    # Step 4: Transform item_class to item_class_name
    df = transform_item_class(df)

    # Step 4.5: Transform inventory_snapshot MAP (remove knife from both _id and mapped versions)
    if "inventory_snapshot" in df.columns:
        # Step 1: Remove knife from original column
        df = remove_knife_from_inventory_map(df, "inventory_snapshot")

        # Step 2: Rename original to _id suffix (now without knife)
        df = df.withColumnRenamed("inventory_snapshot", "inventory_snapshot_id")

        # Step 3: Create new column with item names (knife already removed)
        df = transform_inventory_snapshot_to_names(df, "inventory_snapshot_id", "inventory_snapshot")

        print("✓ Transformed inventory_snapshot (knife removed from both _id and mapped versions)")

    # Step 5: Calculate round time if not already present
    if "round_time" not in df.columns:
        # Use the tick_rate parameter for time calculations
        df = df.withColumn(
            "round_time",
            (col("tick") - col("round_start_tick")) / lit(tick_rate)
        )

    # Step 6: Calculate item_value based on weapon prices
    # The prices are not kept here: item_value_by_id() reads the one verified table
    # (cs_platform_common.weapon_prices) through the WEAPON_TYPE_MAP names, with 0 for items that
    # have no buy price (silver/item_values.py). Same rule as the DuckDB pipeline.
    weapon_price_map = item_value_by_id()

    df = calculate_item_value(df, weapon_price_map)

    # Step 7: Calculate inventory size from MAP
    # inventory_snapshot is MapType(StringType, LongType) where keys are item_type IDs
    from pyspark.sql.functions import size as map_size

    df = df.withColumn(
        "inventory_size",
        when(col("inventory_snapshot").isNotNull(),
             map_size(col("inventory_snapshot"))
        ).otherwise(lit(0))
    )


    # ============================================================================
    # DATA QUALITY: Step 10 - Metrics Collection
    # ============================================================================
    if enable_quality_checks:
        # Collect comprehensive quality metrics
        metrics_collector = MetricsCollector("economy")
        metrics = metrics_collector.collect_metrics(df)

        print(f"\n✓ Quality Metrics Collected:")
        print(f"  - Total Rows: {metrics.total_records}")
        print(f"  - Columns: {metrics.total_columns}")
        print(f"  - Completeness: {metrics.overall_completeness:.2f}%")
        # Handle potential None values in null_count
        total_nulls = sum(m.null_count for m in metrics.column_metrics if m.null_count is not None)
        print(f"  - Null Values: {total_nulls}")

        # Detect outliers in equipment values for reporting (don't remove)
        outlier_filter = OutlierFilter(track_metrics=True)
        df_analyzed = outlier_filter.detect_outliers(df, "item_value", method="iqr")

        stats_row = df_analyzed.agg(
            _count("*").alias("total_records"),
            _sum(when(col("item_value_is_outlier") == True, 1).otherwise(0)).alias("outlier_count")
        ).first()
        total_count = stats_row["total_records"]
        outlier_count = stats_row["outlier_count"]
        outlier_pct = (outlier_count / total_count * 100) if total_count > 0 else 0

        print(f"\n✓ Item Value Outliers Detected: {outlier_count}/{total_count} ({outlier_pct:.2f}%)")

    # ============================================================================
    # DATA QUALITY: Step 11 - Quality Report Generation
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
