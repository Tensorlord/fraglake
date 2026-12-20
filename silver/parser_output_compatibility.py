"""
Parser output compatibility transformations for silver layer.

This module provides transformations to convert bronze layer data into a format
compatible with the current parser output schema. It includes:
- Weapon type ID to name mapping
- Field renaming for consistency
- Match ID normalization
- Boolean indicator calculations
- Team code to string conversions
- Hit group transformations

Usage:
    from silver_transformations.parser_output_compatibility import (
        transform_to_parser_output,
        transform_kills_to_parser_output,
        transform_damage_to_parser_output
    )

    # Transform all kill events
    kills_silver = transform_kills_to_parser_output(bronze_kills_df, spark)

    # Or use the complete pipeline
    all_events = transform_to_parser_output(bronze_events_dict, spark)
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, when, lit, coalesce, regexp_replace, create_map, broadcast
)
from pyspark.sql.types import StringType, BooleanType

from .enum_mappings import WEAPON_TYPE_MAP, TEAM_MAP, HIT_GROUP_MAP, EQUIPMENT_CLASS_MAP
from .clock_context import calculate_round_time_dynamic
from .kill_events import calculate_kill_classifications
from .damage_events import detect_team_damage, detect_world_damage


def transform_weapon_type_to_name(df: DataFrame) -> DataFrame:
    """
    Transform weapon_type (EquipmentElement ID) to human-readable weapon name.

    This creates a 'weapon' column from the weapon_type field using the
    EquipmentElement constants from demoinfocs-golang.

    Args:
        df: DataFrame with weapon_type column

    Returns:
        DataFrame with 'weapon' column added (human-readable weapon name)
    """
    # Create mapping expression from WEAPON_TYPE_MAP
    mapping_expr = create_map([lit(x) for x in sum(WEAPON_TYPE_MAP.items(), ())])

    return df.withColumn(
        "weapon",
        coalesce(
            col("weapon_string"),                    # Priority 1: Use existing string if available
            mapping_expr[col("weapon_type")],        # Priority 2: Map weapon_type ID to name
            lit("Unknown")                            # Default: Unknown
        )
    )


def transform_weapon_class_to_name(df: DataFrame) -> DataFrame:
    """
    Transform weapon_class (numeric) to human-readable weapon class name.

    Args:
        df: DataFrame with weapon_class column (numeric)

    Returns:
        DataFrame with weapon_class converted to string (e.g., 4 -> "Rifle")
    """
    mapping_expr = create_map([lit(x) for x in sum(EQUIPMENT_CLASS_MAP.items(), ())])

    return df.withColumn(
        "weapon_class",
        coalesce(
            mapping_expr[col("weapon_class")],
            lit("Unknown")
        )
    )


def transform_team_codes_to_strings(df: DataFrame) -> DataFrame:
    """
    Transform team codes (numeric) to string team names.

    Transforms both killer_team and victim_team (or attacker_team/victim_team)
    from numeric codes (2=T, 3=CT) to string values ("T", "CT").

    Args:
        df: DataFrame with team code columns (killer_team, victim_team, etc.)

    Returns:
        DataFrame with team codes converted to strings
    """
    mapping_expr = create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])

    # Handle different column name variations
    if "killer_team" in df.columns:
        df = df.withColumn(
            "killer_team",
            coalesce(
                mapping_expr[col("killer_team")],
                lit("Unknown")
            )
        )

    if "victim_team" in df.columns:
        df = df.withColumn(
            "victim_team",
            coalesce(
                mapping_expr[col("victim_team")],
                lit("Unknown")
            )
        )

    if "attacker_team" in df.columns:
        df = df.withColumn(
            "attacker_team",
            coalesce(
                mapping_expr[col("attacker_team")],
                lit("Unknown")
            )
        )

    if "player_team" in df.columns:
        df = df.withColumn(
            "player_team",
            coalesce(
                mapping_expr[col("player_team")],
                lit("Unknown")
            )
        )

    return df


def transform_hit_group_to_name(df: DataFrame) -> DataFrame:
    """
    Transform hit_group code to human-readable hit group name.

    Args:
        df: DataFrame with hit_group column (numeric/encoded)

    Returns:
        DataFrame with hit_group as human-readable string (e.g., "Chest", "Head")
    """
    mapping_expr = create_map([lit(x) for x in sum(HIT_GROUP_MAP.items(), ())])

    return df.withColumn(
        "hit_group",
        coalesce(
            mapping_expr[col("hit_group")],
            lit("Unknown")
        )
    )


def rename_fields_for_parser_output(df: DataFrame) -> DataFrame:
    """
    Rename fields to match parser output schema.

    Renames:
    - penetrated_objects -> penetration_count
    - no_scope -> is_noscope
    - through_smoke -> is_through_smoke

    Args:
        df: DataFrame with bronze schema field names

    Returns:
        DataFrame with renamed fields matching parser output
    """
    # Check and rename fields that exist
    if "penetrated_objects" in df.columns:
        df = df.withColumnRenamed("penetrated_objects", "penetration_count")

    if "no_scope" in df.columns:
        df = df.withColumnRenamed("no_scope", "is_noscope")

    if "through_smoke" in df.columns:
        df = df.withColumnRenamed("through_smoke", "is_through_smoke")

    return df


def normalize_match_id(df: DataFrame) -> DataFrame:
    """
    Remove timestamp suffix from match_id to match parser output format.

    Transforms: "2387345-heroic-vs-gamerlegion-m3-nuke (1)_20251103_204827"
    To:         "2387345-heroic-vs-gamerlegion-m3-nuke (1)"

    Args:
        df: DataFrame with match_id column containing timestamp suffix

    Returns:
        DataFrame with normalized match_id (timestamp removed)
    """
    return df.withColumn(
        "match_id",
        regexp_replace(col("match_id"), r"_\d{8}_\d{6}$", "")
    )


def add_round_time_field(df: DataFrame) -> DataFrame:
    """
    Calculate and add round_time field from ticks.

    Uses existing calculate_round_time_dynamic() but renames the output
    to match parser output schema (round_time instead of round_time_seconds).

    Args:
        df: DataFrame with tick, round_start_tick, and tick_rate columns

    Returns:
        DataFrame with round_time column added
    """
    # Calculate round time if fields exist
    if all(field in df.columns for field in ["tick", "round_start_tick", "tick_rate"]):
        df = calculate_round_time_dynamic(df)

        # Rename to match parser output (round_time instead of round_time_seconds)
        if "round_time_seconds" in df.columns:
            df = df.withColumnRenamed("round_time_seconds", "round_time")

    return df


def drop_bronze_only_fields(df: DataFrame, keep_context: bool = True) -> DataFrame:
    """
    Drop fields that only exist in bronze layer, not in parser output.

    Optional fields to drop:
    - round_start_tick (bronze context field)
    - tick_rate (bronze context field)
    - bomb_plant_tick (bronze context field)
    - weapon_id (bronze has UniqueID, parser uses weapon_type)
    - weapon_string (redundant after creating 'weapon' field)
    - weapon_type (redundant after creating 'weapon' field)
    - assister_steam_id (parser output doesn't have this)
    - assister_name (parser output doesn't have this)

    Args:
        df: DataFrame with bronze schema
        keep_context: If True, keeps useful context fields like tick_rate.
                     Set to False for strict parser output compatibility.

    Returns:
        DataFrame with bronze-only fields dropped
    """
    fields_to_drop = []

    # Always drop these redundant fields after transformation
    if "weapon_id" in df.columns:
        fields_to_drop.append("weapon_id")
    if "weapon_string" in df.columns:
        fields_to_drop.append("weapon_string")
    if "weapon_type" in df.columns:
        fields_to_drop.append("weapon_type")

    # Optionally drop context fields for strict compatibility
    if not keep_context:
        if "round_start_tick" in df.columns:
            fields_to_drop.append("round_start_tick")
        if "tick_rate" in df.columns and "match_id" in df.columns:
            # Only drop tick_rate from events, not from metadata
            fields_to_drop.append("tick_rate")
        if "bomb_plant_tick" in df.columns:
            fields_to_drop.append("bomb_plant_tick")
        if "assister_steam_id" in df.columns:
            fields_to_drop.append("assister_steam_id")
        if "assister_name" in df.columns:
            fields_to_drop.append("assister_name")

    if fields_to_drop:
        df = df.drop(*fields_to_drop)

    return df


def transform_kills_to_parser_output(df: DataFrame, spark: SparkSession = None,
                                     keep_context: bool = True) -> DataFrame:
    """
    Complete transformation pipeline for kill events.

    Applies all necessary transformations to convert bronze kill events
    to parser output format:
    1. Calculate boolean indicators (is_wallbang, is_team_kill, etc.)
    2. Transform team codes to strings
    3. Transform weapon type to name
    4. Transform weapon class to name
    5. Rename fields for compatibility
    6. Add round_time field
    7. Normalize match_id
    8. Drop bronze-only fields

    Args:
        df: DataFrame with bronze kill events
        spark: SparkSession (optional, used for broadcast joins)
        keep_context: Keep useful context fields (default True)

    Returns:
        DataFrame with kill events in parser output format
    """
    # Step 1: Calculate kill classifications (boolean indicators)
    df = calculate_kill_classifications(df)

    # Step 2: Transform team codes to strings
    df = transform_team_codes_to_strings(df)

    # Step 3: Transform weapon type to name
    df = transform_weapon_type_to_name(df)

    # Step 4: Transform weapon class to name
    df = transform_weapon_class_to_name(df)

    # Step 5: Rename fields for compatibility
    df = rename_fields_for_parser_output(df)

    # Step 6: Add round_time field
    df = add_round_time_field(df)

    # Step 7: Normalize match_id
    df = normalize_match_id(df)

    # Step 8: Drop bronze-only fields
    df = drop_bronze_only_fields(df, keep_context=keep_context)

    return df


def transform_damage_to_parser_output(df: DataFrame, spark: SparkSession = None,
                                      keep_context: bool = True) -> DataFrame:
    """
    Complete transformation pipeline for damage events.

    Applies all necessary transformations to convert bronze damage events
    to parser output format:
    1. Detect team damage and fall damage (boolean indicators)
    2. Transform team codes to strings
    3. Transform weapon type to name
    4. Transform hit group to name
    5. Add round_time field
    6. Normalize match_id
    7. Drop bronze-only fields

    Args:
        df: DataFrame with bronze damage events
        spark: SparkSession (optional)
        keep_context: Keep useful context fields (default True)

    Returns:
        DataFrame with damage events in parser output format
    """
    # Step 1: Detect team damage and world/environment damage
    df = detect_team_damage(df)
    df = detect_world_damage(df)

    # Step 2: Transform team codes to strings
    df = transform_team_codes_to_strings(df)

    # Step 3: Transform weapon type to name
    df = transform_weapon_type_to_name(df)

    # Step 4: Transform hit group to name
    df = transform_hit_group_to_name(df)

    # Step 5: Add round_time field
    df = add_round_time_field(df)

    # Step 6: Normalize match_id
    df = normalize_match_id(df)

    # Step 7: Drop bronze-only fields
    df = drop_bronze_only_fields(df, keep_context=keep_context)

    return df


def transform_bomb_to_parser_output(df: DataFrame, spark: SparkSession = None,
                                    keep_context: bool = True) -> DataFrame:
    """
    Complete transformation pipeline for bomb events.

    Args:
        df: DataFrame with bronze bomb events
        spark: SparkSession (optional)
        keep_context: Keep useful context fields (default True)

    Returns:
        DataFrame with bomb events in parser output format
    """
    # Transform team codes to strings
    df = transform_team_codes_to_strings(df)

    # Add round_time field
    df = add_round_time_field(df)

    # Normalize match_id
    df = normalize_match_id(df)

    # Drop bronze-only fields
    df = drop_bronze_only_fields(df, keep_context=keep_context)

    return df


def transform_player_states_to_parser_output(df: DataFrame, spark: SparkSession = None,
                                             keep_context: bool = True) -> DataFrame:
    """
    Complete transformation pipeline for player state events.

    Args:
        df: DataFrame with bronze player state events
        spark: SparkSession (optional)
        keep_context: Keep useful context fields (default True)

    Returns:
        DataFrame with player states in parser output format
    """
    # Transform team to string (if numeric)
    if "team" in df.columns:
        # Check if team is numeric
        df = df.withColumn(
            "team",
            when(
                col("team").cast("int").isNotNull(),
                coalesce(
                    create_map([lit(x) for x in sum(TEAM_MAP.items(), ())])[col("team").cast("int")],
                    col("team")
                )
            ).otherwise(col("team"))
        )

    # Normalize match_id
    df = normalize_match_id(df)

    return df


def transform_to_parser_output(bronze_events: dict, spark: SparkSession,
                               keep_context: bool = True) -> dict:
    """
    Complete transformation pipeline for all event types.

    Takes a dictionary of bronze DataFrames and transforms each to parser output format.

    Args:
        bronze_events: Dictionary with keys like 'kills', 'damage', 'bomb', etc.
                      and values as bronze DataFrames
        spark: SparkSession
        keep_context: Keep useful context fields (default True)

    Returns:
        Dictionary with same keys but transformed DataFrames

    Example:
        bronze_data = {
            'kills': spark.read.json('bronze_output/kill_events.json'),
            'damage': spark.read.json('bronze_output/damage_events.json'),
            'bomb': spark.read.json('bronze_output/bomb_events.json'),
            'player_states': spark.read.json('bronze_output/player_states.json')
        }

        silver_data = transform_to_parser_output(bronze_data, spark)
    """
    silver_events = {}

    # Transform kill events
    if 'kills' in bronze_events or 'kill_events' in bronze_events:
        key = 'kills' if 'kills' in bronze_events else 'kill_events'
        silver_events['kills'] = transform_kills_to_parser_output(
            bronze_events[key], spark, keep_context
        )

    # Transform damage events
    if 'damage' in bronze_events or 'damage_events' in bronze_events:
        key = 'damage' if 'damage' in bronze_events else 'damage_events'
        silver_events['damage'] = transform_damage_to_parser_output(
            bronze_events[key], spark, keep_context
        )

    # Transform bomb events
    if 'bomb' in bronze_events or 'bomb_events' in bronze_events:
        key = 'bomb' if 'bomb' in bronze_events else 'bomb_events'
        silver_events['bomb'] = transform_bomb_to_parser_output(
            bronze_events[key], spark, keep_context
        )

    # Transform player states
    if 'player_states' in bronze_events:
        silver_events['player_states'] = transform_player_states_to_parser_output(
            bronze_events['player_states'], spark, keep_context
        )

    # For other event types, apply basic transformations
    for key, df in bronze_events.items():
        if key not in silver_events:
            # Apply basic transformations
            df = transform_team_codes_to_strings(df)
            df = add_round_time_field(df)
            df = normalize_match_id(df)
            df = drop_bronze_only_fields(df, keep_context)
            silver_events[key] = df

    return silver_events


def get_transformation_summary(bronze_df: DataFrame, silver_df: DataFrame) -> dict:
    """
    Generate a summary of transformations applied.

    Args:
        bronze_df: Original bronze DataFrame
        silver_df: Transformed silver DataFrame

    Returns:
        Dictionary with transformation metrics
    """
    bronze_cols = set(bronze_df.columns)
    silver_cols = set(silver_df.columns)

    return {
        "bronze_columns": len(bronze_cols),
        "silver_columns": len(silver_cols),
        "columns_added": list(silver_cols - bronze_cols),
        "columns_removed": list(bronze_cols - silver_cols),
        "columns_renamed": [
            ("penetrated_objects", "penetration_count"),
            ("no_scope", "is_noscope"),
            ("through_smoke", "is_through_smoke")
        ] if "penetration_count" in silver_cols else [],
        "bronze_row_count": bronze_df.count(),
        "silver_row_count": silver_df.count()
    }
