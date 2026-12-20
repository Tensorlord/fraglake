"""
Data Cleaning Utilities for Silver Layer.

This module provides data cleaning operations including:
- Null handling and imputation
- String normalization and standardization
- Data type corrections
- Duplicate handling
- Value standardization

Usage:
    from cleaners import NullHandler, StringNormalizer

    # Handle nulls
    handler = NullHandler()
    clean_df = handler.fill_nulls(df, {"health": 0, "armor": 0})

    # Normalize strings
    normalizer = StringNormalizer()
    clean_df = normalizer.normalize_player_names(df)
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, trim, lower, upper, regexp_replace,
    coalesce, round as spark_round, isnan, isnull
)
from typing import Dict, List, Optional, Any
from dataclasses import dataclass


@dataclass
class CleaningResult:
    """Results from a cleaning operation."""
    operation: str
    records_affected: int
    total_records: int
    percentage_affected: float

    def summary(self) -> str:
        return f"{self.operation}: {self.records_affected}/{self.total_records} records affected ({self.percentage_affected:.2f}%)"


class NullHandler:
    """
    Handle missing values through various strategies.

    Strategies:
    - Fill with default values
    - Fill with computed values (mean, median, mode)
    - Forward fill (use previous value)
    - Backfill (use next value)
    - Remove records with nulls

    Example:
        handler = NullHandler()
        clean_df = handler.fill_nulls(df, {
            "health": 0,
            "armor": 0,
            "money": 800
        })
    """

    @staticmethod
    def fill_nulls(df: DataFrame, fill_values: Dict[str, Any]) -> DataFrame:
        """
        Fill null values with specified defaults.

        Args:
            df: Input DataFrame
            fill_values: Dictionary mapping column names to fill values

        Returns:
            DataFrame with nulls filled
        """
        return df.fillna(fill_values)

    @staticmethod
    def flag_nulls(df: DataFrame, columns: List[str], flag_column: str = "has_null") -> DataFrame:
        """
        Add a boolean flag column indicating if any of the specified columns contain null values.

        This is useful for data quality tracking - mark problematic rows without removing them.

        Args:
            df: Input DataFrame
            columns: List of column names to check for null values
            flag_column: Name of the boolean flag column to add (default: "has_null")

        Returns:
            DataFrame with added flag column

        Example:
            handler = NullHandler()
            df_with_flags = handler.flag_nulls(df, ["victim_steam_id", "killer_steam_id"], "has_null_player")
        """
        if not columns:
            return df.withColumn(flag_column, lit(False))

        # Build condition: check if ANY of the columns is null
        null_condition = col(columns[0]).isNull()
        for column in columns[1:]:
            null_condition = null_condition | col(column).isNull()

        return df.withColumn(flag_column, null_condition)

    @staticmethod
    def fill_with_mean(df: DataFrame, columns: List[str]) -> DataFrame:
        """
        Fill numeric columns with their mean value in SINGLE PASS.

        Performance Optimization:
        - Calculates all means in one aggregation
        - Follows Spark Best Practice #2: Single-Pass Aggregations

        Args:
            df: Input DataFrame
            columns: List of numeric columns to fill

        Returns:
            DataFrame with nulls filled by mean
        """
        from pyspark.sql.functions import mean as _mean

        if not columns:
            return df

        # Collect all statistics in single pass
        agg_exprs = [_mean(col(c)).alias(f"{c}_mean") for c in columns]
        stats = df.agg(*agg_exprs).first()

        # Apply fills
        for column in columns:
            mean_value = stats[f"{column}_mean"]
            if mean_value is not None:
                df = df.withColumn(column, coalesce(col(column), lit(mean_value)))

        return df

    @staticmethod
    def fill_with_median(df: DataFrame, columns: List[str]) -> DataFrame:
        """
        Fill numeric columns with their median value in SINGLE PASS.

        Performance Optimization:
        - Calculates all medians in one aggregation
        - Follows Spark Best Practice #2: Single-Pass Aggregations

        Args:
            df: Input DataFrame
            columns: List of numeric columns to fill

        Returns:
            DataFrame with nulls filled by median
        """
        from pyspark.sql.functions import percentile_approx

        if not columns:
            return df

        # Collect all statistics in single pass
        agg_exprs = [percentile_approx(c, 0.5).alias(f"{c}_median") for c in columns]
        stats = df.agg(*agg_exprs).first()

        # Apply fills
        for column in columns:
            median_value = stats[f"{column}_median"]
            if median_value is not None:
                df = df.withColumn(column, coalesce(col(column), lit(median_value)))

        return df

    @staticmethod
    def fill_with_statistics(df: DataFrame,
                            mean_columns: Optional[List[str]] = None,
                            median_columns: Optional[List[str]] = None) -> DataFrame:
        """
        Fill multiple columns with statistics (mean/median) in SINGLE PASS.

        Performance Optimization:
        - Most efficient way to fill multiple columns with different statistics
        - Collects all statistics in one aggregation
        - Follows Spark Best Practice #2: Single-Pass Aggregations

        Args:
            df: Input DataFrame
            mean_columns: Columns to fill with mean values
            median_columns: Columns to fill with median values

        Returns:
            DataFrame with nulls filled

        Example:
            >>> df = handler.fill_with_statistics(
            ...     df,
            ...     mean_columns=["distance", "damage"],
            ...     median_columns=["health", "armor"]
            ... )
        """
        from pyspark.sql.functions import mean as _mean, percentile_approx

        mean_columns = mean_columns or []
        median_columns = median_columns or []

        if not mean_columns and not median_columns:
            return df

        # Collect ALL statistics in single pass
        agg_exprs = []
        agg_exprs.extend([_mean(col(c)).alias(f"{c}_mean") for c in mean_columns])
        agg_exprs.extend([percentile_approx(c, 0.5).alias(f"{c}_median") for c in median_columns])

        stats = df.agg(*agg_exprs).first()

        # Apply mean fills
        for column in mean_columns:
            mean_value = stats[f"{column}_mean"]
            if mean_value is not None:
                df = df.withColumn(column, coalesce(col(column), lit(mean_value)))

        # Apply median fills
        for column in median_columns:
            median_value = stats[f"{column}_median"]
            if median_value is not None:
                df = df.withColumn(column, coalesce(col(column), lit(median_value)))

        return df

    @staticmethod
    def forward_fill(df: DataFrame, columns: List[str], partition_by: List[str], order_by: str) -> DataFrame:
        """
        Forward fill null values using the last valid value.

        Args:
            df: Input DataFrame
            columns: Columns to forward fill
            partition_by: Columns to partition by
            order_by: Column to order by

        Returns:
            DataFrame with forward filled values
        """
        from pyspark.sql.window import Window
        from pyspark.sql.functions import last

        window = Window.partitionBy(partition_by).orderBy(order_by).rowsBetween(Window.unboundedPreceding, 0)

        for column in columns:
            df = df.withColumn(
                column,
                last(column, ignorenulls=True).over(window)
            )

        return df

    @staticmethod
    def remove_nulls(df: DataFrame, columns: Optional[List[str]] = None, how: str = "any") -> DataFrame:
        """
        Remove records with null values.

        Args:
            df: Input DataFrame
            columns: Specific columns to check (None = all columns)
            how: 'any' to drop if any null, 'all' to drop if all nulls

        Returns:
            DataFrame with null records removed
        """
        return df.dropna(how=how, subset=columns)


class StringNormalizer:
    """
    Normalize and standardize string values.

    Operations:
    - Trim whitespace
    - Case normalization
    - Remove special characters
    - Standardize player names
    - Clean clan names

    Example:
        normalizer = StringNormalizer()
        clean_df = normalizer.normalize_player_names(df, ["killer_name", "victim_name"])
    """

    @staticmethod
    def trim_whitespace(df: DataFrame, columns: List[str]) -> DataFrame:
        """Trim leading/trailing whitespace from string columns."""
        for column in columns:
            df = df.withColumn(column, trim(col(column)))
        return df

    @staticmethod
    def to_lowercase(df: DataFrame, columns: List[str]) -> DataFrame:
        """Convert string columns to lowercase."""
        for column in columns:
            df = df.withColumn(column, lower(col(column)))
        return df

    @staticmethod
    def to_uppercase(df: DataFrame, columns: List[str]) -> DataFrame:
        """Convert string columns to uppercase."""
        for column in columns:
            df = df.withColumn(column, upper(col(column)))
        return df

    @staticmethod
    def remove_special_characters(df: DataFrame, columns: List[str], keep_pattern: str = "[^a-zA-Z0-9_ ]") -> DataFrame:
        """
        Remove special characters from string columns.

        Args:
            df: Input DataFrame
            columns: Columns to clean
            keep_pattern: Regex pattern for characters to REMOVE (default keeps alphanumeric, underscore, space)

        Returns:
            DataFrame with special characters removed
        """
        for column in columns:
            df = df.withColumn(column, regexp_replace(col(column), keep_pattern, ""))
        return df

    @staticmethod
    def normalize_player_names(df: DataFrame, columns: Optional[List[str]] = None) -> DataFrame:
        """
        Normalize player names (trim, remove special chars).

        Args:
            df: Input DataFrame
            columns: Player name columns (default: auto-detect *_name columns)

        Returns:
            DataFrame with normalized player names
        """
        if columns is None:
            columns = [c for c in df.columns if c.endswith("_name")]

        # Trim whitespace
        for column in columns:
            df = df.withColumn(column, trim(col(column)))

            # Replace multiple spaces with single space
            df = df.withColumn(column, regexp_replace(col(column), "\\s+", " "))

            # Remove leading/trailing special characters (but keep internal ones for clan tags)
            df = df.withColumn(column, regexp_replace(col(column), "^[^a-zA-Z0-9]+", ""))
            df = df.withColumn(column, regexp_replace(col(column), "[^a-zA-Z0-9]+$", ""))

        return df

    @staticmethod
    def standardize_team_names(df: DataFrame, team_column: str = "team") -> DataFrame:
        """
        Standardize team names to canonical values.

        Args:
            df: Input DataFrame
            team_column: Column containing team names

        Returns:
            DataFrame with standardized team names
        """
        # Map variations to canonical values
        df = df.withColumn(
            team_column,
            when(col(team_column).isin(["T", "t", "terrorist", "Terrorist", "TERRORIST"]), "T")
            .when(col(team_column).isin(["CT", "ct", "counter-terrorist", "CounterTerrorist", "COUNTER-TERRORIST"]), "CT")
            .when(col(team_column).isin(["SPEC", "spec", "spectator", "Spectator"]), "Spectator")
            .when(col(team_column).isin(["UNASSIGNED", "unassigned", "none", "None"]), "Unassigned")
            .otherwise(col(team_column))
        )

        return df


class NumericCleaner:
    """
    Clean and standardize numeric values.

    Operations:
    - Round to specified precision
    - Cap outliers to bounds
    - Replace negative values
    - Normalize to ranges

    Example:
        cleaner = NumericCleaner()
        clean_df = cleaner.cap_to_range(df, "health", 0, 100)
    """

    @staticmethod
    def round_values(df: DataFrame, columns: List[str], decimals: int = 2) -> DataFrame:
        """
        Round numeric columns to specified decimal places.

        Args:
            df: Input DataFrame
            columns: Columns to round
            decimals: Number of decimal places

        Returns:
            DataFrame with rounded values
        """
        for column in columns:
            df = df.withColumn(column, spark_round(col(column), decimals))
        return df

    @staticmethod
    def cap_to_range(df: DataFrame, column: str, min_value: float, max_value: float) -> DataFrame:
        """
        Cap values to a specified range.

        Args:
            df: Input DataFrame
            column: Column to cap
            min_value: Minimum allowed value
            max_value: Maximum allowed value

        Returns:
            DataFrame with capped values
        """
        df = df.withColumn(
            column,
            when(col(column) < min_value, lit(min_value))
            .when(col(column) > max_value, lit(max_value))
            .otherwise(col(column))
        )
        return df

    @staticmethod
    def cap_outliers(df: DataFrame, column: str, method: str = "iqr", factor: float = 1.5) -> DataFrame:
        """
        Cap outlier values to statistical bounds instead of removing them.

        Args:
            df: Input DataFrame
            column: Column to cap
            method: Detection method ("iqr" or "zscore")
            factor: IQR multiplier (for iqr) or z-score threshold (for zscore)

        Returns:
            DataFrame with outliers capped to bounds
        """
        from pyspark.sql.functions import percentile_approx, stddev, avg as _avg

        if method == "iqr":
            # Calculate IQR bounds
            quantiles = df.agg(
                percentile_approx(column, 0.25).alias("q1"),
                percentile_approx(column, 0.75).alias("q3")
            ).first()

            q1 = quantiles["q1"]
            q3 = quantiles["q3"]

            if q1 is None or q3 is None:
                return df  # No data to cap

            iqr = q3 - q1
            lower_bound = q1 - factor * iqr
            upper_bound = q3 + factor * iqr

        elif method == "zscore":
            # Calculate z-score bounds
            stats = df.agg(_avg(column).alias("mean"), stddev(column).alias("stddev")).first()
            mean = stats["mean"]
            std = stats["stddev"]

            if mean is None or std is None or std == 0:
                return df  # No data to cap

            lower_bound = mean - factor * std
            upper_bound = mean + factor * std

        else:
            raise ValueError(f"Unknown method: {method}. Use 'iqr' or 'zscore'")

        # Cap values to bounds
        return NumericCleaner.cap_to_range(df, column, lower_bound, upper_bound)

    @staticmethod
    def replace_negatives(df: DataFrame, columns: List[str], replacement: float = 0.0) -> DataFrame:
        """
        Replace negative values with a specified value.

        Args:
            df: Input DataFrame
            columns: Columns to process
            replacement: Value to use for negatives

        Returns:
            DataFrame with negatives replaced
        """
        for column in columns:
            df = df.withColumn(
                column,
                when(col(column) < 0, lit(replacement)).otherwise(col(column))
            )
        return df

    @staticmethod
    def normalize_to_range(df: DataFrame, column: str, new_min: float = 0.0, new_max: float = 1.0) -> DataFrame:
        """
        Normalize column to a new range using min-max normalization.

        Args:
            df: Input DataFrame
            column: Column to normalize
            new_min: New minimum value
            new_max: New maximum value

        Returns:
            DataFrame with normalized column
        """
        from pyspark.sql.functions import min as _min, max as _max

        stats = df.agg(_min(column).alias("min"), _max(column).alias("max")).first()
        old_min = stats["min"]
        old_max = stats["max"]

        if old_max == old_min:
            return df.withColumn(column, lit(new_min))

        # Formula: (x - old_min) / (old_max - old_min) * (new_max - new_min) + new_min
        df = df.withColumn(
            column,
            ((col(column) - lit(old_min)) / lit(old_max - old_min)) * lit(new_max - new_min) + lit(new_min)
        )

        return df


class DuplicateHandler:
    """
    Handle duplicate records.

    Strategies:
    - Remove exact duplicates
    - Remove duplicates based on key columns
    - Keep first/last occurrence
    - Aggregate duplicates

    Example:
        handler = DuplicateHandler()
        clean_df = handler.remove_duplicates(df, key_columns=["match_id", "tick", "player_steam_id"])
    """

    @staticmethod
    def remove_exact_duplicates(df: DataFrame) -> DataFrame:
        """Remove exact duplicate rows."""
        return df.dropDuplicates()

    @staticmethod
    def remove_duplicates(df: DataFrame, key_columns: List[str]) -> DataFrame:
        """
        Remove duplicates based on key columns (keeps first occurrence).

        Args:
            df: Input DataFrame
            key_columns: Columns that define uniqueness

        Returns:
            DataFrame with duplicates removed
        """
        return df.dropDuplicates(key_columns)

    @staticmethod
    def keep_latest_duplicate(df: DataFrame, key_columns: List[str], order_column: str) -> DataFrame:
        """
        Keep the latest occurrence of duplicates based on ordering column.

        Args:
            df: Input DataFrame
            key_columns: Columns that define uniqueness
            order_column: Column to order by (keeps max)

        Returns:
            DataFrame with only latest occurrences
        """
        from pyspark.sql.window import Window
        from pyspark.sql.functions import row_number

        window = Window.partitionBy(key_columns).orderBy(col(order_column).desc())

        return df.withColumn("_row_num", row_number().over(window)) \
                 .filter(col("_row_num") == 1) \
                 .drop("_row_num")

    @staticmethod
    def aggregate_duplicates(
        df: DataFrame,
        key_columns: List[str],
        agg_columns: Dict[str, str]
    ) -> DataFrame:
        """
        Aggregate duplicate records.

        Args:
            df: Input DataFrame
            key_columns: Columns that define uniqueness
            agg_columns: Dictionary of {column: agg_function} (e.g., {"damage": "sum", "count": "count"})

        Returns:
            Aggregated DataFrame
        """
        from pyspark.sql.functions import sum as _sum, count as _count, avg as _avg, max as _max, min as _min

        agg_map = {
            "sum": _sum,
            "count": _count,
            "avg": _avg,
            "max": _max,
            "min": _min
        }

        agg_exprs = []
        for column, func_name in agg_columns.items():
            if func_name in agg_map:
                agg_exprs.append(agg_map[func_name](column).alias(column))

        return df.groupBy(key_columns).agg(*agg_exprs)


class CompositeCleaner:
    """
    Composite cleaner that applies multiple cleaning operations in sequence.

    Example:
        cleaner = CompositeCleaner()
        cleaner.add(StringNormalizer.normalize_player_names, columns=["killer_name", "victim_name"])
        cleaner.add(NumericCleaner.cap_to_range, column="health", min_value=0, max_value=100)
        cleaner.add(NullHandler.fill_nulls, fill_values={"health": 0})
        clean_df = cleaner.apply(df)
    """

    def __init__(self):
        self.operations: List[tuple] = []

    def add(self, operation: callable, **kwargs) -> 'CompositeCleaner':
        """Add a cleaning operation with its arguments."""
        self.operations.append((operation, kwargs))
        return self

    def apply(self, df: DataFrame) -> DataFrame:
        """Apply all cleaning operations in sequence."""
        current_df = df

        for operation, kwargs in self.operations:
            current_df = operation(current_df, **kwargs)

        return current_df


# Pre-configured cleaners for common event types
class EventCleaners:
    """Pre-configured cleaners for specific event types."""

    @staticmethod
    def for_kill_events() -> CompositeCleaner:
        """Get cleaner for kill events."""
        return (
            CompositeCleaner()
            .add(StringNormalizer.normalize_player_names, columns=["killer_name", "victim_name", "assister_name"])
            .add(NumericCleaner.cap_to_range, column="distance", min_value=0, max_value=4096)
            .add(NumericCleaner.round_values, columns=["distance", "round_time"], decimals=2)
        )

    @staticmethod
    def for_damage_events() -> CompositeCleaner:
        """Get cleaner for damage events."""
        return (
            CompositeCleaner()
            .add(StringNormalizer.normalize_player_names, columns=["attacker_name", "victim_name"])
            .add(NumericCleaner.cap_to_range, column="health_remaining", min_value=0, max_value=100)
            .add(NumericCleaner.cap_to_range, column="armor_remaining", min_value=0, max_value=100)
            .add(NumericCleaner.replace_negatives, columns=["health_damage", "armor_damage"], replacement=0.0)
        )

    @staticmethod
    def for_player_states() -> CompositeCleaner:
        """Get cleaner for player states."""
        return (
            CompositeCleaner()
            .add(StringNormalizer.normalize_player_names, columns=["name"])
            .add(NumericCleaner.cap_to_range, column="health", min_value=0, max_value=100)
            .add(NumericCleaner.cap_to_range, column="armor", min_value=0, max_value=100)
            .add(NumericCleaner.cap_to_range, column="money", min_value=0, max_value=16000)
            .add(NumericCleaner.replace_negatives, columns=["equipment_value"], replacement=0.0)
        )

    @staticmethod
    def for_team_states() -> CompositeCleaner:
        """Get cleaner for team states."""
        return (
            CompositeCleaner()
            .add(StringNormalizer.standardize_team_names, team_column="team")
            .add(NumericCleaner.cap_to_range, column="alive_players", min_value=0, max_value=5)
            .add(NumericCleaner.replace_negatives, columns=["score", "money", "equipment_value"], replacement=0.0)
        )
