"""
Advanced Filtering Module for Silver Layer.

This module provides sophisticated filtering capabilities including:
- Statistical outlier detection and removal
- Business rule filters
- Temporal anomaly detection
- Position-based filtering
- Cross-event validation filters

Usage:
    from filters import OutlierFilter, BusinessRuleFilter

    # Remove outliers
    outlier_filter = OutlierFilter()
    clean_df = outlier_filter.remove_outliers(df, "distance", method="iqr")

    # Apply business rules
    rule_filter = BusinessRuleFilter.for_kill_events()
    valid_df = rule_filter.apply(df)
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, avg as _avg, stddev, percentile_approx,
    count, abs as _abs
)
from pyspark.sql.window import Window
from typing import List, Optional, Dict, Tuple
from dataclasses import dataclass


@dataclass
class FilterResult:
    """Results from applying a filter."""
    input_count: int
    output_count: int
    filtered_count: int
    filter_rate: float
    filter_name: str

    def summary(self) -> str:
        """Generate summary string."""
        return (
            f"{self.filter_name}: "
            f"Filtered {self.filtered_count}/{self.input_count} records "
            f"({self.filter_rate:.2f}%)"
        )


class OutlierFilter:
    """
    Statistical outlier detection and filtering.

    Methods:
        - Z-score: Removes values beyond threshold standard deviations from mean
        - IQR: Removes values beyond 1.5*IQR from Q1/Q3
        - Percentile: Removes values below/above specified percentiles
        - Modified Z-score: Uses median absolute deviation (MAD) - robust to outliers

    Performance Notes:
        - Set track_metrics=False to avoid unnecessary count() operations
        - Follows Spark Best Practice #4: Avoid Unnecessary count()

    Example:
        # With metrics tracking (default)
        filter = OutlierFilter(track_metrics=True)
        clean_df = filter.remove_outliers(df, "distance", method="iqr")
        result = filter.get_last_result()
        print(result.summary())

        # Fast mode without metrics (2x faster)
        filter = OutlierFilter(track_metrics=False)
        clean_df = filter.remove_outliers(df, "distance", method="iqr")
    """

    def __init__(self, track_metrics: bool = True):
        """
        Initialize outlier filter.

        Args:
            track_metrics: If True, tracks FilterResult with record counts.
                          If False, skips count() operations for better performance.
        """
        self.track_metrics = track_metrics
        self.last_result: Optional[FilterResult] = None

    def remove_outliers(
        self,
        df: DataFrame,
        column: str,
        method: str = "iqr",
        threshold: float = 3.0,
        keep_nulls: bool = True
    ) -> DataFrame:
        """
        Remove outliers from a DataFrame based on a column.

        Performance Note:
        - If track_metrics=False, skips count() operations for 2x speedup
        - Follows Spark Best Practice #4: Avoid Unnecessary count()

        Args:
            df: Input DataFrame
            column: Column to analyze for outliers
            method: Detection method ("zscore", "iqr", "percentile", "mad")
            threshold: Threshold for outlier detection (interpretation depends on method)
            keep_nulls: Whether to keep null values

        Returns:
            DataFrame with outliers removed
        """
        if method == "zscore":
            filtered_df = self._filter_zscore(df, column, threshold, keep_nulls)
        elif method == "iqr":
            filtered_df = self._filter_iqr(df, column, threshold, keep_nulls)
        elif method == "percentile":
            filtered_df = self._filter_percentile(df, column, threshold, keep_nulls)
        elif method == "mad":
            filtered_df = self._filter_mad(df, column, threshold, keep_nulls)
        else:
            raise ValueError(f"Unknown method: {method}. Use 'zscore', 'iqr', 'percentile', or 'mad'")

        # Only track metrics if requested
        if self.track_metrics:
            input_count = df.count()
            output_count = filtered_df.count()
            filtered_count = input_count - output_count
            filter_rate = (filtered_count / input_count * 100) if input_count > 0 else 0.0

            self.last_result = FilterResult(
                input_count=input_count,
                output_count=output_count,
                filtered_count=filtered_count,
                filter_rate=filter_rate,
                filter_name=f"outlier_{method}_{column}"
            )
        else:
            self.last_result = None

        return filtered_df

    def detect_outliers(
        self,
        df: DataFrame,
        column: str,
        method: str = "iqr",
        factor: float = 1.5,
        flag_column: str = None
    ) -> DataFrame:
        """
        Detect outliers and add a boolean flag column (does NOT remove rows).

        This is useful for data quality tracking - mark outliers without removing them.

        Args:
            df: Input DataFrame
            column: Column to analyze for outliers
            method: Detection method ("zscore", "iqr", "percentile", "mad")
            factor: Factor/threshold for outlier detection (interpretation depends on method)
            flag_column: Name of the flag column to add (default: "{column}_is_outlier")

        Returns:
            DataFrame with added outlier flag column

        Example:
            filter = OutlierFilter()
            df_with_flags = filter.detect_outliers(df, "distance", method="iqr", factor=3.0)
        """
        if flag_column is None:
            flag_column = f"{column}_is_outlier"

        if method == "zscore":
            return self._detect_zscore(df, column, factor, flag_column)
        elif method == "iqr":
            return self._detect_iqr(df, column, factor, flag_column)
        elif method == "percentile":
            return self._detect_percentile(df, column, factor, flag_column)
        elif method == "mad":
            return self._detect_mad(df, column, factor, flag_column)
        else:
            raise ValueError(f"Unknown method: {method}. Use 'zscore', 'iqr', 'percentile', or 'mad'")

    def _detect_zscore(self, df: DataFrame, column: str, threshold: float, flag_column: str) -> DataFrame:
        """Detect outliers using Z-score method."""
        stats = df.agg(_avg(column).alias("mean"), stddev(column).alias("stddev")).first()
        mean = stats["mean"]
        std = stats["stddev"]

        if std == 0 or std is None:
            return df.withColumn(flag_column, lit(False))

        # Calculate Z-score and flag outliers
        return df.withColumn(
            flag_column,
            _abs((col(column) - lit(mean)) / lit(std)) > threshold
        )

    def _detect_iqr(self, df: DataFrame, column: str, multiplier: float, flag_column: str) -> DataFrame:
        """Detect outliers using IQR (Interquartile Range) method."""
        quantiles = df.agg(
            percentile_approx(column, 0.25).alias("q1"),
            percentile_approx(column, 0.75).alias("q3")
        ).first()

        q1 = quantiles["q1"]
        q3 = quantiles["q3"]

        if q1 is None or q3 is None:
            return df.withColumn(flag_column, lit(False))

        iqr = q3 - q1
        lower_bound = q1 - multiplier * iqr
        upper_bound = q3 + multiplier * iqr

        # Flag outliers
        return df.withColumn(
            flag_column,
            (col(column) < lower_bound) | (col(column) > upper_bound)
        )

    def _detect_percentile(self, df: DataFrame, column: str, percentile_threshold: float, flag_column: str) -> DataFrame:
        """Detect outliers using percentile method."""
        lower_p = (100 - percentile_threshold) / 2 / 100
        upper_p = 1 - lower_p

        bounds = df.agg(
            percentile_approx(column, lower_p).alias("lower"),
            percentile_approx(column, upper_p).alias("upper")
        ).first()

        lower = bounds["lower"]
        upper = bounds["upper"]

        if lower is None or upper is None:
            return df.withColumn(flag_column, lit(False))

        # Flag outliers
        return df.withColumn(
            flag_column,
            (col(column) < lower) | (col(column) > upper)
        )

    def _detect_mad(self, df: DataFrame, column: str, threshold: float, flag_column: str) -> DataFrame:
        """Detect outliers using Modified Z-score (MAD - Median Absolute Deviation) method."""
        from pyspark.sql.functions import percentile_approx

        median = df.agg(percentile_approx(column, 0.5).alias("median")).first()["median"]

        if median is None:
            return df.withColumn(flag_column, lit(False))

        # Calculate MAD
        df_with_dev = df.withColumn("_abs_dev", _abs(col(column) - lit(median)))
        mad = df_with_dev.agg(percentile_approx("_abs_dev", 0.5).alias("mad")).first()["mad"]

        if mad == 0 or mad is None:
            return df.drop("_abs_dev").withColumn(flag_column, lit(False))

        # Modified Z-score = 0.6745 * (x - median) / MAD
        # Flag outliers
        return df_with_dev.withColumn(
            flag_column,
            _abs((col(column) - lit(median)) / lit(mad)) * 0.6745 > threshold
        ).drop("_abs_dev")

    def _filter_zscore(self, df: DataFrame, column: str, threshold: float, keep_nulls: bool) -> DataFrame:
        """Filter using Z-score method."""
        stats = df.agg(_avg(column).alias("mean"), stddev(column).alias("stddev")).first()
        mean = stats["mean"]
        std = stats["stddev"]

        if std == 0 or std is None:
            return df  # No filtering if no variance

        # Calculate Z-score
        df_with_zscore = df.withColumn(
            "_zscore",
            _abs((col(column) - lit(mean)) / lit(std))
        )

        # Filter
        if keep_nulls:
            return df_with_zscore.filter(
                (col("_zscore") <= threshold) | col(column).isNull()
            ).drop("_zscore")
        else:
            return df_with_zscore.filter(col("_zscore") <= threshold).drop("_zscore")

    def _filter_iqr(self, df: DataFrame, column: str, multiplier: float, keep_nulls: bool) -> DataFrame:
        """Filter using IQR (Interquartile Range) method."""
        quantiles = df.agg(
            percentile_approx(column, 0.25).alias("q1"),
            percentile_approx(column, 0.75).alias("q3")
        ).first()

        q1 = quantiles["q1"]
        q3 = quantiles["q3"]
        iqr = q3 - q1

        lower_bound = q1 - (multiplier * iqr)
        upper_bound = q3 + (multiplier * iqr)

        # Filter
        if keep_nulls:
            return df.filter(
                (col(column).between(lower_bound, upper_bound)) | col(column).isNull()
            )
        else:
            return df.filter(col(column).between(lower_bound, upper_bound))

    def _filter_percentile(self, df: DataFrame, column: str, percentile: float, keep_nulls: bool) -> DataFrame:
        """Filter using percentile method."""
        quantiles = df.agg(
            percentile_approx(column, percentile).alias("lower"),
            percentile_approx(column, 1 - percentile).alias("upper")
        ).first()

        lower = quantiles["lower"]
        upper = quantiles["upper"]

        if keep_nulls:
            return df.filter(
                (col(column).between(lower, upper)) | col(column).isNull()
            )
        else:
            return df.filter(col(column).between(lower, upper))

    def _filter_mad(self, df: DataFrame, column: str, threshold: float, keep_nulls: bool) -> DataFrame:
        """Filter using MAD (Median Absolute Deviation) method - robust to outliers."""
        # Calculate median
        median = df.agg(percentile_approx(column, 0.5).alias("median")).first()["median"]

        # Calculate MAD
        df_with_dev = df.withColumn("_dev", _abs(col(column) - lit(median)))
        mad = df_with_dev.agg(percentile_approx("_dev", 0.5).alias("mad")).first()["mad"]

        if mad == 0:
            return df  # No filtering if MAD is 0

        # Modified Z-score = 0.6745 * (x - median) / MAD
        # Threshold typically 3.5 for outlier detection
        df_with_score = df.withColumn(
            "_mad_score",
            _abs(0.6745 * (col(column) - lit(median)) / lit(mad))
        )

        if keep_nulls:
            return df_with_score.filter(
                (col("_mad_score") <= threshold) | col(column).isNull()
            ).drop("_mad_score")
        else:
            return df_with_score.filter(col("_mad_score") <= threshold).drop("_mad_score")

    def get_last_result(self) -> Optional[FilterResult]:
        """Get the result from the last filter operation."""
        return self.last_result


class PositionFilter:
    """
    Filter events based on position validity for CS2 maps.

    CS2 map boundaries vary, but typical ranges:
    - X, Y: -8000 to 8000
    - Z: -4000 to 4000

    Example:
        filter = PositionFilter()
        clean_df = filter.filter_invalid_positions(df)
    """

    DEFAULT_BOUNDS = {
        "x_min": -10000, "x_max": 10000,
        "y_min": -10000, "y_max": 10000,
        "z_min": -5000, "z_max": 5000
    }

    def __init__(self, custom_bounds: Optional[Dict[str, float]] = None):
        self.bounds = custom_bounds if custom_bounds else self.DEFAULT_BOUNDS

    def filter_invalid_positions(
        self,
        df: DataFrame,
        position_columns: Optional[List[str]] = None,
        strict: bool = False
    ) -> DataFrame:
        """
        Filter out records with invalid positions.

        Args:
            df: Input DataFrame
            position_columns: List of position column prefixes (e.g., ["killer_pos", "victim_pos"])
                            If None, looks for standard "position" struct
            strict: If True, removes any record with invalid position. If False, only warns

        Returns:
            Filtered DataFrame
        """
        if position_columns is None:
            # Assume standard position struct (position.x, position.y, position.z)
            return self._filter_struct_position(df, "position", strict)
        else:
            # Filter each position column
            filtered_df = df
            for pos_col in position_columns:
                filtered_df = self._filter_struct_position(filtered_df, pos_col, strict)
            return filtered_df

    def _filter_struct_position(self, df: DataFrame, pos_col: str, strict: bool) -> DataFrame:
        """Filter position stored as struct."""
        if f"{pos_col}.x" not in df.columns:
            # Try direct column access
            return self._filter_flat_position(df, pos_col, strict)

        # Struct-based position
        condition = (
            col(f"{pos_col}.x").between(self.bounds["x_min"], self.bounds["x_max"]) &
            col(f"{pos_col}.y").between(self.bounds["y_min"], self.bounds["y_max"]) &
            col(f"{pos_col}.z").between(self.bounds["z_min"], self.bounds["z_max"])
        )

        if not strict:
            # Allow null positions
            condition = condition | col(f"{pos_col}.x").isNull()

        return df.filter(condition)

    def _filter_flat_position(self, df: DataFrame, prefix: str, strict: bool) -> DataFrame:
        """Filter position stored as flat columns (prefix_x, prefix_y, prefix_z)."""
        x_col = f"{prefix}_x"
        y_col = f"{prefix}_y"
        z_col = f"{prefix}_z"

        if x_col not in df.columns:
            return df  # No position columns found

        condition = (
            col(x_col).between(self.bounds["x_min"], self.bounds["x_max"]) &
            col(y_col).between(self.bounds["y_min"], self.bounds["y_max"]) &
            col(z_col).between(self.bounds["z_min"], self.bounds["z_max"])
        )

        if not strict:
            condition = condition | col(x_col).isNull()

        return df.filter(condition)


class BusinessRuleFilter:
    """
    Apply business logic filters specific to CS2 events.

    Example:
        filter = BusinessRuleFilter.for_kill_events()
        valid_df = filter.apply(df)
    """

    def __init__(self, rules: List[Tuple[str, any]]):
        """
        Initialize with list of (name, condition) tuples.

        Args:
            rules: List of (rule_name, spark_column_condition) tuples
        """
        self.rules = rules

    def apply(self, df: DataFrame, combine_with: str = "and") -> DataFrame:
        """
        Apply all business rules.

        Args:
            df: Input DataFrame
            combine_with: How to combine rules ("and" or "or")

        Returns:
            Filtered DataFrame
        """
        if not self.rules:
            return df

        # Combine all conditions
        conditions = [rule[1] for rule in self.rules]

        if combine_with == "and":
            combined = conditions[0]
            for condition in conditions[1:]:
                combined = combined & condition
        elif combine_with == "or":
            combined = conditions[0]
            for condition in conditions[1:]:
                combined = combined | condition
        else:
            raise ValueError("combine_with must be 'and' or 'or'")

        return df.filter(combined)

    @classmethod
    def for_kill_events(cls) -> 'BusinessRuleFilter':
        """Get business rules for kill events."""
        rules = [
            ("victim_exists", col("victim_steam_id").isNotNull()),
            ("valid_distance", col("distance").between(0, 4096)),
            ("valid_round", col("round_num") >= 1),
            ("valid_teams", col("killer_team").isin(["T", "CT", "Unassigned", "Spectator"])),
            ("valid_weapon", col("weapon").isNotNull() & (col("weapon") != "")),
            ("no_round1_knife_kills", ~((col("round_num") == 1) & (col("weapon_type_id") == 405))),
        ]
        return cls(rules)

    @classmethod
    def for_damage_events(cls) -> 'BusinessRuleFilter':
        """Get business rules for damage events."""
        rules = [
            ("victim_exists", col("victim_steam_id").isNotNull()),
            ("significant_damage", (col("health_damage") >= 1) | (col("armor_damage") >= 1)),
            ("valid_health_remaining", col("health_remaining").between(0, 100)),
            ("valid_armor_remaining", col("armor_remaining").between(0, 100)),
            ("positive_damage", (col("health_damage") >= 0) & (col("armor_damage") >= 0)),
        ]
        return cls(rules)

    @classmethod
    def for_player_states(cls) -> 'BusinessRuleFilter':
        """Get business rules for player states."""
        rules = [
            ("valid_player", col("steam_id_64").isNotNull() & (col("steam_id_64") > 0)),
            ("valid_health", col("health").between(0, 100)),
            ("valid_armor", col("armor").between(0, 100)),
            ("valid_money", col("money").between(0, 16000)),
            ("positive_equipment_value", col("equipment_value") >= 0),
        ]
        return cls(rules)

    @classmethod
    def for_team_states(cls) -> 'BusinessRuleFilter':
        """Get business rules for team states."""
        rules = [
            ("valid_team", col("team").isin(["T", "CT"])),
            ("valid_alive_players", col("alive_players").between(0, 5)),
            ("positive_score", col("score") >= 0),
            ("positive_money", col("money") >= 0),
        ]
        return cls(rules)

    @classmethod
    def for_economy_events(cls) -> 'BusinessRuleFilter':
        """Get business rules for economy events."""
        rules = [
            ("valid_player", col("player_steam_id").isNotNull()),
            ("valid_event_type", col("event_type").isin(["pickup", "drop", "buy"])),
            ("valid_item", col("item_name").isNotNull() & (col("item_name") != "Unknown")),
            ("non_negative_value", col("item_value") >= 0),
        ]
        return cls(rules)


class TemporalFilter:
    """
    Filter based on temporal patterns and anomalies.

    Example:
        filter = TemporalFilter()
        clean_df = filter.filter_warmup_rounds(df)
    """

    @staticmethod
    def filter_warmup_rounds(df: DataFrame) -> DataFrame:
        """Remove warmup rounds (round_num = 0)."""
        return df.filter(col("round_num") > 0)

    @staticmethod
    def filter_by_time_range(df: DataFrame, min_time: float, max_time: float, time_col: str = "game_time") -> DataFrame:
        """Filter events within a specific time range."""
        return df.filter(col(time_col).between(min_time, max_time))

    @staticmethod
    def filter_by_round_range(df: DataFrame, min_round: int, max_round: int) -> DataFrame:
        """Filter events within a specific round range."""
        return df.filter(col("round_num").between(min_round, max_round))

    @staticmethod
    def filter_invalid_tick_sequences(df: DataFrame, partition_by: List[str], order_by: str = "tick") -> DataFrame:
        """
        Filter events with invalid tick sequences (e.g., going backward in time).

        Args:
            df: Input DataFrame
            partition_by: Columns to partition by (e.g., ["match_id", "round_num"])
            order_by: Column to order by (usually "tick")

        Returns:
            DataFrame with invalid sequences removed
        """
        from pyspark.sql.functions import lag

        window_spec = Window.partitionBy(partition_by).orderBy(order_by)

        df_with_prev = df.withColumn("_prev_tick", lag(order_by).over(window_spec))

        # Filter out records where tick goes backward
        return df_with_prev.filter(
            col("_prev_tick").isNull() | (col(order_by) >= col("_prev_tick"))
        ).drop("_prev_tick")


class CompositeFilter:
    """
    Combine multiple filters into a single pipeline.

    Example:
        filter = CompositeFilter()
        filter.add(OutlierFilter().remove_outliers, column="distance", method="iqr")
        filter.add(BusinessRuleFilter.for_kill_events().apply)
        clean_df = filter.apply(df)
    """

    def __init__(self):
        self.filters: List[Tuple[callable, dict]] = []
        self.results: List[FilterResult] = []

    def add(self, filter_func: callable, **kwargs) -> 'CompositeFilter':
        """Add a filter function with its arguments."""
        self.filters.append((filter_func, kwargs))
        return self

    def apply(self, df: DataFrame) -> DataFrame:
        """Apply all filters in sequence."""
        self.results = []
        current_df = df
        initial_count = df.count()

        for filter_func, kwargs in self.filters:
            prev_count = current_df.count()
            current_df = filter_func(current_df, **kwargs)
            curr_count = current_df.count()

            result = FilterResult(
                input_count=prev_count,
                output_count=curr_count,
                filtered_count=prev_count - curr_count,
                filter_rate=((prev_count - curr_count) / prev_count * 100) if prev_count > 0 else 0.0,
                filter_name=filter_func.__name__
            )
            self.results.append(result)

        return current_df

    def get_results(self) -> List[FilterResult]:
        """Get results from all applied filters."""
        return self.results

    def print_summary(self):
        """Print summary of all filter operations."""
        print("=" * 80)
        print("COMPOSITE FILTER SUMMARY")
        print("=" * 80)
        for result in self.results:
            print(result.summary())
        print("=" * 80)
        if self.results:
            total_input = self.results[0].input_count
            total_output = self.results[-1].output_count
            total_filtered = total_input - total_output
            total_rate = (total_filtered / total_input * 100) if total_input > 0 else 0.0
            print(f"TOTAL: Filtered {total_filtered}/{total_input} records ({total_rate:.2f}%)")
        print("=" * 80)
