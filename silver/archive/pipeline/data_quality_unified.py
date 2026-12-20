"""
Unified Data Quality Module for Silver Layer Pipeline
Merges data_quality_framework classes with notebook-specific filters
"""

from typing import Dict, List, Any, Optional, Tuple
from functools import reduce
from pyspark.sql import DataFrame, Column
from pyspark.sql.functions import (
    col, lit, when, countDistinct, collect_set, expr, row_number,
    count as _count, sum as _sum, current_timestamp
)
from pyspark.sql.window import Window
import logging
import json
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# Import from existing data quality framework
import sys
from pathlib import Path

# Add silver_transformations to path if not already there
silver_path = Path(__file__).parent.parent
if str(silver_path) not in sys.path:
    sys.path.insert(0, str(silver_path))

try:
    from silver_transformations.data_quality_framework import (
        DataQualityChecker,
        QualityRule,
        QualityLevel,
        QualityDimension,
        OutlierFilter,
        EventCleaners,
        MetricsCollector,
        DatasetMetrics,
        QualityReporter,
        QualityTrendAnalyzer
    )
except ImportError:
    # If framework not available, create stub classes
    DataQualityChecker = None
    OutlierFilter = None
    EventCleaners = None
    MetricsCollector = None
    DatasetMetrics = None
    QualityReporter = None
    QualityTrendAnalyzer = None

logger = logging.getLogger(__name__)


class UnifiedDataQualityManager:
    """
    Unified data quality manager that combines:
    1. Existing data_quality_framework classes
    2. Notebook-specific filters from browse_parquet.ipynb
    3. Clan name consistency checking and cleaning
    """

    def __init__(self, spark, config):
        """
        Initialize unified data quality manager

        Args:
            spark: SparkSession
            config: PipelineConfig object
        """
        self.spark = spark
        self.config = config
        self.dq_config = config.data_quality

        # Initialize framework components (if available)
        # Note: Some components require dataset_name, using placeholder
        dataset_name = "silver_pipeline"
        self.checker = DataQualityChecker(dataset_name) if (self.dq_config.enable_framework and DataQualityChecker) else None
        self.metrics_collector = MetricsCollector(dataset_name) if MetricsCollector else None
        self.quality_reporter = QualityReporter() if QualityReporter else None
        self.trend_analyzer = QualityTrendAnalyzer() if QualityTrendAnalyzer else None
        self.outlier_filter = OutlierFilter
        self.event_cleaners = EventCleaners

        # Clan name configuration
        self.player_columns_config = {
            "bomb_events": ["player_name"],
            "damage_events": ["attacker_name", "victim_name"],
            "economy_events": ["player_name"],
            "flash_events": ["flasher_name", "flashed_name"],
            "grenade_events": ["thrower_name"],
            "kill_events": ["killer_name", "victim_name"],
            "player_states": ["player_name"],
            "weapon_fire_events": ["shooter_name"]
        }

        self.clan_columns_config = {
            "bomb_events": ["player_clan_name"],
            "damage_events": ["attacker_clan_name", "victim_clan_name"],
            "economy_events": ["player_clan_name"],
            "flash_events": ["flasher_clan_name", "flashed_clan_name"],
            "grenade_events": ["thrower_clan_name"],
            "kill_events": ["killer_clan_name", "victim_clan_name"],
            "player_states": ["clan_name"],
            "weapon_fire_events": ["shooter_clan_name"]
        }

        logger.info("Unified Data Quality Manager initialized")

    def _log_quality_event(self, entity_name: str, stats: Dict[str, Any]) -> None:
        """Persist data quality stats to a Delta table when enabled."""
        dq_logging = self.dq_config.logging or {}
        if not dq_logging.get("enabled", False):
            return

        catalog = dq_logging.get("catalog", "cs_catalog")
        schema = dq_logging.get("schema", "logs")
        table_name = dq_logging.get("table_name", "silver_dq_events")
        full_table_name = f"{catalog}.{schema}.{table_name}"
        partition_columns = dq_logging.get("partition_columns", [])

        payload = {
            "pipeline_name": self.config.name,
            "pipeline_version": self.config.version,
            "environment": self.config.environment,
            "entity_name": entity_name,
            "run_timestamp": None,
            "run_date": None,
            "stats_json": None
        }

        try:
            payload["stats_json"] = json.dumps(stats, default=str)
        except Exception:
            payload["stats_json"] = "{}"

        log_schema = StructType([
            StructField("pipeline_name", StringType(), False),
            StructField("pipeline_version", StringType(), False),
            StructField("environment", StringType(), False),
            StructField("entity_name", StringType(), False),
            StructField("run_timestamp", TimestampType(), True),
            StructField("run_date", StringType(), True),
            StructField("stats_json", StringType(), True),
        ])

        log_df = self.spark.createDataFrame([payload], schema=log_schema).withColumn(
            "run_timestamp",
            current_timestamp()
        ).withColumn(
            "run_date",
            expr("date_format(current_timestamp(), 'yyyy-MM-dd')")
        )

        allowed_columns = {
            "pipeline_name",
            "pipeline_version",
            "environment",
            "entity_name",
            "run_timestamp",
            "run_date",
            "stats_json",
        }
        safe_partitions = [c for c in partition_columns if c in allowed_columns]
        partition_clause = ""
        if safe_partitions:
            partition_clause = f"PARTITIONED BY ({', '.join(safe_partitions)})"

        try:
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        except Exception as exc:
            logger.warning(f"Failed to ensure schema {catalog}.{schema}: {exc}")

        create_stmt = (
            "CREATE TABLE IF NOT EXISTS "
            f"{full_table_name} ("
            "pipeline_name STRING, "
            "pipeline_version STRING, "
            "environment STRING, "
            "entity_name STRING, "
            "run_timestamp TIMESTAMP, "
            "run_date STRING, "
            "stats_json STRING"
            ") USING DELTA "
            f"{partition_clause}"
        )
        self.spark.sql(create_stmt)

        try:
            writer = log_df.write.format("delta").mode("append")
            if safe_partitions:
                writer = writer.partitionBy(*safe_partitions)
            writer.saveAsTable(full_table_name)
        except Exception as exc:
            message = str(exc)
            if "DELTA_SCHEMA_NOT_SET" in message:
                writer = log_df.write.format("delta").mode("overwrite").option("mergeSchema", "true")
                if safe_partitions:
                    writer = writer.partitionBy(*safe_partitions)
                writer.saveAsTable(full_table_name)
            elif "TABLE_OR_VIEW_ALREADY_EXISTS" in message:
                log_df.write.insertInto(full_table_name)
            else:
                raise

    def _validate_schema(self, df: DataFrame, entity_name: str) -> Dict[str, Any]:
        """Validate schema against required columns and optional type checks."""
        entity_config = self.config.get_entity_config(entity_name)
        entity_schema = (entity_config.data_quality or {}).get("schema_validation", {})
        base_schema = self.dq_config.schema_validation or {}
        schema_config = {**base_schema, **entity_schema}

        if not schema_config.get("enabled", False):
            return {"enabled": False, "passed": True}

        required_columns = schema_config.get("required_columns", [])
        type_checks = schema_config.get("types", {})

        missing_columns = [c for c in required_columns if c not in df.columns]
        actual_types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        type_mismatches = []

        for col_name, expected_type in type_checks.items():
            if col_name not in actual_types:
                type_mismatches.append(
                    {"column": col_name, "expected": expected_type, "actual": None}
                )
            elif actual_types[col_name] != expected_type:
                type_mismatches.append(
                    {"column": col_name, "expected": expected_type, "actual": actual_types[col_name]}
                )

        passed = not missing_columns and not type_mismatches
        mode = schema_config.get("mode", "warn")

        if not passed and mode == "fail":
            raise ValueError(
                f"Schema validation failed for {entity_name}. "
                f"Missing: {missing_columns}, type mismatches: {type_mismatches}"
            )

        if not passed:
            logger.warning(
                f"Schema validation issues for {entity_name}. "
                f"Missing: {missing_columns}, type mismatches: {type_mismatches}"
            )

        return {
            "enabled": True,
            "passed": passed,
            "missing_columns": missing_columns,
            "type_mismatches": type_mismatches
        }

    def apply_notebook_filter(
        self,
        df: DataFrame,
        filter_config: Dict[str, Any],
        collect_stats: bool = True
    ) -> DataFrame:
        """
        Apply a filter from the notebook (cells 6-16)

        Args:
            df: Input DataFrame
            filter_config: Filter configuration dict with 'name' and 'condition'
            collect_stats: Whether to collect record count stats

        Returns:
            Filtered DataFrame
        """
        filter_name = filter_config.get('name', 'unnamed_filter')
        condition_str = filter_config.get('condition', '')

        if not condition_str:
            logger.warning(f"Filter {filter_name} has no condition, skipping")
            return df

        try:
            # Convert SQL condition string to Spark Column
            condition = expr(condition_str)

            df_filtered = df.filter(condition)

            if collect_stats:
                stats_row = df.agg(
                    _count("*").alias("total_records"),
                    _sum(when(condition, lit(1)).otherwise(lit(0))).alias("kept_records")
                ).first()
                original_count = stats_row["total_records"]
                filtered_count = stats_row["kept_records"]
                removed = original_count - filtered_count

                logger.info(
                    f"Filter '{filter_name}': Removed {removed:,} records "
                    f"({removed/original_count*100:.2f}%)"
                )
            else:
                logger.info(f"Filter '{filter_name}' applied")

            return df_filtered

        except Exception as e:
            logger.error(f"Error applying filter '{filter_name}': {e}")
            # On error, return original dataframe (fail-safe)
            return df

    def apply_all_notebook_filters(
        self,
        df: DataFrame,
        entity_name: str,
        collect_stats: bool = True
    ) -> DataFrame:
        """
        Apply all notebook filters for an entity

        Args:
            df: Input DataFrame
            entity_name: Name of entity (e.g., 'kill_events')
            collect_stats: Whether to collect record count stats

        Returns:
            Filtered DataFrame
        """
        entity_config = self.config.get_entity_config(entity_name)

        if not entity_config.data_quality.get('filters'):
            logger.info(f"No notebook filters configured for {entity_name}")
            return df

        filters = entity_config.data_quality['filters']
        logger.info(f"Applying {len(filters)} notebook filters for {entity_name}")

        result_df = df
        for filter_config in filters:
            result_df = self.apply_notebook_filter(
                result_df,
                filter_config,
                collect_stats=collect_stats
            )

        return result_df

    def find_inconsistent_players(
        self,
        table_name: str,
        df: DataFrame,
        match_ids_filter: Optional[List[int]] = None
    ) -> DataFrame:
        """
        Find players with multiple clan_names (from notebook cell 3)

        Args:
            table_name: Table/entity name
            df: Input DataFrame
            match_ids_filter: Optional list of match_ids to filter

        Returns:
            DataFrame with inconsistent player entries
        """
        if match_ids_filter:
            df = df.filter(col("match_id").isin(match_ids_filter))

        # Filter out warmup rounds
        if "round_num" in df.columns:
            df = df.filter(col("round_num") > 0)

        player_columns = self.player_columns_config.get(table_name, [])
        clan_columns = self.clan_columns_config.get(table_name, [])
        scope_columns = self.dq_config.clan_name_cleaning.get("scope_columns", [])
        scope_columns = [c for c in scope_columns if c in df.columns]

        inconsistent_results = []

        for player_col, clan_col in zip(player_columns, clan_columns):
            if player_col not in df.columns or clan_col not in df.columns:
                continue

            group_cols = [player_col] + scope_columns
            player_clans = df.groupBy(*group_cols).agg(
                countDistinct(clan_col).alias("unique_clans"),
                collect_set(clan_col).alias("clans_list"),
                _count("*").alias("total_records")
            )

            inconsistent = player_clans.filter(col("unique_clans") > 1)

            select_cols = [
                lit(table_name).alias("table_name"),
                lit(player_col).alias("player_column"),
                col(player_col).alias("player_name")
            ]
            for scope_col in scope_columns:
                select_cols.append(col(scope_col))
            select_cols.extend([col("unique_clans"), col("clans_list"), col("total_records")])

            inconsistent = inconsistent.select(*select_cols)
            inconsistent_results.append(inconsistent)

        if inconsistent_results:
            result = inconsistent_results[0]
            for i in range(1, len(inconsistent_results)):
                result = result.union(inconsistent_results[i])
            return result
        else:
            # Return empty schema
            from pyspark.sql.types import StructType, StructField, StringType, IntegerType, ArrayType
            scope_fields = [StructField(c, StringType(), True) for c in scope_columns]
            schema = StructType([
                StructField("table_name", StringType(), True),
                StructField("player_column", StringType(), True),
                StructField("player_name", StringType(), True),
                *scope_fields,
                StructField("unique_clans", IntegerType(), True),
                StructField("clans_list", ArrayType(StringType()), True),
                StructField("total_records", IntegerType(), True)
            ])
            return self.spark.createDataFrame([], schema)

    def remove_minority_clan_records(
        self,
        table_name: str,
        df: DataFrame,
        match_ids_filter: Optional[List[int]] = None
    ) -> Tuple[DataFrame, Dict[str, Any]]:
        """
        Remove records where player has incorrect clan_name (from notebook cell 3)
        Keeps only records with the most frequent clan for each player

        Args:
            table_name: Table/entity name
            df: Input DataFrame
            match_ids_filter: Optional list of match_ids

        Returns:
            Tuple of (cleaned DataFrame, cleaning statistics dict)
        """
        if match_ids_filter:
            df = df.filter(col("match_id").isin(match_ids_filter))

        if "round_num" in df.columns:
            df = df.filter(col("round_num") > 0)

        player_columns = self.player_columns_config.get(table_name, [])
        clan_columns = self.clan_columns_config.get(table_name, [])
        scope_columns = self.dq_config.clan_name_cleaning.get("scope_columns", [])
        scope_columns = [c for c in scope_columns if c in df.columns]

        cleaned_df = df
        cleaning_stats = {
            "table_name": table_name,
            "original_records": None,
            "players_cleaned": 0,
            "records_removed": None,
            "final_records": None,
            "pct_removed": None,
            "counts_skipped": True,
        }

        for player_col, clan_col in zip(player_columns, clan_columns):
            if player_col not in cleaned_df.columns or clan_col not in cleaned_df.columns:
                continue

            # Find most frequent clan for each player
            group_cols = [player_col] + scope_columns + [clan_col]
            clan_counts = cleaned_df.groupBy(*group_cols).agg(
                _count("*").alias("clan_occurrences")
            )

            window_partition_cols = [player_col] + scope_columns
            window = Window.partitionBy(*window_partition_cols).orderBy(col("clan_occurrences").desc())

            correct_clans = clan_counts.withColumn(
                "rank", row_number().over(window)
            ).filter(col("rank") == 1).select(
                *[col(c).alias(f"correct_{c}") for c in window_partition_cols],
                col(clan_col).alias(f"correct_{clan_col}")
            )

            join_conditions = [
                cleaned_df[player_col] == correct_clans[f"correct_{player_col}"],
                cleaned_df[clan_col] == correct_clans[f"correct_{clan_col}"]
            ]
            for scope_col in scope_columns:
                join_conditions.append(
                    cleaned_df[scope_col] == correct_clans[f"correct_{scope_col}"]
                )

            cleaned_df = cleaned_df.join(
                correct_clans,
                reduce(lambda left, right: left & right, join_conditions),
                "inner"
            ).drop(
                *[f"correct_{col_name}" for col_name in window_partition_cols],
                f"correct_{clan_col}"
            )
            cleaning_stats["players_cleaned"] += 1

        return cleaned_df, cleaning_stats

    def apply_framework_quality_checks(
        self,
        df: DataFrame,
        entity_name: str
    ) -> Tuple[DataFrame, Optional[DatasetMetrics]]:
        """
        Apply data quality framework validation rules

        Args:
            df: Input DataFrame
            entity_name: Entity name for rule selection

        Returns:
            Tuple of (validated DataFrame, metrics)
        """
        if not self.dq_config.enable_framework or not self.checker:
            return df, None

        # Get entity-specific quality rules
        entity_config = self.config.get_entity_config(entity_name)

        # Add common rules
        if entity_config.data_quality.get('outlier_detection', {}).get('enabled'):
            outlier_cols = entity_config.data_quality['outlier_detection'].get('columns', [])

            for col_name in outlier_cols:
                if col_name in df.columns:
                    self.checker.add_rule(
                        QualityRule(
                            name=f"outlier_check_{col_name}",
                            condition=col(col_name).isNotNull(),
                            level=QualityLevel.WARNING,
                            dimension=QualityDimension.ACCURACY
                        )
                    )

        # Validate and collect metrics (if available)
        metrics = None
        if self.metrics_collector:
            metrics = self.metrics_collector.collect_metrics(df, key_columns=["match_id"])

        return df, metrics

    def clean_data(
        self,
        df: DataFrame,
        entity_name: str
    ) -> DataFrame:
        """
        Apply data cleaning using framework cleaners

        Args:
            df: Input DataFrame
            entity_name: Entity name

        Returns:
            Cleaned DataFrame
        """
        if not self.dq_config.enable_framework:
            return df

        # Use pre-built event cleaners (if available)
        # Note: EventCleaners may not have get_cleaner method - skip if not available
        if self.event_cleaners and hasattr(self.event_cleaners, 'get_cleaner'):
            cleaner = self.event_cleaners.get_cleaner(entity_name)
            if cleaner:
                df = cleaner.clean(df)

        return df

    def apply_outlier_detection(
        self,
        df: DataFrame,
        entity_name: str
    ) -> Tuple[DataFrame, Dict[str, Any]]:
        """
        Apply outlier detection using framework filters

        Args:
            df: Input DataFrame
            entity_name: Entity name

        Returns:
            Tuple of (DataFrame with outlier flags, outlier statistics)
        """
        entity_config = self.config.get_entity_config(entity_name)
        outlier_config = entity_config.data_quality.get('outlier_detection', {})

        if not outlier_config.get('enabled') or not self.outlier_filter:
            return df, {}

        outlier_cols = outlier_config.get('columns', [])
        stats = {}
        valid_outlier_cols = [c for c in outlier_cols if c in df.columns]

        for col_name in valid_outlier_cols:
            # Use IQR method for outlier detection
            outlier_filter = self.outlier_filter(track_metrics=False)

            # Flag outliers instead of filtering
            df = outlier_filter.detect_outliers(df, col_name, method="iqr", factor=3.0)

        if valid_outlier_cols:
            agg_exprs = [_count("*").alias("total_records")]
            for col_name in valid_outlier_cols:
                agg_exprs.append(
                    _sum(when(col(f"{col_name}_is_outlier") == True, lit(1)).otherwise(lit(0)))
                    .alias(f"{col_name}__outlier_count")
                )

            stats_row = df.agg(*agg_exprs).first()
            total_records = stats_row["total_records"]

            for col_name in valid_outlier_cols:
                outlier_count = stats_row[f"{col_name}__outlier_count"]
                stats[col_name] = {
                    "outlier_count": outlier_count,
                    "outlier_percentage": 100 * outlier_count / total_records if total_records > 0 else 0.0
                }

        return df, stats

    def process_entity_data_quality(
        self,
        df: DataFrame,
        entity_name: str,
        collect_stats: bool = True
    ) -> Tuple[DataFrame, Dict[str, Any]]:
        """
        Main entry point: Apply all data quality steps for an entity

        Steps:
        1. Apply notebook filters
        2. Clan name consistency cleaning (if enabled)
        3. Framework quality checks
        4. Outlier detection
        5. Data cleaning

        Args:
            df: Input DataFrame
            entity_name: Entity name
            collect_stats: Whether to collect record count stats

        Returns:
            Tuple of (processed DataFrame, quality statistics dict)
        """
        logger.info(f"Starting data quality processing for {entity_name}")
        stats = {
            "entity_name": entity_name,
            "steps_applied": []
        }
        if collect_stats:
            stats["original_count"] = df.count()

        # Step 0: Schema validation
        schema_stats = self._validate_schema(df, entity_name)
        stats["schema_validation"] = schema_stats
        if schema_stats.get("enabled"):
            stats["steps_applied"].append("schema_validation")

        # Step 1: Apply notebook filters
        if self.dq_config.enable_notebook_filters:
            logger.info(f"Applying notebook filters for {entity_name}")
            df = self.apply_all_notebook_filters(df, entity_name, collect_stats=collect_stats)
            stats["steps_applied"].append("notebook_filters")
            if collect_stats:
                stats["after_notebook_filters"] = df.count()

        # Step 2: Clan name consistency cleaning
        if self.dq_config.clan_name_cleaning.get('enabled'):
            if entity_name in self.player_columns_config:
                logger.info(f"Applying clan name cleaning for {entity_name}")

                if self.dq_config.clan_name_cleaning.get('auto_clean'):
                    df, cleaning_stats = self.remove_minority_clan_records(entity_name, df)
                    if collect_stats:
                        stats["clan_name_cleaning"] = cleaning_stats
                else:
                    # Detection only
                    if collect_stats:
                        inconsistent = self.find_inconsistent_players(entity_name, df)
                        stats["clan_name_inconsistencies"] = None
                        stats["clan_name_inconsistencies_skipped_count"] = True

                stats["steps_applied"].append("clan_name_cleaning")
                if collect_stats:
                    stats["after_clan_cleaning"] = None

        # Step 3: Apply framework quality checks
        if collect_stats and self.dq_config.enable_framework:
            logger.info(f"Applying framework quality checks for {entity_name}")
            df, metrics = self.apply_framework_quality_checks(df, entity_name)
            if metrics:
                stats["quality_metrics"] = metrics.to_dict()
            stats["steps_applied"].append("framework_quality_checks")

        # Step 4: Outlier detection
        entity_config = self.config.get_entity_config(entity_name)
        if collect_stats and entity_config.data_quality.get('outlier_detection', {}).get('enabled'):
            logger.info(f"Applying outlier detection for {entity_name}")
            df, outlier_stats = self.apply_outlier_detection(df, entity_name)
            stats["outlier_detection"] = outlier_stats
            stats["steps_applied"].append("outlier_detection")

        # Step 5: Data cleaning
        if collect_stats and self.dq_config.enable_framework:
            logger.info(f"Applying data cleaning for {entity_name}")
            df = self.clean_data(df, entity_name)
            stats["steps_applied"].append("data_cleaning")

        if collect_stats:
            stats["final_count"] = df.count()
            stats["total_removed"] = stats["original_count"] - stats["final_count"]
            stats["total_removed_pct"] = (
                100 * stats["total_removed"] / stats["original_count"]
                if stats["original_count"] > 0 else 0
            )

            logger.info(
                f"Data quality processing complete for {entity_name}. "
                f"Records: {stats['original_count']:,} -> {stats['final_count']:,} "
                f"({stats['total_removed']:,} removed, {stats['total_removed_pct']:.2f}%)"
            )

            self._log_quality_event(entity_name, stats)

        return df, stats

