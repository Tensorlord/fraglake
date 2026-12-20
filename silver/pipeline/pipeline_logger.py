"""
Delta logging utility for pipeline runs.
"""

from typing import Any, Dict, Optional
import json
import logging

from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp, expr
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType,
)

logger = logging.getLogger(__name__)


class PipelineLogger:
    """Writes pipeline run summaries to a Delta table."""

    def __init__(self, spark, config):
        self.spark = spark
        self.config = config
        self.logging_config = config.logging.delta_table or {}

    def _is_enabled(self) -> bool:
        return bool(self.logging_config.get("enabled", False))

    def _full_table_name(self) -> str:
        catalog = self.logging_config.get("catalog", "main")
        schema = self.logging_config.get("schema", "logs")
        table_name = self.logging_config.get("table_name", "silver_pipeline_logs")
        return f"{catalog}.{schema}.{table_name}"

    def _ensure_schema(self) -> None:
        catalog = self.logging_config.get("catalog", "main")
        schema = self.logging_config.get("schema", "logs")
        try:
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        except Exception as exc:
            logger.warning(f"Failed to ensure schema {catalog}.{schema}: {exc}")

    def _schema(self) -> StructType:
        return StructType([
            StructField("pipeline_name", StringType(), False),
            StructField("pipeline_version", StringType(), False),
            StructField("environment", StringType(), False),
            StructField("entity_name", StringType(), False),
            StructField("status", StringType(), False),
            StructField("batch_id", StringType(), True),
            StructField("run_timestamp", TimestampType(), True),
            StructField("run_date", StringType(), True),
            StructField("bronze_count", LongType(), True),
            StructField("silver_count", LongType(), True),
            StructField("dq_removed", LongType(), True),
            StructField("dq_removed_pct", DoubleType(), True),
            StructField("duration_seconds", DoubleType(), True),
            StructField("error_message", StringType(), True),
            StructField("stats_json", StringType(), True),
        ])

    def _create_table_if_missing(self) -> None:
        full_table_name = self._full_table_name()
        partition_columns = self.logging_config.get("partition_columns", []) or []
        allowed_columns = {
            "pipeline_name",
            "pipeline_version",
            "environment",
            "entity_name",
            "status",
            "batch_id",
            "run_timestamp",
            "run_date",
            "bronze_count",
            "silver_count",
            "dq_removed",
            "dq_removed_pct",
            "duration_seconds",
            "error_message",
            "stats_json",
        }
        safe_partitions = [c for c in partition_columns if c in allowed_columns]
        partition_clause = ""
        if safe_partitions:
            partition_clause = f"PARTITIONED BY ({', '.join(safe_partitions)})"

        create_stmt = (
            "CREATE TABLE IF NOT EXISTS "
            f"{full_table_name} ("
            "pipeline_name STRING, "
            "pipeline_version STRING, "
            "environment STRING, "
            "entity_name STRING, "
            "status STRING, "
            "batch_id STRING, "
            "run_timestamp TIMESTAMP, "
            "run_date STRING, "
            "bronze_count BIGINT, "
            "silver_count BIGINT, "
            "dq_removed BIGINT, "
            "dq_removed_pct DOUBLE, "
            "duration_seconds DOUBLE, "
            "error_message STRING, "
            "stats_json STRING"
            ") USING DELTA "
            f"{partition_clause}"
        )
        self.spark.sql(create_stmt)

    def log_event(
        self,
        entity_name: str,
        status: str,
        stats: Optional[Dict[str, Any]] = None,
        batch_id: Optional[str] = None,
        error_message: Optional[str] = None
    ) -> None:
        if not self._is_enabled():
            return

        stats = stats or {}
        dq_stats = stats.get("data_quality", {}) or {}

        payload = {
            "pipeline_name": self.config.name,
            "pipeline_version": self.config.version,
            "environment": self.config.environment,
            "entity_name": entity_name,
            "status": status,
            "batch_id": str(batch_id) if batch_id is not None else None,
            "bronze_count": stats.get("bronze_record_count"),
            "silver_count": stats.get("silver_record_count"),
            "dq_removed": dq_stats.get("total_removed"),
            "dq_removed_pct": dq_stats.get("total_removed_pct"),
            "duration_seconds": stats.get("duration_seconds"),
            "error_message": error_message,
            "stats_json": None,
        }

        try:
            payload["stats_json"] = json.dumps(stats, default=str)
        except Exception:
            payload["stats_json"] = "{}"

        log_df = self.spark.createDataFrame([payload], schema=self._schema()).withColumn(
            "run_timestamp",
            current_timestamp()
        ).withColumn(
            "run_date",
            expr("date_format(current_timestamp(), 'yyyy-MM-dd')")
        )

        self._ensure_schema()
        full_table_name = self._full_table_name()
        partition_columns = self.logging_config.get("partition_columns", []) or []
        allowed_columns = {
            "pipeline_name",
            "pipeline_version",
            "environment",
            "entity_name",
            "status",
            "batch_id",
            "run_timestamp",
            "run_date",
            "bronze_count",
            "silver_count",
            "dq_removed",
            "dq_removed_pct",
            "duration_seconds",
            "error_message",
            "stats_json",
        }
        safe_partitions = [c for c in partition_columns if c in allowed_columns]

        def _initialize_table():
            writer = log_df.write.format("delta").mode("overwrite").option("mergeSchema", "true")
            if safe_partitions:
                writer = writer.partitionBy(*safe_partitions)
            writer.saveAsTable(full_table_name)

        self._create_table_if_missing()
        try:
            writer = log_df.write.format("delta").mode("append")
            if safe_partitions:
                writer = writer.partitionBy(*safe_partitions)
            writer.saveAsTable(full_table_name)
        except Exception as exc:
            message = str(exc)
            if "DELTA_SCHEMA_NOT_SET" in message:
                _initialize_table()
            elif "TABLE_OR_VIEW_ALREADY_EXISTS" in message:
                log_df.write.insertInto(full_table_name)
            else:
                raise
