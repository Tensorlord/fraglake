"""
Bomb events transformation orchestration for silver layer.

This module orchestrates the transformation of raw bomb events from the bronze layer
into three specialized Delta datasets: bomb_pickup_drop_events, bomb_plant_events, and bomb_defuses.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, broadcast
from pyspark.sql.types import *
import time

from .bomb_pickup_drop import (
    transform_bomb_pickup_drop,
    validate_bomb_pickup_drop_events_schema,
    create_bomb_pickup_drop_events_quality_checks,
)
from .bomb_plant_events import transform_bomb_plant_events, validate_bomb_plant_events_schema, create_bomb_plant_events_quality_checks
from .bomb_defuses import transform_bomb_defuses, validate_bomb_defuses_schema, create_bomb_defuses_quality_checks
from .common import (
    validate_spark_session, calculate_throughput_metrics, log_transformation_metrics,
    create_performance_monitor, add_metadata_columns
)


def transform_bomb_events_silver_layer(
    spark: SparkSession,
    bomb_events_df: DataFrame,
    output_path: str,
    tick_rate: float = 64.0,
    file_format: str = "delta"
) -> dict:
    """
    Transform bomb events from bronze layer to three silver layer datasets.

    REFACTORED: Removed match_metadata_df parameter. In Databricks with partitioned tables,
    match_id and round_num are already present as partition columns in bomb_events_df.

    Args:
        spark: SparkSession
        bomb_events_df: Raw bomb events DataFrame from bronze layer (includes match_id, round_num as partitions)
        output_path: Base output path for transformed files
        tick_rate: Server tick rate for time conversion (default 64.0)
        file_format: Output file format (delta, parquet, etc.)

    Returns:
        dict: Transformation results with row counts and file paths
    """

    # Validate Spark session
    if not validate_spark_session(spark):
        raise ValueError("Invalid Spark session")

    # Validate input data
    required_columns = ["tick", "match_id", "round_num", "event_type", "player_steam_id"]
    if not all(col in bomb_events_df.columns for col in required_columns):
        raise ValueError(f"Missing required columns in bomb events data")

    results = {}

    with create_performance_monitor(spark)("bomb_events_silver_transformation"):

        # 1. Transform bomb pickup/drop events
        print("Transforming bomb pickup/drop events...")
        start_time = time.time()

        bomb_pickup_drop_events_df = transform_bomb_pickup_drop(bomb_events_df, tick_rate=tick_rate)
        bomb_pickup_drop_events_df = add_metadata_columns(bomb_pickup_drop_events_df, "bronze", "1.0")

        # Validate schema
        if not validate_bomb_pickup_drop_events_schema(bomb_pickup_drop_events_df):
            raise ValueError("Invalid schema for bomb_pickup_drop_events")

        # Add quality checks
        bomb_pickup_drop_events_quality_df = create_bomb_pickup_drop_events_quality_checks(bomb_pickup_drop_events_df)

        # Write to storage with partitioning
        bomb_pickup_drop_events_path = f"{output_path}/bomb_pickup_drop_events"
        bomb_pickup_drop_events_df.write.mode("overwrite").format(file_format).partitionBy("match_id", "map_partition", "map_name").save(bomb_pickup_drop_events_path)

        input_count = bomb_events_df.filter(col("event_type").isin(["pickup", "drop"])).count()
        output_count = bomb_pickup_drop_events_df.count()
        processing_time = time.time() - start_time

        results["bomb_pickup_drop_events"] = {
            "input_rows": input_count,
            "output_rows": output_count,
            "path": bomb_pickup_drop_events_path,
            "file_format": file_format,
            "processing_time": processing_time
        }

        log_transformation_metrics("bomb_pickup_drop_events", input_count, output_count, processing_time)

        # 2. Transform bomb plant events
        print("Transforming bomb plant events...")
        start_time = time.time()

        bomb_plant_events_df = transform_bomb_plant_events(bomb_events_df, tick_rate=tick_rate)
        bomb_plant_events_df = add_metadata_columns(bomb_plant_events_df, "bronze", "1.0")

        # Validate schema
        if not validate_bomb_plant_events_schema(bomb_plant_events_df):
            raise ValueError("Invalid schema for bomb_plant_events")

        # Add quality checks
        bomb_plant_events_quality_df = create_bomb_plant_events_quality_checks(bomb_plant_events_df)

        # Write to storage with partitioning
        bomb_plant_events_path = f"{output_path}/bomb_plant_events"
        bomb_plant_events_df.write.mode("overwrite").format(file_format).partitionBy("match_id", "map_partition", "map_name").save(bomb_plant_events_path)

        input_count = bomb_events_df.filter(col("event_type").isin(["plant_start", "plant"])).count()
        output_count = bomb_plant_events_df.count()
        processing_time = time.time() - start_time

        results["bomb_plant_events"] = {
            "input_rows": input_count,
            "output_rows": output_count,
            "path": bomb_plant_events_path,
            "file_format": file_format,
            "processing_time": processing_time
        }

        log_transformation_metrics("bomb_plant_events", input_count, output_count, processing_time)

        # 3. Transform bomb defuse events
        print("Transforming bomb defuse events...")
        start_time = time.time()

        bomb_defuses_df = transform_bomb_defuses(bomb_events_df, tick_rate=tick_rate)
        bomb_defuses_df = add_metadata_columns(bomb_defuses_df, "bronze", "1.0")

        # Validate schema
        if not validate_bomb_defuses_schema(bomb_defuses_df):
            raise ValueError("Invalid schema for bomb_defuses")

        # Add quality checks
        bomb_defuses_quality_df = create_bomb_defuses_quality_checks(bomb_defuses_df)

        # Write to storage with partitioning
        bomb_defuses_path = f"{output_path}/bomb_defuses"
        bomb_defuses_df.write.mode("overwrite").format(file_format).partitionBy("match_id", "map_partition", "map_name").save(bomb_defuses_path)

        input_count = bomb_events_df.filter(col("event_type").isin(["defuse_start", "defuse"])).count()
        output_count = bomb_defuses_df.count()
        processing_time = time.time() - start_time

        results["bomb_defuses"] = {
            "input_rows": input_count,
            "output_rows": output_count,
            "path": bomb_defuses_path,
            "file_format": file_format,
            "processing_time": processing_time
        }

        log_transformation_metrics("bomb_defuses", input_count, output_count, processing_time)

    return results


def validate_transformation_results(results: dict) -> dict:
    """
    Validate transformation results and generate summary statistics.

    Args:
        results: Dictionary with transformation results

    Returns:
        dict: Validation summary with statistics
    """

    summary = {
        "total_input_rows": 0,
        "total_output_rows": 0,
        "total_processing_time": 0.0,
        "transformation_count": len(results),
        "transformations": {}
    }

    for transformation_name, result in results.items():
        summary["total_input_rows"] += result["input_rows"]
        summary["total_output_rows"] += result["output_rows"]
        summary["total_processing_time"] += result["processing_time"]

        reduction_rate = ((result["input_rows"] - result["output_rows"]) / result["input_rows"]) * 100 if result["input_rows"] > 0 else 0

        summary["transformations"][transformation_name] = {
            "reduction_rate": reduction_rate,
            "throughput": result["input_rows"] / result["processing_time"] if result["processing_time"] > 0 else 0
        }

    overall_reduction_rate = ((summary["total_input_rows"] - summary["total_output_rows"]) / summary["total_input_rows"]) * 100 if summary["total_input_rows"] > 0 else 0

    summary["overall_reduction_rate"] = overall_reduction_rate
    summary["overall_throughput"] = summary["total_input_rows"] / summary["total_processing_time"] if summary["total_processing_time"] > 0 else 0

    return summary


def create_sample_data_quality_report(spark: SparkSession, results: dict) -> DataFrame:
    """
    Create a data quality report for the transformed datasets.

    Args:
        spark: SparkSession
        results: Transformation results dictionary

    Returns:
        DataFrame with quality metrics
    """
    from pyspark.sql import Row
    from datetime import datetime

    quality_rows = []

    for transformation_name, result in results.items():
        # Load the transformed data to calculate quality metrics
        try:
            read_format = result.get("file_format", "delta")
            transformed_df = spark.read.format(read_format).load(result["path"])

            # Basic quality metrics
            total_rows = transformed_df.count()
            null_matches = transformed_df.filter(col("match_id").isNull()).count()
            null_players = transformed_df.filter(col("player_steam_id").isNull()).count()

            quality_row = Row(
                transformation_name=transformation_name,
                timestamp=datetime.now(),
                total_rows=total_rows,
                null_match_ids=null_matches,
                null_player_steam_ids=null_players,
                match_completeness=100.0 * (total_rows - null_matches) / total_rows if total_rows > 0 else 0.0,
                player_completeness=100.0 * (total_rows - null_players) / total_rows if total_rows > 0 else 0.0,
                processing_time=result["processing_time"],
                throughput=result["input_rows"] / result["processing_time"] if result["processing_time"] > 0 else 0.0
            )

            quality_rows.append(quality_row)

        except Exception as e:
            print(f"Error calculating quality metrics for {transformation_name}: {e}")

    schema = StructType([
        StructField("transformation_name", StringType(), False),
        StructField("timestamp", TimestampType(), False),
        StructField("total_rows", IntegerType(), False),
        StructField("null_match_ids", IntegerType(), False),
        StructField("null_player_steam_ids", IntegerType(), False),
        StructField("match_completeness", DoubleType(), False),
        StructField("player_completeness", DoubleType(), False),
        StructField("processing_time", DoubleType(), False),
        StructField("throughput", DoubleType(), False)
    ])

    return spark.createDataFrame(quality_rows, schema)


def main():
    """
    Example usage of the bomb events transformation pipeline.
    """
    # This would be called from your main transformation script
    pass


if __name__ == "__main__":
    main()
