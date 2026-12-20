import logging
import sys
from copy import deepcopy
from datetime import date
from typing import Dict, Iterable, Optional, List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, max as _max, current_timestamp, lit, to_date

from delta.tables import DeltaTable

from .config_loader import load_config
from .pipeline_logger import PipelineLogger
from .base_pipeline import (
    KillEventsPipeline,
    DamageEventsPipeline,
    FlashEventsPipeline,
    GrenadeEventsPipeline,
    WeaponFireEventsPipeline,
    EconomyEventsPipeline,
    PlayerStatesPipeline,
    PlayerEventStatesPipeline,
    EventStateAvailabilityPipeline,
    TeamStatesPipeline,
    TeamEventStatesPipeline,
    EventIndexPipeline,
    BombEventsPipeline,
    RoundEventsPipeline,
    FreezeEventsPipeline,
)

LOGGER = logging.getLogger(__name__)

PIPELINE_REGISTRY = {
    "kill_events": KillEventsPipeline,
    "damage_events": DamageEventsPipeline,
    "flash_events": FlashEventsPipeline,
    "grenade_events": GrenadeEventsPipeline,
    "weapon_fire_events": WeaponFireEventsPipeline,
    "economy_events": EconomyEventsPipeline,
    "player_states": PlayerStatesPipeline,
    "player_event_states": PlayerEventStatesPipeline,
    "event_state_availability": EventStateAvailabilityPipeline,
    "team_states": TeamStatesPipeline,
    "team_event_states": TeamEventStatesPipeline,
    "event_index": EventIndexPipeline,
    "bomb_events": BombEventsPipeline,
    "round_events": RoundEventsPipeline,
    "freeze_events": FreezeEventsPipeline,
}

CDF_META_COLUMNS = ["_change_type", "_commit_version", "_commit_timestamp"]


def _configure_logging() -> None:
    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(
            level=logging.INFO,
            stream=sys.stdout,
            format="%(asctime)s %(levelname)s %(name)s - %(message)s",
        )
    else:
        root.setLevel(logging.INFO)


def _parse_iso_date(value: Optional[str], field_name: str) -> Optional[str]:
    if value is None:
        return None
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise ValueError(
            f"Invalid {field_name}='{value}'. Expected YYYY-MM-DD."
        ) from exc


def _resolve_date_window(
    match_date: Optional[str] = None,
    match_date_from: Optional[str] = None,
    match_date_to: Optional[str] = None,
) -> tuple[Optional[str], Optional[str], str]:
    if match_date is not None and (match_date_from is not None or match_date_to is not None):
        raise ValueError(
            "Use either match_date or match_date_from/match_date_to, not both."
        )

    if match_date is not None:
        single_date = _parse_iso_date(match_date, "match_date")
        return single_date, single_date, single_date

    start_date = _parse_iso_date(match_date_from, "match_date_from")
    end_date = _parse_iso_date(match_date_to, "match_date_to")

    if start_date is None and end_date is None:
        today = date.today().isoformat()
        return today, today, today

    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError(
            f"Invalid date window: match_date_from ({start_date}) > match_date_to ({end_date})"
        )

    if start_date is not None and end_date is not None:
        batch_id = f"{start_date}_to_{end_date}"
    elif start_date is not None:
        batch_id = f"{start_date}_to_latest"
    else:
        batch_id = f"earliest_to_{end_date}"

    return start_date, end_date, batch_id


def _prepare_config_for_output(config, output_format: str, output_path: Optional[str]):
    prepared_config = deepcopy(config)

    if output_format == "configured":
        return prepared_config

    if output_format == "local":
        prepared_config.delta.silver_base_path = None
        return prepared_config

    if output_format == "minio":
        if output_path:
            prepared_config.delta.silver_base_path = output_path.rstrip("/")
        return prepared_config

    raise ValueError(
        f"Unsupported output_format='{output_format}'. Expected one of: configured, local, minio."
    )


def _read_bronze_snapshot(spark: SparkSession, config, entity_name: str) -> tuple[DataFrame, str]:
    bronze_table = config.get_bronze_table_name(entity_name)
    bronze_path = config.get_bronze_table_path(entity_name)
    try:
        return spark.table(bronze_table), bronze_table
    except Exception:
        return spark.read.format("delta").load(bronze_path), bronze_path


def _resolve_offsets_table(config) -> str:
    catalog = config.cdf.offsets_catalog or config.delta.catalog
    schema = config.cdf.offsets_schema
    table = config.cdf.offsets_table
    return config._qualify_name(catalog, schema, table)


def _ensure_offsets_table(spark: SparkSession, full_table_name: str) -> None:
    parts = full_table_name.split(".")
    if len(parts) == 3:
        catalog, schema, _ = parts
        schema_name = f"{catalog}.{schema}"
    elif len(parts) == 2:
        schema, _ = parts
        schema_name = schema
    else:
        raise ValueError(f"Expected a 2-part or 3-part table name, got: {full_table_name}")

    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    except Exception as exc:
        LOGGER.warning("Failed to ensure schema %s: %s", schema_name, exc)

    create_stmt = (
        "CREATE TABLE IF NOT EXISTS "
        f"{full_table_name} ("
        "pipeline_name STRING, "
        "entity_name STRING, "
        "last_version BIGINT, "
        "updated_at TIMESTAMP"
        ") USING DELTA"
    )
    spark.sql(create_stmt)


def _get_last_version(
    spark: SparkSession,
    full_table_name: str,
    pipeline_name: str,
    entity_name: str,
) -> Optional[int]:
    if not spark.catalog.tableExists(full_table_name):
        return None

    df = (
        spark.table(full_table_name)
        .filter(col("pipeline_name") == pipeline_name)
        .filter(col("entity_name") == entity_name)
        .orderBy(col("updated_at").desc())
        .limit(1)
    )

    rows = df.collect()
    if not rows:
        return None
    return rows[0]["last_version"]


def _update_last_version(
    spark: SparkSession,
    full_table_name: str,
    pipeline_name: str,
    entity_name: str,
    last_version: int,
) -> None:
    payload = {
        "pipeline_name": pipeline_name,
        "entity_name": entity_name,
        "last_version": int(last_version),
    }
    df = spark.createDataFrame([payload]).withColumn("updated_at", current_timestamp())
    df.write.format("delta").mode("append").saveAsTable(full_table_name)


def _ensure_match_date_column(df: DataFrame, label: str) -> DataFrame:
    """Ensure match_date exists as a date column."""
    if "match_date" in df.columns:
        return df.withColumn("match_date", to_date(col("match_date")))
    if "match_datetime" in df.columns:
        return df.withColumn("match_date", to_date(col("match_datetime")))
    raise ValueError(f"match_date missing in {label}; cannot write without match_date")


def collect_match_dates(df: DataFrame) -> List[str]:
    """Collect sorted unique match_date values from a DataFrame."""
    normalized = _ensure_match_date_column(df, "input dataframe")
    rows = (
        normalized.select("match_date")
        .where(col("match_date").isNotNull())
        .distinct()
        .orderBy("match_date")
        .collect()
    )
    dates: List[str] = []
    for row in rows:
        value = row["match_date"]
        dates.append(value.isoformat() if hasattr(value, "isoformat") else str(value))
    return dates


def _ensure_silver_schema_exists(spark: SparkSession, config) -> None:
    catalog = config.delta.catalog
    schema = config.delta.silver_schema
    schema_name = config._qualify_name(catalog, schema)
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    except Exception as exc:
        LOGGER.warning("Failed to ensure schema %s: %s", schema_name, exc)

def _is_empty_df(df: DataFrame) -> bool:
    try:
        return df.isEmpty()
    except Exception as exc:
        LOGGER.warning("Failed to check DataFrame emptiness with isEmpty(): %s", exc)
        try:
            return len(df.take(1)) == 0
        except Exception as fallback_exc:
            LOGGER.warning("Fallback emptiness check failed: %s", fallback_exc)
            return False


def _write_silver_table(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    config,
    entity_config,
    merge_keys_override: Optional[List[str]] = None,
    replace_partitions: bool = False,
) -> None:
    _ensure_silver_schema_exists(spark, config)

    silver_table_name = config.get_silver_table_name(table_name)
    silver_table_path = config.get_silver_table_path(table_name)
    merge_keys = merge_keys_override or entity_config.merge_keys

    if not merge_keys:
        raise ValueError(f"Missing merge_keys for {table_name}; cannot perform idempotent merge")

    if "map_partition" not in df.columns:
        raise ValueError(
            f"map_partition missing from {table_name} batch; "
            "merge keys require map_partition for multi-map matches"
        )

    missing_keys = [key for key in merge_keys if key not in df.columns]
    if missing_keys:
        raise ValueError(
            f"Merge keys missing from {table_name} batch: {missing_keys}"
        )

    def _delta_path_exists() -> bool:
        return bool(silver_table_path) and DeltaTable.isDeltaTable(spark, silver_table_path)

    def _register_table_if_needed(replace_existing: bool = False) -> None:
        if not silver_table_path:
            return

        if replace_existing:
            _drop_table_registration_if_exists()

        if spark.catalog.tableExists(silver_table_name):
            return

        escaped_path = silver_table_path.replace("'", "''")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {silver_table_name} "
            f"USING DELTA LOCATION '{escaped_path}'"
        )

    def _write_delta_output(writer) -> None:
        if silver_table_path:
            writer.save(silver_table_path)
            _register_table_if_needed()
            return
        writer.saveAsTable(silver_table_name)

    def _drop_table_registration_if_exists() -> None:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {silver_table_name}")
        except Exception as exc:
            LOGGER.warning(
                "Failed to drop stale registration for %s: %s",
                silver_table_name,
                exc,
            )

    def _read_target_schema():
        if spark.catalog.tableExists(silver_table_name):
            return spark.table(silver_table_name).schema
        if _delta_path_exists():
            return spark.read.format("delta").load(silver_table_path).schema
        raise ValueError(f"Target schema for {silver_table_name} is unavailable")

    def _align_batch_to_target_schema(source_df: DataFrame) -> DataFrame:
        try:
            target_schema = _read_target_schema()
        except Exception as exc:
            LOGGER.warning(
                "Failed to read target schema for %s; skipping source alignment: %s",
                silver_table_name,
                exc,
            )
            return source_df

        aligned_df = source_df
        source_columns = set(source_df.columns)
        missing_target_columns = [
            field for field in target_schema.fields if field.name not in source_columns
        ]
        for field in missing_target_columns:
            LOGGER.warning(
                "Source batch for %s is missing target column %s; adding typed null",
                silver_table_name,
                field.name,
            )
            aligned_df = aligned_df.withColumn(field.name, lit(None).cast(field.dataType))

        return aligned_df

    def _apply_write_repartition(source_df: DataFrame) -> DataFrame:
        repartition_columns = list(getattr(entity_config, "write_repartition_columns", []) or [])
        repartition_partitions = getattr(entity_config, "write_repartition_partitions", None)
        if not repartition_columns:
            return source_df

        missing_columns = [column for column in repartition_columns if column not in source_df.columns]
        if missing_columns:
            LOGGER.warning(
                "Skipping write repartition for %s; missing columns: %s",
                silver_table_name,
                missing_columns,
            )
            return source_df

        if repartition_partitions:
            LOGGER.info(
                "Write repartitioning %s to %s partitions by %s",
                silver_table_name,
                repartition_partitions,
                repartition_columns,
            )
            return source_df.repartition(repartition_partitions, *repartition_columns)

        LOGGER.info(
            "Write repartitioning %s by %s",
            silver_table_name,
            repartition_columns,
        )
        return source_df.repartition(*repartition_columns)

    def _resolve_date_batch_write_mode() -> str:
        return (
            getattr(entity_config, "date_batch_write_mode", None)
            or getattr(config.cdf, "date_batch_write_mode_default", "by_day")
        )

    def _build_match_date_replace_where(source_df: DataFrame) -> str:
        touched_dates = collect_match_dates(source_df)
        if not touched_dates:
            raise ValueError(
                f"Cannot build replaceWhere predicate for {silver_table_name}: no match_date values"
            )
        predicates = [f"match_date = DATE '{day}'" for day in touched_dates]
        return " OR ".join(predicates)

    def _overwrite_touched_match_date_partitions(source_df: DataFrame, table_exists: bool) -> None:
        if "match_date" not in source_df.columns:
            raise ValueError(
                f"match_date missing from {table_name} batch; partition overwrite requires match_date"
            )

        touched_dates = collect_match_dates(source_df)
        if not touched_dates:
            LOGGER.info(
                "Skipping partition overwrite for %s: no match_date values in batch",
                silver_table_name,
            )
            return

        is_initial_write = not table_exists
        for index, day in enumerate(touched_dates):
            day_df = source_df.where(col("match_date") == lit(day))
            day_df = _apply_write_repartition(day_df)
            writer = (
                day_df.write.format("delta")
                .mode("overwrite")
                .option("mergeSchema", "true")
            )
            if is_initial_write and index == 0:
                writer = writer.option("overwriteSchema", "true")
            else:
                writer = writer.option("replaceWhere", f"match_date = DATE '{day}'")
            if entity_config.partition_columns:
                writer = writer.partitionBy(*entity_config.partition_columns)
            _write_delta_output(writer)
            LOGGER.info(
                "Overwrote %s partition for match_date=%s",
                silver_table_name,
                day,
            )

    def _overwrite_match_date_window(source_df: DataFrame, table_exists: bool) -> None:
        if "match_date" not in source_df.columns:
            raise ValueError(
                f"match_date missing from {table_name} batch; partition overwrite requires match_date"
            )

        touched_dates = collect_match_dates(source_df)
        if not touched_dates:
            LOGGER.info(
                "Skipping window overwrite for %s: no match_date values in batch",
                silver_table_name,
            )
            return

        source_df = _apply_write_repartition(source_df)
        writer = (
            source_df.write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
        )
        if table_exists:
            writer = writer.option("replaceWhere", _build_match_date_replace_where(source_df))
        else:
            writer = writer.option("overwriteSchema", "true")
        if entity_config.partition_columns:
            writer = writer.partitionBy(*entity_config.partition_columns)
        _write_delta_output(writer)
        LOGGER.info(
            "Overwrote %s window for match_dates=%s",
            silver_table_name,
            touched_dates,
        )

    def _write_replace_partitions(source_df: DataFrame, table_exists: bool) -> None:
        write_mode = _resolve_date_batch_write_mode()
        if write_mode == "whole_window":
            _overwrite_match_date_window(source_df, table_exists=table_exists)
            return
        _overwrite_touched_match_date_partitions(source_df, table_exists=table_exists)

    def _initialize_table(drop_existing: bool = False) -> None:
        if drop_existing:
            _drop_table_registration_if_exists()
        writer = (
            df.write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .option("overwriteSchema", "true")
        )
        if entity_config.partition_columns:
            writer = writer.partitionBy(*entity_config.partition_columns)
        _write_delta_output(writer)

    def _table_schema_is_valid() -> bool:
        try:
            schema = _read_target_schema()
        except Exception as exc:
            message = str(exc)
            if "DELTA_SCHEMA_NOT_SET" in message:
                return False
            LOGGER.warning("Failed to read schema for %s: %s", silver_table_name, exc)
            return False
        return bool(getattr(schema, "fields", []))

    if not spark.catalog.tableExists(silver_table_name) and _delta_path_exists():
        LOGGER.info(
            "Registering existing Delta path for %s from %s",
            silver_table_name,
            silver_table_path,
        )
        _register_table_if_needed()

    if not spark.catalog.tableExists(silver_table_name):
        LOGGER.info("Creating new Delta table %s", silver_table_name)
        if replace_partitions:
            _write_replace_partitions(df, table_exists=False)
        else:
            _initialize_table()
        return

    if not _table_schema_is_valid():
        LOGGER.warning("Delta schema missing for %s; reinitializing table", silver_table_name)
        if replace_partitions:
            _drop_table_registration_if_exists()
            _write_replace_partitions(df, table_exists=False)
        else:
            _initialize_table(drop_existing=True)
        return

    df = _align_batch_to_target_schema(df)
    if replace_partitions:
        _write_replace_partitions(df, table_exists=True)
        return

    if silver_table_path and _delta_path_exists():
        delta_table = DeltaTable.forPath(spark, silver_table_path)
    else:
        delta_table = DeltaTable.forName(spark, silver_table_name)
    merge_predicates = [f"t.`{key}` = s.`{key}`" for key in merge_keys]

    # For date-batch runs, include partition predicate in ON clause when available.
    # This helps Delta prune target partitions/files during merge.
    if "match_date" not in merge_keys and "match_date" in df.columns:
        try:
            target_columns = set(spark.table(silver_table_name).columns)
        except Exception as exc:
            LOGGER.warning(
                "Could not read target columns for %s; skipping match_date merge predicate: %s",
                silver_table_name,
                exc,
            )
            target_columns = set()

        if "match_date" in target_columns:
            merge_predicates.append("t.`match_date` = s.`match_date`")
            LOGGER.info(
                "Added match_date predicate to merge condition for %s",
                silver_table_name,
            )

    merge_condition = " AND ".join(merge_predicates)
    (
        delta_table.alias("t")
        .merge(df.alias("s"), merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def run_cdf_batch_pipeline(
    config_path: str,
    entities: Optional[Iterable[str]] = None,
    offsets_table: Optional[str] = None,
    spark: Optional[SparkSession] = None,
    config=None,
    write_output: bool = True,
    output_format: str = "configured",
    output_path: Optional[str] = None,
) -> Dict[str, DataFrame]:
    """
    Batch ETL pipeline using Delta Change Data Feed.

    Returns a mapping of entity name to transformed DataFrame.
    """
    _configure_logging()
    spark = spark or SparkSession.builder.getOrCreate()
    config = config or load_config(config_path)
    config = _prepare_config_for_output(config, output_format=output_format, output_path=output_path)

    if not config.cdf.enabled:
        raise ValueError("CDF pipeline is disabled in config.cdf.enabled")

    entities_to_run = list(entities) if entities is not None else config.get_enabled_entities()
    offsets_table_name = offsets_table or _resolve_offsets_table(config)
    _ensure_offsets_table(spark, offsets_table_name)

    pipeline_logger = PipelineLogger(spark, config)
    results: Dict[str, DataFrame] = {}

    for entity_name in entities_to_run:
        if entity_name not in config.entities:
            raise ValueError(f"Unknown entity: {entity_name}")

        entity_config = config.get_entity_config(entity_name)
        if entities is None and not entity_config.enabled:
            LOGGER.info("Skipping %s (disabled in config)", entity_name)
            continue
        if entities is not None and not entity_config.enabled:
            LOGGER.warning("Entity %s is disabled in config but will be processed", entity_name)

        pipeline_class = PIPELINE_REGISTRY.get(entity_name)
        if not pipeline_class:
            raise ValueError(f"No pipeline class registered for {entity_name}")

        pipeline = pipeline_class(spark, config)
        bronze_table = config.get_bronze_table_name(entity_name)

        last_version = _get_last_version(spark, offsets_table_name, config.name, entity_name)
        if last_version is None:
            starting_version = config.cdf.starting_version or 0
        else:
            starting_version = last_version + 1

        LOGGER.info(
            "Reading CDF for %s from %s startingVersion=%s",
            entity_name,
            bronze_table,
            starting_version,
        )

        changes_raw = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", starting_version)
            .table(bronze_table)
        )

        if changes_raw.isEmpty():
            LOGGER.info("No CDF changes for %s", entity_name)
            continue

        max_version = changes_raw.agg(_max(col("_commit_version")).alias("max_version")).collect()[0][
            "max_version"
        ]

        change_types = config.cdf.change_types or []
        if change_types and "_change_type" in changes_raw.columns:
            changes_df = changes_raw.filter(col("_change_type").isin(change_types))
        else:
            changes_df = changes_raw

        if changes_df.isEmpty():
            LOGGER.info(
                "CDF changes for %s contain no rows after change_type filter %s; advancing offset",
                entity_name,
                change_types,
            )
            _update_last_version(spark, offsets_table_name, config.name, entity_name, max_version)
            continue

        drop_cols = [c for c in CDF_META_COLUMNS if c in changes_df.columns]
        base_df = changes_df.drop(*drop_cols) if drop_cols else changes_df

        try:
            if entity_name == "bomb_events":
                LOGGER.info("Running bomb_events transform pipeline")
                collect_stats = pipeline._should_collect_stats(base_df)

                df = pipeline.apply_repartition(base_df)
                df = pipeline.apply_authoritative_steam_id_repairs(df)
                df = pipeline.apply_configured_deduplication(df)
                df, _ = pipeline.dq_manager.process_entity_data_quality(
                    df,
                    entity_name,
                    collect_stats=collect_stats,
                )
                df = pipeline.apply_enum_mappings(df)
                df = pipeline.apply_calculated_fields(df)
                df = pipeline.apply_enrichment(df)
                df = pipeline.add_metadata(df)

                from ..bomb_pickup_drop import transform_bomb_pickup_drop
                from ..bomb_plant_events import transform_bomb_plant_events
                from ..bomb_defuses import transform_bomb_defuses

                bomb_pickup_drop_events_df = pipeline.add_metadata(
                    transform_bomb_pickup_drop(df, tick_rate=64.0)
                )
                if write_output:
                    _write_silver_table(
                        spark,
                        bomb_pickup_drop_events_df,
                        "bomb_pickup_drop_events",
                        config,
                        entity_config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "tick",
                            "player_steam_id",
                            "event_type",
                        ],
                        replace_partitions=True,
                    )

                bomb_plant_events_df = pipeline.add_metadata(
                    transform_bomb_plant_events(df, tick_rate=64.0)
                )
                if write_output:
                    _write_silver_table(
                        spark,
                        bomb_plant_events_df,
                        "bomb_plant_events",
                        config,
                        entity_config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "plant_attempt_id",
                            "event_type",
                        ],
                        replace_partitions=True,
                    )

                bomb_defuses_df = pipeline.add_metadata(
                    transform_bomb_defuses(df, tick_rate=64.0)
                )
                if write_output:
                    _write_silver_table(
                        spark,
                        bomb_defuses_df,
                        "bomb_defuses",
                        config,
                        entity_config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "plant_attempt_id",
                            "event_type",
                            "player_steam_id",
                        ],
                        replace_partitions=True,
                    )
            else:
                LOGGER.info("Running pipeline transform for %s", entity_name)
                silver_df = pipeline.transform(base_df)
                if write_output:
                    _write_silver_table(
                        spark,
                        silver_df,
                        entity_name,
                        config,
                        entity_config,
                        replace_partitions=True,
                    )

            pipeline.log_pipeline_event(status="success")
            _update_last_version(spark, offsets_table_name, config.name, entity_name, max_version)
            results[entity_name] = df if entity_name == "bomb_events" else silver_df
        except Exception as exc:
            LOGGER.exception("CDF batch failed for %s: %s", entity_name, exc)
            pipeline.log_pipeline_event(status="failed", error_message=str(exc))
            raise

    return results


def run_date_batch_pipeline(
    config_path: str,
    match_date: Optional[str] = None,
    match_date_from: Optional[str] = None,
    match_date_to: Optional[str] = None,
    entities: Optional[Iterable[str]] = None,
    spark: Optional[SparkSession] = None,
    config=None,
    write_output: bool = True,
    output_format: str = "configured",
    output_path: Optional[str] = None,
) -> Dict[str, DataFrame]:
    """
    Batch ETL pipeline that processes a match_date window using set-based filtering.

    Args:
        config_path: Pipeline config path
        match_date: ISO date string (YYYY-MM-DD) for a single-date run.
            Mutually exclusive with match_date_from/match_date_to.
        match_date_from: ISO date string (YYYY-MM-DD) lower bound (inclusive).
        match_date_to: ISO date string (YYYY-MM-DD) upper bound (inclusive).
        entities: Optional list of entities to process

    Returns:
        Mapping of entity name to transformed DataFrame
    """

    _configure_logging()
    spark = spark or SparkSession.builder.getOrCreate()
    config = config or load_config(config_path)
    config = _prepare_config_for_output(config, output_format=output_format, output_path=output_path)

    entities_to_run = list(entities) if entities is not None else config.get_enabled_entities()
    start_date, end_date, batch_id = _resolve_date_window(
        match_date=match_date,
        match_date_from=match_date_from,
        match_date_to=match_date_to,
    )

    pipeline_logger = PipelineLogger(spark, config)
    results: Dict[str, DataFrame] = {}

    for entity_name in entities_to_run:
        if entity_name not in config.entities:
            raise ValueError(f"Unknown entity: {entity_name}")

        entity_config = config.get_entity_config(entity_name)
        if entities is None and not entity_config.enabled:
            LOGGER.info("Skipping %s (disabled in config)", entity_name)
            continue
        if entities is not None and not entity_config.enabled:
            LOGGER.warning("Entity %s is disabled in config but will be processed", entity_name)

        pipeline_class = PIPELINE_REGISTRY.get(entity_name)
        if not pipeline_class:
            raise ValueError(f"No pipeline class registered for {entity_name}")

        pipeline = pipeline_class(spark, config)
        bronze_source_label = config.get_bronze_table_name(entity_name)

        LOGGER.info(
            "Reading %s for match_date window start=%s end=%s",
            bronze_source_label,
            start_date,
            end_date,
        )

        df, bronze_source_label = _read_bronze_snapshot(spark, config, entity_name)
        if "match_date" not in df.columns and "match_datetime" in df.columns:
            df = df.withColumn("match_date", to_date(col("match_datetime")))

        if "match_date" not in df.columns:
            raise ValueError(
                f"match_date missing from {bronze_source_label}; "
                "date-based processing requires match_date"
            )

        if start_date is not None and end_date is not None:
            base_df = df.filter((col("match_date") >= lit(start_date)) & (col("match_date") <= lit(end_date)))
        elif start_date is not None:
            base_df = df.filter(col("match_date") >= lit(start_date))
        elif end_date is not None:
            base_df = df.filter(col("match_date") <= lit(end_date))
        else:
            # Unreachable due to _resolve_date_window defaults; keeps intent explicit.
            base_df = df

        if _is_empty_df(base_df):
            LOGGER.info(
                "No rows for %s in match_date window start=%s end=%s",
                entity_name,
                start_date,
                end_date,
            )
            continue

        try:
            if entity_name == "bomb_events":
                LOGGER.info("Running bomb_events transform pipeline")
                collect_stats = pipeline._should_collect_stats(base_df)

                df = pipeline.apply_repartition(base_df)
                df = pipeline.apply_authoritative_steam_id_repairs(df)
                df = pipeline.apply_configured_deduplication(df)
                df, _ = pipeline.dq_manager.process_entity_data_quality(
                    df,
                    entity_name,
                    collect_stats=collect_stats,
                )
                df = pipeline.apply_enum_mappings(df)
                df = pipeline.apply_calculated_fields(df)
                df = pipeline.apply_enrichment(df)
                df = pipeline.add_metadata(df)

                from ..bomb_pickup_drop import transform_bomb_pickup_drop
                from ..bomb_plant_events import transform_bomb_plant_events
                from ..bomb_defuses import transform_bomb_defuses

                bomb_pickup_drop_events_df = pipeline.add_metadata(
                    transform_bomb_pickup_drop(df, tick_rate=64.0)
                )
                if write_output:
                    _write_silver_table(
                        spark,
                        bomb_pickup_drop_events_df,
                        "bomb_pickup_drop_events",
                        config,
                        entity_config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "tick",
                            "player_steam_id",
                            "event_type",
                        ],
                        replace_partitions=True,
                    )

                bomb_plant_events_df = pipeline.add_metadata(
                    transform_bomb_plant_events(df, tick_rate=64.0)
                )
                if write_output:
                    _write_silver_table(
                        spark,
                        bomb_plant_events_df,
                        "bomb_plant_events",
                        config,
                        entity_config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "plant_attempt_id",
                            "event_type",
                        ],
                        replace_partitions=True,
                    )

                bomb_defuses_df = pipeline.add_metadata(
                    transform_bomb_defuses(df, tick_rate=64.0)
                )
                if write_output:
                    _write_silver_table(
                        spark,
                        bomb_defuses_df,
                        "bomb_defuses",
                        config,
                        entity_config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "plant_attempt_id",
                            "event_type",
                            "player_steam_id",
                        ],
                        replace_partitions=True,
                    )
            else:
                LOGGER.info("Running pipeline transform for %s", entity_name)
                silver_df = pipeline.transform(base_df)
                if write_output:
                    _write_silver_table(
                        spark,
                        silver_df,
                        entity_name,
                        config,
                        entity_config,
                        replace_partitions=True,
                    )

            pipeline.log_pipeline_event(status="success", batch_id=batch_id)
            results[entity_name] = df if entity_name == "bomb_events" else silver_df
        except Exception as exc:
            LOGGER.exception("Date batch failed for %s: %s", entity_name, exc)
            pipeline.log_pipeline_event(status="failed", batch_id=batch_id, error_message=str(exc))
            raise

    return results
