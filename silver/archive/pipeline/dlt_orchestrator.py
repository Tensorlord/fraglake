"""
Databricks Delta Live Tables Orchestrator
Main entry point for Bronze-to-Silver transformation pipeline
Uses Databricks Auto Loader for idempotent incremental processing
"""

def _require_dlt():
    try:
        import dlt
        return dlt
    except ImportError as exc:
        raise RuntimeError(
            "DLT module is not supported on this cluster. "
            "Use create_autoloader_pipeline for non-DLT execution."
        ) from exc

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from typing import Dict, List, Any, Optional
import logging
from datetime import datetime
import sys

from .config_loader import PipelineConfig, load_config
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
    FreezeEventsPipeline
)

logger = logging.getLogger(__name__)


class SilverLayerOrchestrator:
    """
    Orchestrates the bronze-to-silver transformation pipeline
    Uses Databricks Delta Live Tables with Auto Loader
    """

    # Pipeline registry - maps entity names to pipeline classes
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
        "freeze_events": FreezeEventsPipeline
    }

    def __init__(self, config_path: str = None):
        """
        Initialize orchestrator

        Args:
            config_path: Path to config.yaml file (optional)
        """
        # Load configuration
        if config_path is None:
            # Default config path
            import os
            config_path = os.path.join(
                os.path.dirname(__file__),
                "config.yaml"
            )

        self.config = load_config(config_path)
        self.spark = None  # Will be initialized by DLT

        logger.info(
            f"Silver Layer Orchestrator initialized: "
            f"{self.config.name} v{self.config.version}"
        )

    def create_bronze_view(self, table_name: str):
        """
        Create DLT view for bronze table (used by all entity tables)

        This view is created ONCE and cached, avoiding multiple reads

        Args:
            table_name: Bronze table name (without schema/catalog)
        """
        bronze_table = self.config.get_bronze_table_name(table_name)
        dlt = _require_dlt()

        @dlt.view(
            name=f"{table_name}_bronze",
            comment=f"Bronze layer data for {table_name} - cached for reuse"
        )
        def bronze_view():
            """
            Read bronze table once for downstream silver tables
            Uses Delta Lake for ACID properties and time travel
            """
            spark = dlt.spark()

            logger.info(f"Creating bronze view for {table_name}")

            df = dlt.read_stream(bronze_table)

            # Add metadata for tracking
            from pyspark.sql.functions import current_timestamp, lit
            df = df.withColumn("_bronze_read_timestamp", current_timestamp())
            df = df.withColumn("_source_table", lit(bronze_table))

            logger.info(f"Bronze view created for {table_name}")

            return df

        return bronze_view

    def create_silver_table(self, table_name: str):
        """
        Create DLT table for silver layer transformation

        Args:
            table_name: Entity table name
        """
        if table_name not in self.PIPELINE_REGISTRY:
            raise ValueError(f"Unknown entity: {table_name}")

        entity_config = self.config.get_entity_config(table_name)
        dlt = _require_dlt()

        if not entity_config.enabled:
            logger.info(f"Skipping {table_name} (disabled in config)")
            return None

        # Get pipeline class
        pipeline_class = self.PIPELINE_REGISTRY[table_name]
        if table_name == "bomb_events":
            from ..bomb_pickup_drop import transform_bomb_pickup_drop
            from ..bomb_plant_events import transform_bomb_plant_events
            from ..bomb_defuses import transform_bomb_defuses

            dlt.create_streaming_table(
                name="bomb_pickup_drop_events",
                comment="Silver layer transformed data for bomb_pickup_drop_events",
                partition_cols=entity_config.partition_columns,
                table_properties={
                    "quality": "silver",
                    "pipelines.autoOptimize.managed": "true" if self.config.delta.optimize_write else "false",
                    "delta.autoOptimize.optimizeWrite": "true" if self.config.delta.optimize_write else "false",
                    "delta.autoOptimize.autoCompact": "true" if self.config.delta.auto_optimize else "false"
                }
            )
            dlt.create_streaming_table(
                name="bomb_plant_events",
                comment="Silver layer transformed data for bomb_plant_events",
                partition_cols=entity_config.partition_columns,
                table_properties={
                    "quality": "silver",
                    "pipelines.autoOptimize.managed": "true" if self.config.delta.optimize_write else "false",
                    "delta.autoOptimize.optimizeWrite": "true" if self.config.delta.optimize_write else "false",
                    "delta.autoOptimize.autoCompact": "true" if self.config.delta.auto_optimize else "false"
                }
            )
            dlt.create_streaming_table(
                name="bomb_defuses",
                comment="Silver layer transformed data for bomb_defuses",
                partition_cols=entity_config.partition_columns,
                table_properties={
                    "quality": "silver",
                    "pipelines.autoOptimize.managed": "true" if self.config.delta.optimize_write else "false",
                    "delta.autoOptimize.optimizeWrite": "true" if self.config.delta.optimize_write else "false",
                    "delta.autoOptimize.autoCompact": "true" if self.config.delta.auto_optimize else "false"
                }
            )

            @dlt.view(name="bomb_events_transformed")
            @dlt.expect_all_or_drop({
                "valid_data": "match_id IS NOT NULL"
            })
            def bomb_events_transformed():
                """
                Transform bronze data to a shared bomb_events base view.
                Applies: data quality filters, transformations
                """
                spark = dlt.spark()
                pipeline = pipeline_class(spark, self.config)
                bronze_df = dlt.read_stream("bomb_events_bronze")
                bronze_df = pipeline.apply_repartition(bronze_df)
                bronze_df = pipeline.apply_authoritative_steam_id_repairs(bronze_df)
                bronze_df = pipeline.apply_configured_deduplication(bronze_df)
                df, _ = pipeline.dq_manager.process_entity_data_quality(
                    bronze_df,
                    "bomb_events",
                    collect_stats=False
                )
                df = pipeline.apply_enum_mappings(df)
                df = pipeline.apply_calculated_fields(df)
                df = pipeline.apply_enrichment(df)
                return df

            @dlt.view(name="bomb_pickup_drop_events_updates")
            def bomb_pickup_drop_events_updates():
                spark = dlt.spark()
                pipeline = pipeline_class(spark, self.config)
                df = dlt.read_stream("bomb_events_transformed")
                df = transform_bomb_pickup_drop(df, tick_rate=64.0)
                return pipeline.add_metadata(df)

            @dlt.view(name="bomb_plant_events_updates")
            def bomb_plant_events_updates():
                spark = dlt.spark()
                pipeline = pipeline_class(spark, self.config)
                df = dlt.read_stream("bomb_events_transformed")
                df = transform_bomb_plant_events(df, tick_rate=64.0)
                return pipeline.add_metadata(df)

            @dlt.view(name="bomb_defuses_updates")
            def bomb_defuses_updates():
                spark = dlt.spark()
                pipeline = pipeline_class(spark, self.config)
                df = dlt.read_stream("bomb_events_transformed")
                df = transform_bomb_defuses(df, tick_rate=64.0)
                return pipeline.add_metadata(df)

            dlt.apply_changes(
                target="bomb_pickup_drop_events",
                source="bomb_pickup_drop_events_updates",
                keys=[
                    "match_id",
                    "map_partition",
                    "round_num",
                    "tick",
                    "player_steam_id",
                    "event_type"
                ],
                sequence_by=col("tick"),
                stored_as_scd_type=1,
                ignore_null_updates=True
            )
            dlt.apply_changes(
                target="bomb_plant_events",
                source="bomb_plant_events_updates",
                keys=[
                    "match_id",
                    "map_partition",
                    "round_num",
                    "plant_attempt_id",
                    "event_type"
                ],
                sequence_by=col("tick"),
                stored_as_scd_type=1,
                ignore_null_updates=True
            )
            dlt.apply_changes(
                target="bomb_defuses",
                source="bomb_defuses_updates",
                keys=[
                    "match_id",
                    "map_partition",
                    "round_num",
                    "plant_attempt_id",
                    "event_type",
                    "player_steam_id"
                ],
                sequence_by=col("tick"),
                stored_as_scd_type=1,
                ignore_null_updates=True
            )

            return None

        if not entity_config.merge_keys:
            raise ValueError(f"Missing merge_keys for {table_name}; cannot perform idempotent DLT apply_changes")
        if not entity_config.merge_sequence_by:
            raise ValueError(f"Missing merge_sequence_by for {table_name}; cannot perform idempotent DLT apply_changes")

        dlt.create_streaming_table(
            name=table_name,
            comment=f"Silver layer transformed data for {table_name}",
            partition_cols=entity_config.partition_columns,
            table_properties={
                "quality": "silver",
                "pipelines.autoOptimize.managed": "true" if self.config.delta.optimize_write else "false",
                "delta.autoOptimize.optimizeWrite": "true" if self.config.delta.optimize_write else "false",
                "delta.autoOptimize.autoCompact": "true" if self.config.delta.auto_optimize else "false"
            }
        )

        @dlt.view(name=f"{table_name}_silver_updates")
        @dlt.expect_all_or_drop({
            "valid_data": "match_id IS NOT NULL"
        })
        def silver_updates():
            """
            Transform bronze data to silver layer
            Applies: data quality filters, transformations, enrichment
            """
            spark = dlt.spark()

            logger.info(f"="*80)
            logger.info(f"Starting silver transformation for {table_name}")
            logger.info(f"="*80)

            # Initialize pipeline
            pipeline = pipeline_class(spark, self.config)

            try:
                bronze_df = dlt.read_stream(f"{table_name}_bronze")
                silver_df = pipeline.transform(bronze_df)

                # Log statistics
                stats = pipeline.get_statistics()
                logger.info(f"Pipeline statistics for {table_name}:")
                logger.info(f"  Steps completed: {stats['steps_completed']}")
                bronze_count = stats.get("bronze_record_count")
                silver_count = stats.get("silver_record_count")
                if isinstance(bronze_count, int):
                    logger.info(f"  Bronze records: {bronze_count:,}")
                else:
                    logger.info("  Bronze records: N/A")
                if isinstance(silver_count, int):
                    logger.info(f"  Silver records: {silver_count:,}")
                else:
                    logger.info("  Silver records: N/A")

                if 'data_quality' in stats:
                    dq = stats['data_quality']
                    logger.info(f"  Data quality removed: {dq.get('total_removed', 0):,} records "
                                f"({dq.get('total_removed_pct', 0):.2f}%)")

                if 'enrichment' in stats:
                    enrich = stats['enrichment']
                    if enrich.get('match_metadata_enriched'):
                        logger.info(f"  Match metadata enriched: {enrich.get('matches_enriched', 0)} matches")
                    if enrich.get('player_metadata_enriched'):
                        logger.info(f"  Player metadata enriched: {enrich.get('matched_players', 0):,} records")

                pipeline.log_pipeline_event(status="success")
                return silver_df

            except Exception as e:
                logger.error(f"Pipeline failed for {table_name}: {e}")
                pipeline.log_pipeline_event(status="failed", error_message=str(e))
                raise

        dlt.apply_changes(
            target=table_name,
            source=f"{table_name}_silver_updates",
            keys=entity_config.merge_keys,
            sequence_by=col(entity_config.merge_sequence_by),
            stored_as_scd_type=1,
            ignore_null_updates=True
        )

        return silver_updates

    def run(self):
        """
        Run the complete pipeline for all enabled entities
        This is the main entry point called by Databricks DLT
        """
        logger.info("="*100)
        logger.info(f"CS2 BRONZE-TO-SILVER TRANSFORMATION PIPELINE")
        logger.info(f"Pipeline: {self.config.name} v{self.config.version}")
        logger.info(f"Environment: {self.config.environment}")
        logger.info(f"Started at: {datetime.now().isoformat()}")
        logger.info("="*100)

        # Get enabled entities
        enabled_entities = self.config.get_enabled_entities()
        logger.info(f"Enabled entities: {', '.join(enabled_entities)}")
        logger.info(f"Total entities to process: {len(enabled_entities)}")

        # Create bronze views and silver tables for each entity
        for entity_name in enabled_entities:
            entity_config = self.config.get_entity_config(entity_name)
            try:
                logger.info(f"\nProcessing entity: {entity_name}")

                # Step 1: Create bronze view (read once, cache for reuse)
                self.create_bronze_view(entity_name)

                # Step 2: Create silver table (transformations)
                self.create_silver_table(entity_name)

                logger.info(f"{entity_name} pipeline registered successfully")

            except Exception as e:
                logger.error(f"Failed to register pipeline for {entity_name}: {e}")

                if entity_config.error_handling == "fail_fast":
                    logger.error("Fail-fast mode enabled, stopping pipeline")
                    raise
                else:
                    logger.warning(f"Continuing despite failure (best-effort mode)")

        logger.info("="*100)
        logger.info("PIPELINE REGISTRATION COMPLETE")
        logger.info(f"All DLT views and tables have been registered")
        logger.info(f"Databricks will now execute the pipeline incrementally")
        logger.info("="*100)


# =============================================================================
# DATABRICKS DLT ENTRY POINT
# =============================================================================

def create_pipeline(config_path: str = None):
    """
    Databricks DLT entry point
    Call this function from your Databricks DLT pipeline

    Usage in Databricks:
        # In your DLT pipeline notebook:
        from silver_transformations.pipeline.dlt_orchestrator import create_pipeline

        # Create and run pipeline
        create_pipeline("/path/to/config.yaml")
    """
    _require_dlt()
    orchestrator = SilverLayerOrchestrator(config_path)
    orchestrator.run()


# =============================================================================
# ALTERNATIVE: AUTO LOADER VERSION (for non-DLT environments)
# =============================================================================

def create_autoloader_pipeline(
    config_path: str = None,
    await_termination: bool = True,
    use_available_now: bool = True
):
    """
    Alternative entry point using Auto Loader without DLT.
    Uses foreachBatch to apply the existing batch transformations safely.

    Args:
        config_path: Path to config.yaml
        await_termination: Whether to block on streaming queries
        use_available_now: Use availableNow trigger to process new files then stop

    Returns:
        Dictionary of entity names to streaming queries
    """
    from pyspark.sql import SparkSession

    orchestrator = SilverLayerOrchestrator(config_path)
    spark = SparkSession.builder.getOrCreate()

    enabled_entities = orchestrator.config.get_enabled_entities()
    autoloader_config = orchestrator.config.bronze.autoloader or {}

    base_schema_location = autoloader_config.get("schema_location", "/tmp/schema/cs2_silver_pipeline")
    base_checkpoint_location = autoloader_config.get("checkpoint_location", "/tmp/checkpoints/cs2_silver_pipeline")
    schema_evolution = autoloader_config.get("cloud_files_schema_evolution", True)
    backfill_config = autoloader_config.get("backfill", {}) or {}
    backfill_enabled = bool(backfill_config.get("enabled", False))
    include_existing = (
        backfill_config.get("include_existing_files", True)
        if backfill_enabled
        else autoloader_config.get("include_existing_files", False)
    )
    use_cloud_files = autoloader_config.get("use_cloud_files", False)
    if backfill_enabled:
        checkpoint_suffix = backfill_config.get("checkpoint_suffix", "backfill")
        schema_suffix = backfill_config.get("schema_suffix", "backfill")
        run_id = backfill_config.get("run_id")
        if run_id:
            base_checkpoint_location = f"{base_checkpoint_location.rstrip('/')}/{checkpoint_suffix}/{run_id}"
            base_schema_location = f"{base_schema_location.rstrip('/')}/{schema_suffix}/{run_id}"
        else:
            base_checkpoint_location = f"{base_checkpoint_location.rstrip('/')}/{checkpoint_suffix}"
            base_schema_location = f"{base_schema_location.rstrip('/')}/{schema_suffix}"
        if "use_available_now" in backfill_config:
            use_available_now = bool(backfill_config.get("use_available_now"))

    queries = {}

    from contextlib import contextmanager

    @contextmanager
    def _statement_tag(tag: str):
        sc = getattr(spark, "sparkContext", None)
        if sc is None:
            yield
            return
        previous_tag = sc.getLocalProperty("spark.databricks.statementTag")
        sc.setLocalProperty("spark.databricks.statementTag", tag)
        sc.setJobGroup(tag, tag, interruptOnCancel=True)
        try:
            yield
        finally:
            sc.setLocalProperty("spark.databricks.statementTag", previous_tag)
            sc.clearJobGroup()

    def _ensure_silver_schema_exists():
        catalog = orchestrator.config.delta.catalog
        schema = orchestrator.config.delta.silver_schema
        try:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        except Exception as exc:
            logger.warning("Failed to ensure schema %s.%s: %s", catalog, schema, exc)

    def _log_df_schema(df, label, table_name):
        logger.info(
            "Preparing %s for %s: columns=%s schema=%s",
            label,
            table_name,
            df.columns,
            df.schema.simpleString()
        )

    def write_silver_table(df, table_name, entity_config, merge_keys_override=None):
        from delta.tables import DeltaTable

        _ensure_silver_schema_exists()

        silver_table_name = orchestrator.config.get_silver_table_name(table_name)
        silver_table_path = orchestrator.config.get_silver_table_path(table_name)
        merge_keys = merge_keys_override or entity_config.merge_keys

        _log_df_schema(df, "write", silver_table_name)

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

        def _initialize_table(drop_existing: bool = False):
            if drop_existing:
                try:
                    spark.sql(f"DROP TABLE IF EXISTS {silver_table_name}")
                except Exception as exc:
                    logger.warning("Failed to drop %s before reinit: %s", silver_table_name, exc)
            with _statement_tag(f"{table_name}.init"):
                writer = (
                    df.write.format("delta")
                    .mode("overwrite")
                    .option("mergeSchema", "true")
                    .option("overwriteSchema", "true")
                )
                if entity_config.partition_columns:
                    writer = writer.partitionBy(*entity_config.partition_columns)
                if silver_table_path:
                    writer = writer.option("path", silver_table_path)
                writer.saveAsTable(silver_table_name)

        def _table_schema_is_valid() -> bool:
            try:
                schema = spark.table(silver_table_name).schema
            except Exception as exc:
                message = str(exc)
                if "DELTA_SCHEMA_NOT_SET" in message:
                    return False
                logger.warning("Failed to read schema for %s: %s", silver_table_name, exc)
                return False
            return bool(getattr(schema, "fields", []))

        if not spark.catalog.tableExists(silver_table_name):
            logger.info("Creating new Delta table %s", silver_table_name)
            _initialize_table()
            return

        if not _table_schema_is_valid():
            logger.warning("Delta schema missing for %s; reinitializing table", silver_table_name)
            _initialize_table(drop_existing=True)
            return

        try:
            delta_table = DeltaTable.forName(spark, silver_table_name)
            merge_condition = " AND ".join([f"t.`{key}` = s.`{key}`" for key in merge_keys])
            with _statement_tag(f"{table_name}.merge"):
                (
                    delta_table.alias("t")
                    .merge(df.alias("s"), merge_condition)
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
                )
        except Exception as exc:
            message = str(exc)
            if "DELTA_SCHEMA_NOT_SET" in message:
                logger.warning(
                    "Delta schema missing for %s; reinitializing from incoming batch",
                    silver_table_name
                )
                print(
                    f"[WARN] Delta schema missing for {silver_table_name}; reinitializing table"
                )
                _initialize_table(drop_existing=True)
                return
            logger.exception("Failed to merge into %s: %s", silver_table_name, exc)
            print(
                f"[ERROR] Merge failed for {silver_table_name}: {exc}"
            )
            raise

    for entity_name in enabled_entities:
        entity_config = orchestrator.config.get_entity_config(entity_name)

        def process_batch(batch_df, batch_id, name=entity_name, config=entity_config):
            logger.info(
                "Batch start. entity=%s batch_id=%s postgres_enabled=%s match_enabled=%s player_enabled=%s",
                name,
                batch_id,
                orchestrator.config.postgres.enabled,
                orchestrator.config.postgres.enrich_with_match_metadata,
                orchestrator.config.postgres.enrich_with_player_metadata
            )
            if batch_df.isEmpty():
                logger.info(
                    "Skipping %s batch %s (no rows); PostgreSQL enrichment will not run",
                    name,
                    batch_id
                )
                return

            logger.info(f"Processing {name} batch {batch_id}")

            if name == "bomb_events":
                from ..bomb_pickup_drop import transform_bomb_pickup_drop
                from ..bomb_plant_events import transform_bomb_plant_events
                from ..bomb_defuses import transform_bomb_defuses

                pipeline = BombEventsPipeline(spark, orchestrator.config)

                try:
                    _log_df_schema(batch_df, "input", name)

                    df = pipeline.apply_repartition(batch_df)
                    df = pipeline.apply_authoritative_steam_id_repairs(df)
                    df = pipeline.apply_configured_deduplication(df)
                    df, _ = pipeline.dq_manager.process_entity_data_quality(df, name)
                    df = pipeline.apply_enum_mappings(df)
                    df = pipeline.apply_calculated_fields(df)
                    df = pipeline.apply_enrichment(df)

                    bomb_pickup_drop_events_df = transform_bomb_pickup_drop(df, tick_rate=64.0)
                    bomb_pickup_drop_events_df = pipeline.add_metadata(bomb_pickup_drop_events_df)
                    _log_df_schema(bomb_pickup_drop_events_df, "output", "bomb_pickup_drop_events")
                    write_silver_table(
                        bomb_pickup_drop_events_df,
                        "bomb_pickup_drop_events",
                        config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "tick",
                            "player_steam_id",
                            "event_type"
                        ],
                    )

                    bomb_plant_events_df = transform_bomb_plant_events(df, tick_rate=64.0)
                    bomb_plant_events_df = pipeline.add_metadata(bomb_plant_events_df)
                    _log_df_schema(bomb_plant_events_df, "output", "bomb_plant_events")
                    write_silver_table(
                        bomb_plant_events_df,
                        "bomb_plant_events",
                        config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "plant_attempt_id",
                            "event_type"
                        ],
                    )

                    bomb_defuses_df = transform_bomb_defuses(df, tick_rate=64.0)
                    bomb_defuses_df = pipeline.add_metadata(bomb_defuses_df)
                    _log_df_schema(bomb_defuses_df, "output", "bomb_defuses")
                    write_silver_table(
                        bomb_defuses_df,
                        "bomb_defuses",
                        config,
                        merge_keys_override=[
                            "match_id",
                            "map_partition",
                            "round_num",
                            "plant_attempt_id",
                            "event_type",
                            "player_steam_id"
                        ],
                    )

                    pipeline.log_pipeline_event(status="success", batch_id=batch_id)
                    return
                except Exception as exc:
                    logger.exception(
                        "Bomb events batch failed. entity=%s batch_id=%s error=%s",
                        name,
                        batch_id,
                        exc
                    )
                    print(
                        f"[ERROR] Bomb events batch failed. entity={name} batch_id={batch_id} error={exc}"
                    )
                    pipeline.log_pipeline_event(
                        status="failed",
                        batch_id=batch_id,
                        error_message=str(exc)
                    )
                    raise

            pipeline_class = orchestrator.PIPELINE_REGISTRY[name]
            module_name = getattr(pipeline_class, "__module__", None)
            module_file = None
            if module_name:
                module_obj = sys.modules.get(module_name)
                module_file = getattr(module_obj, "__file__", None)
            logger.info(
                "Pipeline class for %s: %s (module=%s file=%s)",
                name,
                pipeline_class,
                module_name,
                module_file
            )
            pipeline = pipeline_class(spark, orchestrator.config)

            try:
                _log_df_schema(batch_df, "input", name)
                silver_df = pipeline.transform(batch_df)
                write_silver_table(silver_df, name, config)
                pipeline.log_pipeline_event(status="success", batch_id=batch_id)
            except Exception as exc:
                logger.exception(
                    "Batch failed. entity=%s batch_id=%s error=%s",
                    name,
                    batch_id,
                    exc
                )
                print(
                    f"[ERROR] Batch failed. entity={name} batch_id={batch_id} error={exc}"
                )
                pipeline.log_pipeline_event(
                    status="failed",
                    batch_id=batch_id,
                    error_message=str(exc)
                )
                raise

        logger.info(f"Registering Auto Loader stream for {entity_name}")

        bronze_path = orchestrator.config.get_bronze_table_path(entity_name)
        schema_location = f"{base_schema_location.rstrip('/')}/{entity_name}"
        checkpoint_location = f"{base_checkpoint_location.rstrip('/')}/{entity_name}"

        if use_cloud_files:
            stream_df = (
                spark.readStream.format("cloudFiles")
                .option("cloudFiles.format", "delta")
                .option("cloudFiles.schemaLocation", schema_location)
                .option("cloudFiles.schemaEvolutionMode", "addNewColumns" if schema_evolution else "none")
                .option("cloudFiles.includeExistingFiles", str(include_existing).lower())
                .load(bronze_path)
            )
        else:
            stream_df = spark.readStream.format("delta").load(bronze_path)

        writer = (
            stream_df.writeStream
            .foreachBatch(process_batch)
            .option("checkpointLocation", checkpoint_location)
        )

        if use_available_now:
            writer = writer.trigger(availableNow=True)

        query = writer.start()

        queries[entity_name] = query

    if await_termination:
        for query in queries.values():
            query.awaitTermination()

    return queries
