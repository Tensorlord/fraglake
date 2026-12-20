"""
Base Pipeline Class for Silver Layer Transformations
Provides common functionality for all entity-specific pipelines
"""

from typing import Dict, List, Any, Optional, Tuple
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, when, expr, to_date, countDistinct, max as _max, row_number, coalesce, greatest, round as spark_round
from pyspark.sql.window import Window
import logging
import os

from .config_loader import PipelineConfig, EntityConfig
from .data_quality_unified import UnifiedDataQualityManager
from .postgres_enrichment import PostgresEnrichmentManager
from .postgres_reference_provider import PostgresReferenceProvider
from .pipeline_logger import PipelineLogger

# Import existing transformation functions
try:
    from ..enum_mappings import (
        TEAM_MAP,
        HIT_GROUP_MAP,
        BOMB_SITE_MAP,
        WEAPON_TYPE_MAP,
        WEAPON_CATEGORY_MAP,  # Not WEAPON_CLASS_MAP
        EQUIPMENT_CLASS_MAP,
        ROUND_END_REASON_MAP,
        GRENADE_TYPE_MAP,
    )
    from ..common import (
        transform_team_column,
        add_metadata_columns,
        calculate_quality_metrics,
    )
except ImportError:
    from enum_mappings import (
        TEAM_MAP,
        HIT_GROUP_MAP,
        BOMB_SITE_MAP,
        WEAPON_TYPE_MAP,
        WEAPON_CATEGORY_MAP,  # Not WEAPON_CLASS_MAP
        EQUIPMENT_CLASS_MAP,
        ROUND_END_REASON_MAP,
        GRENADE_TYPE_MAP,
    )
    from common import (
        transform_team_column,
        add_metadata_columns,
        calculate_quality_metrics,
    )

logger = logging.getLogger(__name__)


EVENT_ID_EXISTING_FACT_ENTITIES = {
    "kill_events",
    "damage_events",
    "flash_events",
    "grenade_events",
    "bomb_events",
    "round_events",
    "freeze_events",
}

STEAM_ID_REPAIR_KEY_COLUMNS = ["match_id", "map_partition", "match_date"]
AUTHORITATIVE_PLAYER_STATE_COLUMNS = [
    "match_id",
    "map_partition",
    "match_date",
    "player_name",
    "clan_name",
    "steam_id_64",
]
STEAM_ID_REPAIR_SPECS = {
    "kill_events": [
        {
            "field": "killer_steam_id",
            "name_col": "killer_name",
            "clan_col": "killer_clan_name",
        },
        {
            "field": "assister_steam_id",
            "name_col": "assister_name",
            "resolve_steam_from_player_states": True,
        },
    ],
    "damage_events": [
        {
            "field": "attacker_steam_id",
            "name_col": "attacker_name",
            "clan_col": "attacker_clan_name",
        },
    ],
    "bomb_events": [
        {
            "field": "player_steam_id",
            "name_col": "player_name",
            "clan_col": "player_clan_name",
        },
    ],
}


class BaseEntityPipeline:
    """
    Base class for entity-specific transformation pipelines
    Provides common transformation logic and orchestrates the pipeline flow
    """

    def __init__(
        self,
        spark: SparkSession,
        config: PipelineConfig,
        entity_name: str
    ):
        """
        Initialize base entity pipeline

        Args:
            spark: SparkSession
            config: PipelineConfig object
            entity_name: Entity name (e.g., 'kill_events')
        """
        self.spark = spark
        self.config = config
        self.entity_name = entity_name
        self.entity_config = config.get_entity_config(entity_name)

        # Propagate config for round_time behavior to transformation helpers.
        os.environ["CS2_USE_BRONZE_ROUND_TIME"] = str(self.config.use_bronze_round_time).lower()

        # Initialize managers
        self.dq_manager = UnifiedDataQualityManager(spark, config)
        self.enrichment_manager = PostgresEnrichmentManager(spark, config)
        self.reference_provider = PostgresReferenceProvider(spark, config)
        self.pipeline_logger = PipelineLogger(spark, config)

        # Transformation statistics
        self.stats = {
            "entity_name": entity_name,
            "steps_completed": [],
            "errors": []
        }
        self._match_metadata_df = None
        self._player_metadata_df = None
        self._authoritative_player_states_override = None
        self._authoritative_player_state_lookups = None
        self._start_time = None

        logger.info("BaseEntityPipeline source file: %s", __file__)
        logger.info(f"Initialized {self.__class__.__name__} for {entity_name}")

    def read_bronze(self) -> DataFrame:
        """
        Read bronze layer data for this entity

        Returns:
            Bronze DataFrame
        """
        bronze_table = self.config.get_bronze_table_name(self.entity_name)
        bronze_path = self.config.get_bronze_table_path(self.entity_name)

        logger.info(f"Reading bronze table: {bronze_table}")

        try:
            # Prefer registered Delta table; fallback to path
            try:
                df = self.spark.table(bronze_table)
            except Exception:
                df = self.spark.read.format("delta").load(bronze_path)

            if self._should_collect_stats(df):
                record_count = df.count()
                logger.info(f"Read {record_count:,} records from {bronze_table}")
                self.stats["bronze_record_count"] = record_count
            return df

        except Exception as e:
            logger.error(f"Error reading bronze data for {self.entity_name}: {e}")
            raise

    def apply_enum_mappings(self, df: DataFrame) -> DataFrame:
        """
        Apply enum transformations (int → string)

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with enum mappings applied
        """
        transformations = self.entity_config.transformations
        enum_transforms = [
            t for t in transformations
            if 'enum_mappings' in t
        ]

        if not enum_transforms:
            logger.info(f"No enum mappings configured for {self.entity_name}")
            return df

        logger.info(f"Applying enum mappings for {self.entity_name}")

        for transform in enum_transforms:
            for column in transform['enum_mappings']:
                if column not in df.columns:
                    logger.warning(f"Column {column} not found for enum mapping")
                    continue

                logger.debug(f"Transforming enum column: {column}")

                # Apply appropriate enum mapping
                if 'team' in column.lower():
                    df = transform_team_column(df, column)
                elif column == 'hit_group':
                    df = self._map_enum(df, column, HIT_GROUP_MAP, 'hit_group_name')
                elif column == 'bomb_site_code':
                    df = self._map_enum(df, column, BOMB_SITE_MAP, 'bomb_site')
                elif column == 'weapon_type':
                    df = self._map_enum(df, column, WEAPON_TYPE_MAP, 'weapon')
                elif column == 'weapon_class':
                    # weapon_class is EquipmentClass enum (0-6); map to class name
                    df = self._map_enum(df, column, EQUIPMENT_CLASS_MAP, 'weapon_class_name')
                elif column == 'grenade_type':
                    # grenade_type in bronze is EquipmentType (501-506); map via WEAPON_TYPE_MAP
                    df = self._map_enum(df, column, WEAPON_TYPE_MAP, 'grenade_name')
                elif column == 'item_class':
                    df = self._map_enum(df, column, EQUIPMENT_CLASS_MAP, 'equipment_class')
                elif column == 'round_end_reason':
                    df = self._map_enum(df, column, ROUND_END_REASON_MAP, 'round_end_reason_name')
                else:
                    logger.warning(f"No enum mapping found for column: {column}")

        return df

    def _map_enum(
        self,
        df: DataFrame,
        source_col: str,
        mapping_dict: Dict[int, str],
        target_col: Optional[str] = None
    ) -> DataFrame:
        """
        Map enum values using a dictionary

        Args:
            df: Input DataFrame
            source_col: Source column name
            mapping_dict: Mapping dictionary (int → str)
            target_col: Target column name (default: source_col without '_id' suffix)

        Returns:
            DataFrame with mapped column
        """
        if target_col is None:
            target_col = source_col.replace('_id', '').replace('_code', '')

        # Create mapping expression - initialize as None cast to string for type consistency
        mapping_expr = lit(None).cast("string")
        for key, value in mapping_dict.items():
            mapping_expr = when(col(source_col) == lit(key), lit(value)).otherwise(mapping_expr)

        df = df.withColumn(target_col, mapping_expr)

        return df

    def apply_calculated_fields(self, df: DataFrame) -> DataFrame:
        """
        Apply calculated field transformations

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with calculated fields
        """
        transformations = self.entity_config.transformations
        calc_transforms = [
            t for t in transformations
            if 'calculated_fields' in t
        ]

        if not calc_transforms:
            return df

        logger.info(f"Applying calculated fields for {self.entity_name}")

        for transform in calc_transforms:
            for field_def in transform['calculated_fields']:
                field_name = field_def['field']
                expression = field_def['expression']

                logger.debug(f"Calculating field: {field_name}")

                # Evaluate expression (simplified - in production use safer eval)
                try:
                    # Convert SQL-like expression to Spark Column
                    computed_col = eval(expression, {"col": col, "CASE": lambda *args: None, "WHEN": lambda *args: None})
                    df = df.withColumn(field_name, computed_col)
                except Exception:
                    # If eval fails, fall back to SQL expression
                    df = df.withColumn(field_name, expr(expression))

        return df

    def add_metadata(self, df: DataFrame) -> DataFrame:
        """
        Add metadata columns (transformation timestamp, source system, etc.)

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with metadata columns
        """
        logger.info("Adding metadata columns")

        if "match_date" not in df.columns and "match_datetime" in df.columns:
            df = df.withColumn("match_date", to_date(col("match_datetime")))

        if self.entity_name in EVENT_ID_EXISTING_FACT_ENTITIES and "event_id" not in df.columns:
            df = df.withColumn("event_id", lit(None).cast("string"))

        df = df.withColumn("transformation_timestamp", current_timestamp())
        df = df.withColumn("source_system", lit(f"bronze_{self.entity_name}"))
        df = df.withColumn("pipeline_version", lit(self.config.version))
        df = df.withColumn("pipeline_environment", lit(self.config.environment))

        return df

    def apply_custom_transformations(self, df: DataFrame) -> Optional[DataFrame]:
        """
        Hook for entity-specific transformations.

        Returns:
            DataFrame to use for downstream steps, or None to continue with standard transforms.
        """
        return None

    def apply_repartition(self, df: DataFrame) -> DataFrame:
        """
        Repartition by configured columns to reduce skew on heavy matches.
        """
        repartition_columns = self.entity_config.repartition_columns
        repartition_partitions = self.entity_config.repartition_partitions
        if not repartition_columns:
            return df

        missing = [c for c in repartition_columns if c not in df.columns]
        if missing:
            logger.warning(
                f"Skipping repartition for {self.entity_name}; missing columns: {missing}"
            )
            return df

        if repartition_partitions:
            logger.info(
                "Repartitioning %s to %s partitions by %s",
                self.entity_name,
                repartition_partitions,
                repartition_columns,
            )
            return df.repartition(repartition_partitions, *repartition_columns)

        logger.info(f"Repartitioning {self.entity_name} by {repartition_columns}")
        return df.repartition(*repartition_columns)

    def set_authoritative_player_states(self, df: Optional[DataFrame]) -> None:
        """Attach an authoritative player_states DataFrame override for testing or local runs."""
        self._authoritative_player_states_override = df
        self._authoritative_player_state_lookups = None

    def _get_authoritative_player_state_lookups(
        self,
    ) -> Optional[Tuple[DataFrame, DataFrame, DataFrame, DataFrame]]:
        """
        Build authoritative player identity lookups from bronze player_states.

        Returns:
            Tuple of:
            - unique full-key lookup
            - ambiguous full-key lookup
            - unique name-to-steam lookup
            - ambiguous name-to-steam lookup
        """
        if self._authoritative_player_state_lookups is not None:
            return self._authoritative_player_state_lookups

        source_df = self._authoritative_player_states_override
        if source_df is None:
            try:
                source_df = self.spark.table(self.config.get_bronze_table_name("player_states"))
            except Exception as exc:
                logger.warning(
                    "Skipping SteamID repair for %s; failed to load authoritative player_states: %s",
                    self.entity_name,
                    exc,
                )
                return None

        if "match_date" not in source_df.columns and "match_datetime" in source_df.columns:
            source_df = source_df.withColumn("match_date", to_date(col("match_datetime")))

        missing = [column for column in AUTHORITATIVE_PLAYER_STATE_COLUMNS if column not in source_df.columns]
        if missing:
            logger.warning(
                "Skipping SteamID repair for %s; authoritative player_states is missing columns: %s",
                self.entity_name,
                missing,
            )
            return None

        filtered_df = source_df.select(*AUTHORITATIVE_PLAYER_STATE_COLUMNS)
        for column in AUTHORITATIVE_PLAYER_STATE_COLUMNS:
            filtered_df = filtered_df.filter(col(column).isNotNull())
        filtered_df = filtered_df.dropDuplicates()

        full_key_columns = AUTHORITATIVE_PLAYER_STATE_COLUMNS[:-1]
        grouped_lookup = filtered_df.groupBy(*full_key_columns).agg(
            countDistinct("steam_id_64").alias("_steam_id_candidate_count"),
            _max("steam_id_64").alias("_authoritative_steam_id"),
        )
        unique_lookup = grouped_lookup.filter(col("_steam_id_candidate_count") == 1).select(
            "match_id",
            "map_partition",
            "match_date",
            "player_name",
            "clan_name",
            col("_authoritative_steam_id").alias("steam_id_64"),
        )
        ambiguous_lookup = grouped_lookup.filter(col("_steam_id_candidate_count") != 1).select(
            "match_id",
            "map_partition",
            "match_date",
            "player_name",
            "clan_name",
        ).withColumn("_authoritative_ambiguous", lit(True))

        name_steam_base = filtered_df.select(
            "match_id",
            "map_partition",
            "match_date",
            "player_name",
            "steam_id_64",
        ).dropDuplicates()
        grouped_name_steam = name_steam_base.groupBy(
            "match_id",
            "map_partition",
            "match_date",
            "player_name",
        ).agg(
            countDistinct("steam_id_64").alias("_steam_candidate_count"),
            _max("steam_id_64").alias("_resolved_steam_id"),
        )
        unique_name_steam = grouped_name_steam.filter(col("_steam_candidate_count") == 1).select(
            "match_id",
            "map_partition",
            "match_date",
            "player_name",
            col("_resolved_steam_id").alias("steam_id_64"),
        )
        ambiguous_name_steam = grouped_name_steam.filter(col("_steam_candidate_count") != 1).select(
            "match_id",
            "map_partition",
            "match_date",
            "player_name",
        ).withColumn("_name_steam_ambiguous", lit(True))

        self._authoritative_player_state_lookups = (
            unique_lookup,
            ambiguous_lookup,
            unique_name_steam,
            ambiguous_name_steam,
        )
        return self._authoritative_player_state_lookups

    def apply_authoritative_steam_id_repairs(self, df: DataFrame) -> DataFrame:
        """
        Repair affected SteamID columns from authoritative bronze player_states.

        Repairs are applied before deduplication so downstream merge keys operate on corrected IDs.
        """
        repair_specs = STEAM_ID_REPAIR_SPECS.get(self.entity_name, [])
        if not repair_specs:
            return df

        if "match_date" not in df.columns and "match_datetime" in df.columns:
            df = df.withColumn("match_date", to_date(col("match_datetime")))

        lookup_bundle = self._get_authoritative_player_state_lookups()
        if lookup_bundle is None:
            self.stats["steam_id_repair"] = {
                "enabled": False,
                "reason": "authoritative_player_states_unavailable",
            }
            return df

        authoritative_lookup, ambiguous_lookup, unique_name_steam, ambiguous_name_steam = lookup_bundle
        collect_stats = self._should_collect_stats(df)
        repair_stats: Dict[str, Any] = {
            "enabled": True,
            "authoritative_source": self.config.get_bronze_table_name("player_states"),
            "key_columns": [
                "match_id",
                "map_partition",
                "match_date",
                "player_name",
                "clan_name",
            ],
            "fields": {},
        }

        for spec in repair_specs:
            field_name = spec["field"]
            name_col = spec["name_col"]
            clan_col = spec.get("clan_col")
            resolve_name_steam = bool(spec.get("resolve_steam_from_player_states"))
            if field_name not in df.columns or name_col not in df.columns:
                repair_stats["fields"][field_name] = {
                    "enabled": False,
                    "reason": "missing_required_columns",
                }
                continue

            missing_key_columns = [column for column in STEAM_ID_REPAIR_KEY_COLUMNS if column not in df.columns]
            if missing_key_columns:
                repair_stats["fields"][field_name] = {
                    "enabled": False,
                    "reason": f"missing_key_columns:{','.join(missing_key_columns)}",
                }
                continue

            prefix = f"_steam_id_repair_{field_name}"
            temporary_columns: List[str] = []
            ambiguous_name_flag_col = None
            resolved_steam_col = None

            if clan_col and clan_col not in df.columns:
                repair_stats["fields"][field_name] = {
                    "enabled": False,
                    "reason": f"missing_clan_column:{clan_col}",
                }
                continue

            if resolve_name_steam:
                resolved_steam_col = f"{prefix}_resolved_steam_id"
                ambiguous_name_flag_col = f"{prefix}_name_steam_ambiguous"
                unique_name_alias = unique_name_steam.select(
                    col("match_id").alias(f"{prefix}_name_match_id"),
                    col("map_partition").alias(f"{prefix}_name_map_partition"),
                    col("match_date").alias(f"{prefix}_name_match_date"),
                    col("player_name").alias(f"{prefix}_name_player_name"),
                    col("steam_id_64").alias(resolved_steam_col),
                )
                ambiguous_name_alias = ambiguous_name_steam.select(
                    col("match_id").alias(f"{prefix}_amb_match_id"),
                    col("map_partition").alias(f"{prefix}_amb_map_partition"),
                    col("match_date").alias(f"{prefix}_amb_match_date"),
                    col("player_name").alias(f"{prefix}_amb_player_name"),
                    col("_name_steam_ambiguous").alias(ambiguous_name_flag_col),
                )
                name_join_condition = (
                    (df["match_id"] == unique_name_alias[f"{prefix}_name_match_id"])
                    & (df["map_partition"] == unique_name_alias[f"{prefix}_name_map_partition"])
                    & (df["match_date"] == unique_name_alias[f"{prefix}_name_match_date"])
                    & (df[name_col] == unique_name_alias[f"{prefix}_name_player_name"])
                )
                ambiguous_name_join_condition = (
                    (df["match_id"] == ambiguous_name_alias[f"{prefix}_amb_match_id"])
                    & (df["map_partition"] == ambiguous_name_alias[f"{prefix}_amb_map_partition"])
                    & (df["match_date"] == ambiguous_name_alias[f"{prefix}_amb_match_date"])
                    & (df[name_col] == ambiguous_name_alias[f"{prefix}_amb_player_name"])
                )
                df = df.join(
                    unique_name_alias,
                    on=name_join_condition,
                    how="left",
                )
                df = df.join(
                    ambiguous_name_alias,
                    on=ambiguous_name_join_condition,
                    how="left",
                )
                temporary_columns.extend(
                    [
                        f"{prefix}_name_match_id",
                        f"{prefix}_name_map_partition",
                        f"{prefix}_name_match_date",
                        f"{prefix}_name_player_name",
                        f"{prefix}_amb_match_id",
                        f"{prefix}_amb_map_partition",
                        f"{prefix}_amb_match_date",
                        f"{prefix}_amb_player_name",
                        resolved_steam_col,
                        ambiguous_name_flag_col,
                    ]
                )

            authoritative_steam_col = f"{prefix}_authoritative_steam_id"
            authoritative_ambiguous_col = f"{prefix}_authoritative_ambiguous"
            status_col = f"{prefix}_status"
            field_type = next(field.dataType for field in df.schema.fields if field.name == field_name)

            authoritative_alias = authoritative_lookup.select(
                col("match_id").alias(f"{prefix}_auth_match_id"),
                col("map_partition").alias(f"{prefix}_auth_map_partition"),
                col("match_date").alias(f"{prefix}_auth_match_date"),
                col("player_name").alias(f"{prefix}_auth_player_name"),
                col("clan_name").alias(f"{prefix}_auth_clan_name"),
                col("steam_id_64").alias(authoritative_steam_col),
            )
            ambiguous_alias = ambiguous_lookup.select(
                col("match_id").alias(f"{prefix}_amb_auth_match_id"),
                col("map_partition").alias(f"{prefix}_amb_auth_map_partition"),
                col("match_date").alias(f"{prefix}_amb_auth_match_date"),
                col("player_name").alias(f"{prefix}_amb_auth_player_name"),
                col("clan_name").alias(f"{prefix}_amb_auth_clan_name"),
                col("_authoritative_ambiguous").alias(authoritative_ambiguous_col),
            )

            if resolve_name_steam:
                df = df.withColumn(
                    authoritative_steam_col,
                    when(col(resolved_steam_col).isNotNull(), col(resolved_steam_col).cast(field_type)).otherwise(col(field_name))
                ).withColumn(
                    authoritative_ambiguous_col,
                    col(ambiguous_name_flag_col).cast("boolean")
                )
            else:
                join_condition = (
                    (df["match_id"] == authoritative_alias[f"{prefix}_auth_match_id"])
                    & (df["map_partition"] == authoritative_alias[f"{prefix}_auth_map_partition"])
                    & (df["match_date"] == authoritative_alias[f"{prefix}_auth_match_date"])
                    & (df[name_col] == authoritative_alias[f"{prefix}_auth_player_name"])
                    & (df[clan_col] == authoritative_alias[f"{prefix}_auth_clan_name"])
                )
                ambiguous_join_condition = (
                    (df["match_id"] == ambiguous_alias[f"{prefix}_amb_auth_match_id"])
                    & (df["map_partition"] == ambiguous_alias[f"{prefix}_amb_auth_map_partition"])
                    & (df["match_date"] == ambiguous_alias[f"{prefix}_amb_auth_match_date"])
                    & (df[name_col] == ambiguous_alias[f"{prefix}_amb_auth_player_name"])
                    & (df[clan_col] == ambiguous_alias[f"{prefix}_amb_auth_clan_name"])
                )

                df = df.join(authoritative_alias, on=join_condition, how="left")
                df = df.join(ambiguous_alias, on=ambiguous_join_condition, how="left")

            missing_key_expr = (
                col(field_name).isNotNull()
                & (
                    col("match_id").isNull()
                    | col("map_partition").isNull()
                    | col("match_date").isNull()
                    | col(name_col).isNull()
                    | (lit(bool(clan_col and not resolve_name_steam)) & col(clan_col).isNull())
                )
            )
            ambiguous_expr = (
                col(field_name).isNotNull()
                & (
                    (col(ambiguous_name_flag_col) == True if ambiguous_name_flag_col else lit(False))
                    | ((col(authoritative_ambiguous_col) == True) if not resolve_name_steam else lit(False))
                )
            )

            if resolve_name_steam:
                unmatched_expr = (
                    col(field_name).isNotNull()
                    & ~missing_key_expr
                    & ~ambiguous_expr
                    & col(resolved_steam_col).isNull()
                )
            else:
                unmatched_expr = (
                    col(field_name).isNotNull()
                    & ~missing_key_expr
                    & ~ambiguous_expr
                    & col(authoritative_steam_col).isNull()
                )

            df = df.withColumn(
                status_col,
                when(col(field_name).isNull(), lit("not_applicable"))
                .when(missing_key_expr, lit("skipped_missing_key"))
                .when(ambiguous_expr, lit("skipped_ambiguous"))
                .when(col(authoritative_steam_col).isNotNull() & (col(authoritative_steam_col) == col(field_name)), lit("matched"))
                .when(col(authoritative_steam_col).isNotNull(), lit("repaired"))
                .when(unmatched_expr, lit("unmatched"))
                .otherwise(lit("unmatched"))
            ).withColumn(
                field_name,
                when(col(authoritative_steam_col).isNotNull(), col(authoritative_steam_col).cast(field_type)).otherwise(col(field_name))
            )

            field_stats: Dict[str, Any] = {"enabled": True}
            if collect_stats:
                stats_row = df.agg(
                    expr(f"sum(CASE WHEN {status_col} <> 'not_applicable' THEN 1 ELSE 0 END) AS rows_evaluated"),
                    expr(f"sum(CASE WHEN {status_col} = 'repaired' THEN 1 ELSE 0 END) AS rows_repaired"),
                    expr(f"sum(CASE WHEN {status_col} = 'matched' THEN 1 ELSE 0 END) AS rows_already_correct"),
                    expr(f"sum(CASE WHEN {status_col} = 'unmatched' THEN 1 ELSE 0 END) AS rows_unmatched"),
                    expr(f"sum(CASE WHEN {status_col} = 'skipped_missing_key' THEN 1 ELSE 0 END) AS skipped_missing_key"),
                    expr(f"sum(CASE WHEN {status_col} = 'skipped_ambiguous' THEN 1 ELSE 0 END) AS skipped_ambiguous"),
                ).first()
                field_stats.update(
                    {
                        "rows_evaluated": stats_row["rows_evaluated"],
                        "rows_repaired": stats_row["rows_repaired"],
                        "rows_already_correct": stats_row["rows_already_correct"],
                        "rows_unmatched": stats_row["rows_unmatched"],
                        "skipped_missing_key": stats_row["skipped_missing_key"],
                        "skipped_ambiguous": stats_row["skipped_ambiguous"],
                    }
                )

            repair_stats["fields"][field_name] = field_stats
            temporary_columns.extend(
                [
                    f"{prefix}_auth_match_id",
                    f"{prefix}_auth_map_partition",
                    f"{prefix}_auth_match_date",
                    f"{prefix}_auth_player_name",
                    f"{prefix}_auth_clan_name",
                    f"{prefix}_amb_auth_match_id",
                    f"{prefix}_amb_auth_map_partition",
                    f"{prefix}_amb_auth_match_date",
                    f"{prefix}_amb_auth_player_name",
                    f"{prefix}_amb_auth_clan_name",
                    authoritative_steam_col,
                    authoritative_ambiguous_col,
                    status_col,
                ]
            )
            drop_columns = [column for column in temporary_columns if column in df.columns]
            if drop_columns:
                df = df.drop(*drop_columns)

        self.stats["steam_id_repair"] = repair_stats
        self.stats["steps_completed"].append("steam_id_repair")
        return df

    def _is_streaming(self, df: DataFrame) -> bool:
        """Return True if the DataFrame is streaming."""
        return getattr(df, "isStreaming", False)

    def _should_collect_stats(self, df: DataFrame) -> bool:
        """Return True if record counts/metrics should be collected."""
        return (not self._is_streaming(df)) and self.config.monitoring.track_metrics

    def apply_configured_deduplication(self, df: DataFrame) -> DataFrame:
        """
        Remove duplicate bronze records using entity-configured business keys.

        The pipeline intentionally keeps the config surface simple: deduplication
        is driven by key columns only, so this helper performs:
        1. exact-row de-duplication
        2. key-based de-duplication on the configured columns
        """
        deduplication_keys = list(self.entity_config.deduplication_keys or [])
        if not deduplication_keys:
            return df

        missing = [column for column in deduplication_keys if column not in df.columns]
        if missing:
            logger.warning(
                "Skipping configured deduplication for %s; missing columns: %s",
                self.entity_name,
                missing,
            )
            return df

        logger.info(
            "Applying configured deduplication for %s using keys=%s",
            self.entity_name,
            deduplication_keys,
        )
        self.stats["deduplication"] = {
            "enabled": True,
            "key_columns": deduplication_keys,
        }

        return df.dropDuplicates(deduplication_keys)


    def apply_enrichment(self, df: DataFrame) -> DataFrame:
        """
        Apply PostgreSQL enrichment if enabled.

        Args:
            df: Input DataFrame

        Returns:
            Enriched DataFrame
        """
        if not self.config.is_postgres_enrichment_enabled():
            logger.info("PostgreSQL enrichment disabled via config")
            return df

        is_streaming = self._is_streaming(df)
        logger.info(
            "PostgreSQL enrichment start. entity=%s streaming=%s match_enabled=%s player_enabled=%s",
            self.entity_name,
            is_streaming,
            self.config.postgres.enrich_with_match_metadata,
            self.config.postgres.enrich_with_player_metadata
        )
        logger.info(
            "Pre-enrichment schema for %s: %s",
            self.entity_name,
            df.schema.simpleString()
        )
        logger.info(
            "Pre-enrichment columns for %s: %s",
            self.entity_name,
            df.columns
        )
        if not is_streaming:
            try:
                sample_rows = df.limit(5).toJSON().collect()
                logger.info("Pre-enrichment sample rows for %s: %s", self.entity_name, sample_rows)
            except Exception as exc:
                logger.warning("Failed to collect pre-enrichment samples for %s: %s", self.entity_name, exc)
        else:
            logger.info("Skipping sample data logging for streaming DataFrame")
        logger.info(
            "Starting PostgreSQL enrichment for %s (streaming=%s)",
            self.entity_name,
            is_streaming
        )

        if is_streaming:
            if self._match_metadata_df is not None or self._player_metadata_df is not None:
                logger.info(
                    "Ignoring preloaded PostgreSQL reference data (caching disabled)."
                )
            match_metadata_df = None
            player_metadata_df = None
            if self.config.is_postgres_enrichment_enabled():
                match_metadata_df, player_metadata_df = self.reference_provider.load_reference_data()
            if match_metadata_df is None and player_metadata_df is None:
                logger.info(
                    "Skipping PostgreSQL enrichment for streaming DataFrame without reference data"
                )
                return df
            logger.info(
                "Applying PostgreSQL enrichment (streaming). match_ref=%s, player_ref=%s",
                match_metadata_df is not None,
                player_metadata_df is not None
            )
            df, enrichment_stats = self.enrichment_manager.enrich_entity_with_reference_data(
                df,
                self.entity_name,
                match_metadata_df=match_metadata_df,
                player_metadata_df=player_metadata_df,
                entity_config=self.entity_config
            )
        else:
            logger.info("Applying PostgreSQL enrichment (batch)")
            df, enrichment_stats = self.enrichment_manager.enrich_entity(
                df,
                self.entity_name,
                entity_config=self.entity_config
            )

        if "match_datetime" in df.columns and "match_date" not in df.columns:
            df = df.withColumn("match_date", to_date(col("match_datetime")))

        self.stats["enrichment"] = enrichment_stats
        self.stats["steps_completed"].append("postgres_enrichment")
        logger.info("PostgreSQL enrichment finished for %s. stats=%s", self.entity_name, enrichment_stats)
        if not is_streaming:
            try:
                sample_rows = df.limit(5).toJSON().collect()
                logger.info("Post-enrichment sample rows for %s: %s", self.entity_name, sample_rows)
            except Exception as exc:
                logger.warning("Failed to collect post-enrichment samples for %s: %s", self.entity_name, exc)
        return df

    def set_enrichment_reference_data(
        self,
        match_metadata_df: Optional[DataFrame] = None,
        player_metadata_df: Optional[DataFrame] = None
    ) -> None:
        """Attach reference metadata for streaming enrichment (DLT)."""
        self._match_metadata_df = match_metadata_df
        self._player_metadata_df = player_metadata_df

    def transform(self, df: DataFrame) -> DataFrame:
        """
        Apply all transformations to a provided DataFrame.

        Args:
            df: Input DataFrame (bronze)

        Returns:
            Transformed silver DataFrame
        """
        import time
        self._start_time = time.time()
        collect_stats = self._should_collect_stats(df)

        # Step 1: Repartition to reduce skew on heavy matches
        df = self.apply_repartition(df)
        self.stats["steps_completed"].append("repartition")

        # Step 2: Repair known-bad SteamID columns before identity-based deduplication.
        df = self.apply_authoritative_steam_id_repairs(df)

        # Step 3: Bronze-level deduplication driven by pipeline config
        df = self.apply_configured_deduplication(df)
        self.stats["steps_completed"].append("deduplication")

        # Step 4: Data quality processing (filters + clan cleaning)
        df, dq_stats = self.dq_manager.process_entity_data_quality(
            df,
            self.entity_name,
            collect_stats=collect_stats
        )
        self.stats["data_quality"] = dq_stats
        self.stats["steps_completed"].append("data_quality")

        # Step 5: Entity-specific transformation hook
        custom_df = self.apply_custom_transformations(df)
        if custom_df is None:
            df = self.apply_enum_mappings(df)
            self.stats["steps_completed"].append("enum_mappings")

            df = self.apply_calculated_fields(df)
            self.stats["steps_completed"].append("calculated_fields")
        else:
            df = custom_df
            self.stats["steps_completed"].append("custom_transformations")

        # Step 6: PostgreSQL enrichment
        df = self.apply_enrichment(df)

        # Step 7: Add metadata
        df = self.add_metadata(df)
        self.stats["steps_completed"].append("add_metadata")

        # Final record count
        if collect_stats:
            self.stats["silver_record_count"] = df.count()
        if self._start_time is not None:
            self.stats["duration_seconds"] = time.time() - self._start_time

        return df

    def handle_errors(self, df: DataFrame, step_name: str) -> DataFrame:
        """
        Handle errors based on entity error handling strategy

        Args:
            df: Input DataFrame
            step_name: Name of the step for logging

        Returns:
            DataFrame (possibly filtered of errors)

        Raises:
            Exception: If error_handling is 'fail_fast'
        """
        error_handling = self.entity_config.error_handling

        if error_handling == "fail_fast":
            # Check for nulls in critical columns (if defined)
            # This is a simplified check - enhance as needed
            logger.debug(f"Checking for errors in step: {step_name}")

        elif error_handling == "best_effort":
            # Log but don't fail
            logger.debug(f"Best-effort mode for step: {step_name}")

        return df

    def run(self) -> DataFrame:
        """
        Main pipeline execution flow

        Returns:
            Transformed silver DataFrame
        """
        logger.info(f"="*80)
        logger.info(f"Starting pipeline for {self.entity_name}")
        logger.info(f"="*80)

        try:
            # Step 1: Read bronze data
            df = self.read_bronze()
            self.stats["steps_completed"].append("read_bronze")

            # Steps 2-6: Transform
            df = self.transform(df)

            logger.info(f"="*80)
            logger.info(f"Pipeline complete for {self.entity_name}")
            if "silver_record_count" in self.stats:
                logger.info(f"Final record count: {self.stats['silver_record_count']:,}")
            logger.info(f"="*80)
            self.pipeline_logger.log_event(
                entity_name=self.entity_name,
                status="success",
                stats=self.stats
            )

            return df

        except Exception as e:
            logger.error(f"Pipeline failed for {self.entity_name}: {e}")
            self.stats["errors"].append(str(e))
            self.pipeline_logger.log_event(
                entity_name=self.entity_name,
                status="failed",
                stats=self.stats,
                error_message=str(e)
            )
            raise

    def log_pipeline_event(
        self,
        status: str,
        batch_id: Optional[str] = None,
        error_message: Optional[str] = None
    ) -> None:
        """Log pipeline stats to the configured Delta table."""
        self.pipeline_logger.log_event(
            entity_name=self.entity_name,
            status=status,
            stats=self.stats,
            batch_id=batch_id,
            error_message=error_message
        )

    def get_statistics(self) -> Dict[str, Any]:
        """
        Get pipeline execution statistics

        Returns:
            Statistics dictionary
        """
        return self.stats


class KillEventsPipeline(BaseEntityPipeline):
    """Pipeline for kill_events transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "kill_events")

    def apply_custom_transformations(self, df: DataFrame) -> Optional[DataFrame]:
        """Apply kill_events transformation with inventory mapping."""
        from ..kill_events import transform_kill_events_silver

        logger.info("Applying kill_events transformations (including inventory mapping)...")
        df = transform_kill_events_silver(df, enable_quality_checks=False)
        self.stats["steps_completed"].append("transform_kill_events_silver")
        return df


class DamageEventsPipeline(BaseEntityPipeline):
    """Pipeline for damage_events transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "damage_events")


class FlashEventsPipeline(BaseEntityPipeline):
    """Pipeline for flash_events transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "flash_events")


class GrenadeEventsPipeline(BaseEntityPipeline):
    """Pipeline for grenade_events transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "grenade_events")


class WeaponFireEventsPipeline(BaseEntityPipeline):
    """Pipeline for weapon_fire_events transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "weapon_fire_events")


class EconomyEventsPipeline(BaseEntityPipeline):
    """Pipeline for economy_events transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "economy_events")

    def apply_custom_transformations(self, df: DataFrame) -> Optional[DataFrame]:
        """Apply economy_events transformation with inventory mapping."""
        from ..economy_events import transform_economy_events_silver

        logger.info("Applying economy_events transformations (including inventory mapping)...")
        df = transform_economy_events_silver(df, enable_quality_checks=False)
        self.stats["steps_completed"].append("transform_economy_events_silver")
        return df


class PlayerStatesPipeline(BaseEntityPipeline):
    """Pipeline for player_states transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "player_states")

    def apply_custom_transformations(self, df: DataFrame) -> Optional[DataFrame]:
        """Apply player_states transformation with inventory filtering."""
        from ..player_states import transform_player_states

        logger.info("Applying player_states transformations (including inventory filtering)...")
        df = transform_player_states(df, enable_quality_checks=False)
        self.stats["steps_completed"].append("transform_player_states")
        return df


class PlayerEventStatesPipeline(BaseEntityPipeline):
    """Pipeline for player_event_states transformation."""

    _CENTRALIZED_METADATA_DROP_COLUMNS = [
        "map_name",
        "match_key",
        "match_date_key",
        "match_datetime",
        "team1_key",
        "team2_key",
        "team1_name",
        "team2_name",
        "team1_hltv_id",
        "team2_hltv_id",
        "ingest_date",
    ]

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "player_event_states")

    def apply_configured_deduplication(self, df: DataFrame) -> DataFrame:
        deduplication_keys = list(self.entity_config.deduplication_keys or [])
        if not deduplication_keys:
            return df

        missing = [column for column in deduplication_keys if column not in df.columns]
        if missing:
            logger.warning(
                "Skipping configured deduplication for %s; missing columns: %s",
                self.entity_name,
                missing,
            )
            return df

        sequence_column = self.entity_config.merge_sequence_by or "tick"
        if sequence_column not in df.columns:
            return super().apply_configured_deduplication(df)

        collect_stats = self._should_collect_stats(df)
        dedup_stats: Dict[str, Any] = {
            "enabled": True,
            "key_columns": deduplication_keys,
            "sequence_by": sequence_column,
            "deterministic": True,
            "counts_skipped": not collect_stats,
        }
        if collect_stats:
            input_count = df.count()
            distinct_key_count = df.select(*deduplication_keys).distinct().count()
            dedup_stats.update({
                "input_records": input_count,
                "distinct_keys": distinct_key_count,
                "duplicate_records_removed": input_count - distinct_key_count,
            })
        self.stats["deduplication"] = dedup_stats

        rank_column = "_player_event_states_dedup_rank"
        window = Window.partitionBy(*[col(column) for column in deduplication_keys]).orderBy(
            col(sequence_column).desc_nulls_last()
        )
        return (
            df.withColumn(rank_column, row_number().over(window))
            .filter(col(rank_column) == 1)
            .drop(rank_column)
        )

    def apply_custom_transformations(self, df: DataFrame) -> Optional[DataFrame]:
        """Apply player_event_states enum and inventory normalization."""
        logger.info("Applying player_event_states transformations...")

        if "team" in df.columns:
            df = transform_team_column(df, team_column="team")

        if "inventory" in df.columns:
            df = df.withColumn("inventory", col("inventory").cast("string"))

        for column_name, column_type in [
            ("player_hltv_id", "int"),
            ("player_canonical_name", "string"),
            ("player_team_hltv_id", "int"),
            ("player_identity_status", "string"),
        ]:
            if column_name not in df.columns:
                df = df.withColumn(column_name, lit(None).cast(column_type))

        drop_columns = [
            column_name
            for column_name in self._CENTRALIZED_METADATA_DROP_COLUMNS
            if column_name in df.columns
        ]
        if drop_columns:
            df = df.drop(*drop_columns)

        self.stats["steps_completed"].append("transform_player_event_states")
        return df

    def apply_enrichment(self, df: DataFrame) -> DataFrame:
        """Preserve source player_hltv_id when optional enrichment is unavailable."""
        source_hltv_column = "_source_player_event_hltv_id"
        has_source_hltv = "player_hltv_id" in df.columns
        if has_source_hltv:
            df = df.withColumn(source_hltv_column, col("player_hltv_id"))

        df = super().apply_enrichment(df)

        if has_source_hltv and source_hltv_column in df.columns:
            df = df.withColumn(
                "player_hltv_id",
                coalesce(col(source_hltv_column), col("player_hltv_id")),
            ).drop(source_hltv_column)

        for column_name, column_type in [
            ("player_canonical_name", "string"),
            ("player_team_hltv_id", "int"),
            ("player_identity_status", "string"),
        ]:
            if column_name not in df.columns:
                df = df.withColumn(column_name, lit(None).cast(column_type))

        return df


class TeamStatesPipeline(BaseEntityPipeline):
    """Pipeline for team_states transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "team_states")


class TeamEventStatesPipeline(BaseEntityPipeline):
    """Pipeline for team_event_states transformation."""

    _CENTRALIZED_METADATA_DROP_COLUMNS = [
        "map_name",
        "match_key",
        "match_date_key",
        "match_datetime",
        "team1_key",
        "team2_key",
        "team1_name",
        "team2_name",
        "team1_hltv_id",
        "team2_hltv_id",
        "ingest_date",
    ]

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "team_event_states")

    def apply_configured_deduplication(self, df: DataFrame) -> DataFrame:
        deduplication_keys = list(self.entity_config.deduplication_keys or [])
        if not deduplication_keys:
            return df

        missing = [column for column in deduplication_keys if column not in df.columns]
        if missing:
            logger.warning(
                "Skipping configured deduplication for %s; missing columns: %s",
                self.entity_name,
                missing,
            )
            return df

        sequence_column = self.entity_config.merge_sequence_by or "tick"
        if sequence_column not in df.columns:
            return super().apply_configured_deduplication(df)

        collect_stats = self._should_collect_stats(df)
        dedup_stats: Dict[str, Any] = {
            "enabled": True,
            "key_columns": deduplication_keys,
            "sequence_by": sequence_column,
            "deterministic": True,
            "counts_skipped": not collect_stats,
        }
        if collect_stats:
            input_count = df.count()
            distinct_key_count = df.select(*deduplication_keys).distinct().count()
            dedup_stats.update({
                "input_records": input_count,
                "distinct_keys": distinct_key_count,
                "duplicate_records_removed": input_count - distinct_key_count,
            })
        self.stats["deduplication"] = dedup_stats

        rank_column = "_team_event_states_dedup_rank"
        window = Window.partitionBy(*[col(column) for column in deduplication_keys]).orderBy(
            col(sequence_column).desc_nulls_last()
        )
        return (
            df.withColumn(rank_column, row_number().over(window))
            .filter(col(rank_column) == 1)
            .drop(rank_column)
        )

    def apply_custom_transformations(self, df: DataFrame) -> Optional[DataFrame]:
        """Apply team_event_states enum normalization and identity placeholders."""
        logger.info("Applying team_event_states transformations...")

        if "team" in df.columns:
            df = transform_team_column(df, team_column="team")

        for column_name, column_type in [
            ("team_hltv_id", "int"),
            ("team_canonical_name", "string"),
            ("team_identity_status", "string"),
        ]:
            if column_name not in df.columns:
                df = df.withColumn(column_name, lit(None).cast(column_type))

        drop_columns = [
            column_name
            for column_name in self._CENTRALIZED_METADATA_DROP_COLUMNS
            if column_name in df.columns
        ]
        if drop_columns:
            df = df.drop(*drop_columns)

        self.stats["steps_completed"].append("transform_team_event_states")
        return df

    def apply_enrichment(self, df: DataFrame) -> DataFrame:
        """Keep team identity fields nullable when optional enrichment is unavailable."""
        df = super().apply_enrichment(df)

        for column_name, column_type in [
            ("team_hltv_id", "int"),
            ("team_canonical_name", "string"),
            ("team_identity_status", "string"),
        ]:
            if column_name not in df.columns:
                df = df.withColumn(column_name, lit(None).cast(column_type))

        return df


class EventStateAvailabilityPipeline(BaseEntityPipeline):
    """Pipeline for match/map/date event-state availability metrics."""

    _KEY_COLUMNS = ["match_id", "map_partition", "match_date"]

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "event_state_availability")

    def _read_bronze_entity(self, entity_name: str) -> DataFrame:
        bronze_table = self.config.get_bronze_table_name(entity_name)
        bronze_path = self.config.get_bronze_table_path(entity_name)

        try:
            return self.spark.table(bronze_table)
        except Exception:
            return self.spark.read.format("delta").load(bronze_path)

    def _coverage_quality_config(self) -> Dict[str, Any]:
        return (self.entity_config.data_quality or {}).get("event_state_capture", {})

    def _coverage_threshold(self, key: str, default: float) -> float:
        return float(self._coverage_quality_config().get(key, default))

    def _map_counts(self, df: DataFrame, alias_name: str) -> DataFrame:
        return (
            df.filter(col("event_id").isNotNull())
            .groupBy(*self._KEY_COLUMNS)
            .agg(countDistinct("event_id").alias(alias_name))
        )

    def _validate_event_state_coverage(self, df: DataFrame) -> None:
        quality_config = self._coverage_quality_config()
        capture_start = quality_config.get("recent_match_date_start", "2026-05-02")
        mode = quality_config.get("mode", "fail")

        failures = df.filter(
            (col("match_date") >= lit(capture_start))
            & (col("event_state_capture_status") != lit("captured"))
        )
        failure_count = failures.count()
        checked_count = df.filter(col("match_date") >= lit(capture_start)).count()

        self.stats["event_state_coverage"] = {
            "enabled": True,
            "mode": mode,
            "recent_match_date_start": capture_start,
            "rows_checked": checked_count,
            "failed_rows": failure_count,
            "passed": failure_count == 0,
        }
        self.stats["steps_completed"].append("event_state_coverage_dq")

        if failure_count and mode == "fail":
            sample = [
                row.asDict()
                for row in failures.select(
                    "match_id",
                    "map_partition",
                    "match_date",
                    "event_state_capture_status",
                    "event_index_coverage_pct",
                    "player_event_id_coverage_pct",
                    "team_event_id_coverage_pct",
                ).limit(10).collect()
            ]
            raise ValueError(
                "event_state_availability recent coverage DQ failed: "
                f"{failure_count} rows on or after {capture_start} are not captured; "
                f"sample={sample}"
            )

    def transform(self, df: DataFrame) -> DataFrame:
        base_maps = (
            df.select(*self._KEY_COLUMNS)
            .where(
                col("match_id").isNotNull()
                & col("map_partition").isNotNull()
                & col("match_date").isNotNull()
            )
            .distinct()
        )

        event_index_df = self._read_bronze_entity("event_index").join(base_maps, self._KEY_COLUMNS, "inner")
        player_states_df = self._read_bronze_entity("player_event_states").join(base_maps, self._KEY_COLUMNS, "inner")
        team_states_df = self._read_bronze_entity("team_event_states").join(base_maps, self._KEY_COLUMNS, "inner")

        event_index_counts = self._map_counts(event_index_df, "event_index_event_ids")
        player_counts = self._map_counts(player_states_df, "player_event_state_event_ids")
        team_counts = self._map_counts(team_states_df, "team_event_state_event_ids")

        availability = (
            base_maps.join(event_index_counts, self._KEY_COLUMNS, "left")
            .join(player_counts, self._KEY_COLUMNS, "left")
            .join(team_counts, self._KEY_COLUMNS, "left")
            .withColumn("event_index_event_ids", coalesce(col("event_index_event_ids"), lit(0)).cast("long"))
            .withColumn("player_event_state_event_ids", coalesce(col("player_event_state_event_ids"), lit(0)).cast("long"))
            .withColumn("team_event_state_event_ids", coalesce(col("team_event_state_event_ids"), lit(0)).cast("long"))
            .withColumn(
                "observed_event_ids",
                greatest(
                    col("event_index_event_ids"),
                    col("player_event_state_event_ids"),
                    col("team_event_state_event_ids"),
                ),
            )
            .withColumn("has_event_index", col("event_index_event_ids") > lit(0))
            .withColumn("has_player_event_states", col("player_event_state_event_ids") > lit(0))
            .withColumn("has_team_event_states", col("team_event_state_event_ids") > lit(0))
            .withColumn(
                "event_index_coverage_pct",
                spark_round(
                    when(
                        col("observed_event_ids") > lit(0),
                        col("event_index_event_ids") * lit(100.0) / col("observed_event_ids"),
                    ).otherwise(lit(0.0)),
                    2,
                ),
            )
            .withColumn(
                "player_event_id_coverage_pct",
                spark_round(
                    when(
                        col("event_index_event_ids") > lit(0),
                        col("player_event_state_event_ids") * lit(100.0) / col("event_index_event_ids"),
                    ).otherwise(lit(0.0)),
                    2,
                ),
            )
            .withColumn(
                "team_event_id_coverage_pct",
                spark_round(
                    when(
                        col("event_index_event_ids") > lit(0),
                        col("team_event_state_event_ids") * lit(100.0) / col("event_index_event_ids"),
                    ).otherwise(lit(0.0)),
                    2,
                ),
            )
        )

        captured_condition = (
            col("has_event_index")
            & col("has_player_event_states")
            & col("has_team_event_states")
            & (col("event_index_coverage_pct") >= lit(self._coverage_threshold("min_recent_event_index_coverage_pct", 100.0)))
            & (col("player_event_id_coverage_pct") >= lit(self._coverage_threshold("min_recent_player_event_id_coverage_pct", 95.0)))
            & (col("team_event_id_coverage_pct") >= lit(self._coverage_threshold("min_recent_team_event_id_coverage_pct", 95.0)))
        )
        any_event_state = (
            col("has_event_index")
            | col("has_player_event_states")
            | col("has_team_event_states")
        )
        availability = availability.withColumn(
            "event_state_capture_status",
            when(~any_event_state, lit("unavailable"))
            .when(captured_condition, lit("captured"))
            .otherwise(lit("partial")),
        )

        self._validate_event_state_coverage(availability)
        self.stats["silver_record_count"] = availability.count()
        self.stats["steps_completed"].append("transform_event_state_availability")
        return self.add_metadata(availability)


class EventIndexPipeline(BaseEntityPipeline):
    """Pipeline for event_index transformation."""

    _DEDUP_TIE_BREAKERS = [
        "source_table",
        "event_type",
        "event_subtype",
        "event_key",
        "event_name",
    ]

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "event_index")

    def apply_configured_deduplication(self, df: DataFrame) -> DataFrame:
        deduplication_keys = list(self.entity_config.deduplication_keys or [])
        if not deduplication_keys:
            return df

        missing = [column for column in deduplication_keys if column not in df.columns]
        if missing:
            logger.warning(
                "Skipping configured deduplication for %s; missing columns: %s",
                self.entity_name,
                missing,
            )
            return df

        sequence_column = self.entity_config.merge_sequence_by or "tick"
        order_columns = []
        if sequence_column in df.columns:
            order_columns.append(col(sequence_column).desc_nulls_last())
        order_columns.extend(
            col(column).asc_nulls_last()
            for column in self._DEDUP_TIE_BREAKERS
            if column in df.columns and column not in deduplication_keys and column != sequence_column
        )

        if not order_columns:
            return super().apply_configured_deduplication(df)

        collect_stats = self._should_collect_stats(df)
        dedup_stats: Dict[str, Any] = {
            "enabled": True,
            "key_columns": deduplication_keys,
            "sequence_by": sequence_column,
            "tie_breaker_columns": [
                column
                for column in self._DEDUP_TIE_BREAKERS
                if column in df.columns and column not in deduplication_keys and column != sequence_column
            ],
            "deterministic": True,
            "counts_skipped": not collect_stats,
        }
        if collect_stats:
            input_count = df.count()
            distinct_key_count = df.select(*deduplication_keys).distinct().count()
            dedup_stats.update({
                "input_records": input_count,
                "distinct_keys": distinct_key_count,
                "duplicate_records_removed": input_count - distinct_key_count,
            })
        self.stats["deduplication"] = dedup_stats

        window = Window.partitionBy(*[col(column) for column in deduplication_keys]).orderBy(*order_columns)
        return (
            df.withColumn("_event_index_dedup_rank", row_number().over(window))
            .filter(col("_event_index_dedup_rank") == 1)
            .drop("_event_index_dedup_rank")
        )


class BombEventsPipeline(BaseEntityPipeline):
    """
    Pipeline for bomb_events transformation.

    NOTE: This entity splits into 3 separate tables:
    - bomb_pickup_drop_events (pickup/drop events)
    - bomb_plant_events (plant_start/plant events)
    - bomb_defuses (defuse_start/defuse events)
    """

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "bomb_events")

    def transform(self, df: DataFrame) -> DataFrame:
        """
        Override transform() to use bomb_events orchestration that splits into 3 tables.

        Returns:
            Empty DataFrame (since we write 3 separate tables)
        """
        from pyspark.sql.types import StructType
        from ..bomb_events_orchestration import transform_bomb_events_silver_layer

        logger.info(f"Processing {self.entity_name}")
        logger.info("=" * 80)

        try:
            collect_stats = self._should_collect_stats(df)

            if collect_stats:
                bronze_count = df.count()
                logger.info(f"Bronze records: {bronze_count:,}")

            # Step 2: Apply config-driven bronze deduplication, then data quality
            logger.info("Applying configured bronze deduplication...")
            df = self.apply_repartition(df)
            df = self.apply_authoritative_steam_id_repairs(df)
            df = self.apply_configured_deduplication(df)

            logger.info("Applying data quality filters...")
            df, dq_stats = self.dq_manager.process_entity_data_quality(
                df,
                self.entity_name,
                collect_stats=collect_stats
            )
            if collect_stats:
                logger.info(f"After DQ: {df.count():,} records")

            # Step 3: Apply transformations (enum mappings, calculated fields)
            logger.info("Applying transformations...")
            df = self.apply_enum_mappings(df)
            df = self.apply_calculated_fields(df)

            if collect_stats:
                post_transform_count = df.count()
                logger.info(f"After transformations: {post_transform_count:,} records")

            # Step 4: Add metadata
            df = self.add_metadata(df)

            # Step 5: Use orchestration module to split and write 3 tables
            logger.info("Splitting and writing to 3 silver tables...")

            # For bomb_events, we write directly to the silver bucket base path
            # The orchestration module creates 3 subdirectories: bomb_pickup_drop_events, bomb_plant_events, bomb_defuses
            output_base_path = self.config.delta.silver_base_path or "s3a://example-legacy-lake-bucket/silver"

            results = transform_bomb_events_silver_layer(
                spark=self.spark,
                bomb_events_df=df,
                output_path=output_base_path,
                tick_rate=64.0,
                file_format="delta"
            )

            # Log results for each table
            for table_name, result in results.items():
                logger.info(f"{table_name}:")
                logger.info(f"  Input rows: {result['input_rows']:,}")
                logger.info(f"  Output rows: {result['output_rows']:,}")
                logger.info(f"  Path: {result['path']}")
                logger.info(f"  Processing time: {result['processing_time']:.2f}s")

            logger.info(f"{self.entity_name} processing complete! Created 3 tables.")
            logger.info("=" * 80)

            # Return empty DataFrame since we wrote 3 separate tables
            return self.spark.createDataFrame([], StructType())

        except Exception as e:
            logger.error(f"Pipeline failed for {self.entity_name}: {e}")
            self.stats["errors"].append(str(e))

            if self.entity_config.error_handling == "fail_fast":
                raise

            # Return empty DataFrame on error
            return self.spark.createDataFrame([], StructType())


class RoundEventsPipeline(BaseEntityPipeline):
    """Pipeline for round_events transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "round_events")


class FreezeEventsPipeline(BaseEntityPipeline):
    """Pipeline for freeze_events transformation"""

    def __init__(self, spark: SparkSession, config: PipelineConfig):
        super().__init__(spark, config, "freeze_events")

    def transform(self, df: DataFrame) -> DataFrame:
        """
        Run freeze_events pipeline with custom transformation.

        Returns:
            Transformed silver layer DataFrame
        """
        from ..freeze_events import transform_freeze_events

        logger.info(f"Processing {self.entity_name}")
        logger.info("=" * 80)

        try:
            collect_stats = self._should_collect_stats(df)
            if collect_stats:
                bronze_count = df.count()
                logger.info(f"Bronze records: {bronze_count:,}")

            # Step 2: Apply freeze_events transformation (includes data quality)
            logger.info("Applying freeze_events transformations...")
            df = self.apply_repartition(df)
            df = transform_freeze_events(df, enable_quality_checks=True)

            if collect_stats:
                silver_count = df.count()
                logger.info(f"Silver records: {silver_count:,}")
                self.stats["silver_record_count"] = silver_count
            self.stats["steps_completed"].append("transform_freeze_events")

            # Step 3: Apply postgres enrichment (match metadata only - no player columns)
            logger.info("Applying postgres enrichment...")
            df = self.apply_enrichment(df)
            if collect_stats:
                logger.info(f"After enrichment: {df.count():,} records")

            # Step 4: Add metadata
            df = self.add_metadata(df)

            logger.info(f"{self.entity_name} processing complete!")
            logger.info("=" * 80)

            return df

        except Exception as e:
            logger.error(f"Pipeline failed for {self.entity_name}: {e}")
            raise
