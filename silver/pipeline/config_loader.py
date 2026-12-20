"""
Configuration Loader for Silver Layer Pipeline
Loads and validates YAML configuration files
"""

import yaml
from pathlib import Path
from typing import Dict, Any, List, Optional
from dataclasses import dataclass, field
import logging

from . import boundary_row_guard

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DeltaConfig:
    """Delta Lake configuration"""
    silver_schema: str
    catalog: str = ""
    silver_base_path: Optional[str] = None
    optimize_write: bool = True
    auto_optimize: bool = True
    vacuum_retention_hours: int = 168


@dataclass(frozen=True)
class BronzeConfig:
    """Bronze layer configuration"""
    catalog: str = ""
    schema: str = ""
    base_path: str = ""
    autoloader: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PostgresConfig:
    """PostgreSQL enrichment configuration"""
    enabled: bool = True
    jdbc_url: str = ""
    database: str = ""
    schema: str = "hltv_metadata_bronze"
    match_table: str = "dim_matches"
    player_table: str = "dim_players"
    event_table: str = "dim_events"
    enrich_with_match_metadata: bool = True
    enrich_with_player_metadata: bool = True
    nickname_matching: Dict[str, Any] = field(default_factory=dict)
    secret_scope: str = "postgres-scope"
    user_secret_key: str = "username"
    password_secret_key: str = "password"
    cache_reference_data: bool = True


@dataclass(frozen=True)
class IdentityResolutionConfig:
    """Shared identity resolution configuration for silver backfills."""
    enabled: bool = True
    strict: bool = False
    source_layer: str = "silver_backfill"
    resolver_version: str = "v1"
    postgres_dsn: str = ""
    postgres_dsn_env: str = "IDENTITY_RESOLUTION_POSTGRES_DSN"
    shared_package_path_env: str = "CS_IDENTITY_PACKAGE_PATH"
    apply_to_entities: Optional[List[str]] = None
    # Hold back the matches that have a player without an HLTV identity (match_deferral).
    # None = not configured; required in a config file when identity resolution is enabled.
    defer_unresolved_matches: Optional[bool] = None


@dataclass
class MapNameRepairConfig:
    """Silver match_metadata map-name repair configuration."""
    enabled: bool = True
    strict: bool = False
    postgres_dsn: str = ""
    postgres_dsn_env: str = "IDENTITY_RESOLUTION_POSTGRES_DSN"
    shared_package_path_env: str = "CS_IDENTITY_PACKAGE_PATH"


@dataclass
class DataQualityConfig:
    """Data quality configuration"""
    enable_framework: bool = True
    enable_notebook_filters: bool = True
    clan_name_cleaning: Dict[str, Any] = field(default_factory=dict)
    thresholds: Dict[str, float] = field(default_factory=dict)
    on_quality_failure: str = "flag"  # "flag", "drop", "fail"
    logging: Dict[str, Any] = field(default_factory=dict)
    schema_validation: Dict[str, Any] = field(default_factory=dict)
    # Boundary-row guard: required, validated in PipelineConfig._validate.
    boundary_row_guard: Dict[str, Any] = field(default_factory=dict)


@dataclass
class EntityConfig:
    """Entity-specific configuration"""
    enabled: bool = True
    bronze_source_name: Optional[str] = None
    grain: Optional[str] = None
    date_batch_write_mode: Optional[str] = None
    partition_columns: List[str] = field(default_factory=list)
    deduplication_keys: List[str] = field(default_factory=list)
    merge_keys: List[str] = field(default_factory=list)
    merge_sequence_by: Optional[str] = None
    # Optional list of raw SQL ORDER BY terms appended (in order) after
    # merge_sequence_by in the dedup QUALIFY, to break ties deterministically when
    # the partition key + merge_sequence_by do not uniquely order the rows.
    dedup_tiebreak: List[str] = field(default_factory=list)
    repartition_columns: List[str] = field(default_factory=list)
    repartition_partitions: Optional[int] = None
    write_repartition_columns: List[str] = field(default_factory=list)
    write_repartition_partitions: Optional[int] = None
    data_quality: Dict[str, Any] = field(default_factory=dict)
    transformations: List[Dict[str, Any]] = field(default_factory=list)
    enrichment: Dict[str, Any] = field(default_factory=dict)
    error_handling: str = "best_effort"


@dataclass
class LoggingConfig:
    """Logging configuration"""
    level: str = "INFO"
    format: str = "json"
    delta_table: Dict[str, Any] = field(default_factory=dict)


@dataclass
class MonitoringConfig:
    """Monitoring configuration"""
    enable_metrics: bool = True
    track_metrics: bool = True
    track_performance: bool = True
    track_quality_trends: bool = True
    alerts: Dict[str, Any] = field(default_factory=dict)


@dataclass
class AdvancedConfig:
    """Advanced configuration"""
    max_parallel_entities: int = 5
    spark_conf: Dict[str, str] = field(default_factory=dict)
    cache_intermediate_results: bool = False
    retry: Dict[str, Any] = field(default_factory=dict)


@dataclass
class CdfConfig:
    """Delta Change Data Feed configuration"""
    enabled: bool = True
    offsets_catalog: Optional[str] = None
    offsets_schema: str = "logs"
    offsets_table: str = "cdf_offsets"
    starting_version: Optional[int] = None
    change_types: List[str] = field(default_factory=lambda: ["insert", "update_postimage"])
    date_batch_write_mode_default: str = "by_day"


@dataclass(frozen=True)
class PipelineConfig:
    """Main pipeline configuration"""
    name: str
    version: str
    environment: str
    delta: DeltaConfig
    bronze: BronzeConfig
    postgres: PostgresConfig
    data_quality: DataQualityConfig
    identity_resolution: IdentityResolutionConfig = field(default_factory=IdentityResolutionConfig)
    map_name_repair: MapNameRepairConfig = field(default_factory=MapNameRepairConfig)
    entities: Dict[str, EntityConfig] = field(default_factory=dict)
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    monitoring: MonitoringConfig = field(default_factory=MonitoringConfig)
    advanced: AdvancedConfig = field(default_factory=AdvancedConfig)
    cdf: CdfConfig = field(default_factory=CdfConfig)
    sla_minutes: Optional[int] = None
    backfill_policy: Optional[str] = None
    use_bronze_round_time: bool = True

    @classmethod
    def from_yaml(cls, config_path: str) -> 'PipelineConfig':
        """
        Load configuration from YAML file

        Args:
            config_path: Path to YAML configuration file

        Returns:
            PipelineConfig object
        """
        config_file = Path(config_path)

        if not config_file.exists():
            raise FileNotFoundError(f"Configuration file not found: {config_path}")

        with open(config_file, 'r') as f:
            config_dict = yaml.safe_load(f)

        # Extract main pipeline config
        pipeline_dict = config_dict.get('pipeline', {})

        # Parse nested configurations
        delta_config = DeltaConfig(**config_dict.get('delta', {}))
        bronze_config = BronzeConfig(**config_dict.get('bronze', {}))
        postgres_config = PostgresConfig(**config_dict.get('postgres', {}))
        identity_resolution_config = IdentityResolutionConfig(
            **config_dict.get('identity_resolution', {})
        )
        map_name_repair_config = MapNameRepairConfig(
            **config_dict.get('map_name_repair', {})
        )
        data_quality_config = DataQualityConfig(**config_dict.get('data_quality', {}))

        # Parse entity configurations
        entities_dict = config_dict.get('entities', {})
        entities = {}
        for entity_name, entity_dict in entities_dict.items():
            entities[entity_name] = EntityConfig(**entity_dict)

        logging_config = LoggingConfig(**config_dict.get('logging', {}))
        monitoring_config = MonitoringConfig(**config_dict.get('monitoring', {}))
        advanced_config = AdvancedConfig(**config_dict.get('advanced', {}))
        cdf_config = CdfConfig(**config_dict.get('cdf', {}))

        # Create main config object
        config = cls(
            name=pipeline_dict.get('name', 'cs2_bronze_to_silver'),
            version=pipeline_dict.get('version', '1.0.0'),
            environment=pipeline_dict.get('environment', 'production'),
            use_bronze_round_time=pipeline_dict.get('use_bronze_round_time', True),
            delta=delta_config,
            bronze=bronze_config,
            postgres=postgres_config,
            identity_resolution=identity_resolution_config,
            map_name_repair=map_name_repair_config,
            data_quality=data_quality_config,
            entities=entities,
            logging=logging_config,
            monitoring=monitoring_config,
            advanced=advanced_config,
            cdf=cdf_config,
            sla_minutes=pipeline_dict.get('sla_minutes'),
            backfill_policy=pipeline_dict.get('backfill_policy')
        )

        # Validate configuration
        config._validate()

        logger.info(f"Loaded configuration from {config_path}")
        logger.info(f"Pipeline: {config.name} v{config.version} ({config.environment})")
        logger.info(f"Enabled entities: {len([e for e in entities.values() if e.enabled])}")

        return config

    def _validate(self) -> None:
        """Validate configuration settings"""
        # Validate Delta config
        if not self.delta.silver_schema:
            raise ValueError("delta.silver_schema must be specified")

        # Validate Bronze config
        if not self.bronze.schema:
            raise ValueError("bronze.schema must be specified")

        # Validate PostgreSQL config if enabled
        if self.postgres.enabled and not self.postgres.jdbc_url:
            logger.warning("PostgreSQL enrichment is enabled but jdbc_url is not set")
        if self.postgres.enabled and "your-neon-postgres-host" in (self.postgres.jdbc_url or ""):
            logger.warning("PostgreSQL jdbc_url looks like a placeholder; enrichment will fail to connect")

        # Validate data quality settings
        valid_failure_actions = ["flag", "drop", "fail"]
        if self.data_quality.on_quality_failure not in valid_failure_actions:
            raise ValueError(
                f"Invalid on_quality_failure: {self.data_quality.on_quality_failure}. "
                f"Must be one of {valid_failure_actions}"
            )

        if self.identity_resolution.enabled and not isinstance(
            self.identity_resolution.defer_unresolved_matches, bool
        ):
            raise ValueError(
                "identity_resolution.defer_unresolved_matches (true or false) is required "
                "when identity_resolution.enabled"
            )

        # The boundary-row guard threshold and accepted maps have no default: they are tuned
        # between runs and set by a person who checked the map.
        boundary_row_guard.parse_config(self.data_quality.boundary_row_guard)

        # Validate entity configs
        for entity_name, entity_config in self.entities.items():
            if entity_config.enabled:
                valid_error_handling = ["fail_fast", "best_effort"]
                if entity_config.error_handling not in valid_error_handling:
                    raise ValueError(
                        f"Invalid error_handling for {entity_name}: {entity_config.error_handling}. "
                        f"Must be one of {valid_error_handling}"
                    )
                if entity_config.merge_keys and not entity_config.merge_sequence_by:
                    raise ValueError(
                        f"merge_sequence_by is required when merge_keys are set for {entity_name}"
                    )
                valid_date_batch_write_modes = ["by_day", "whole_window"]
                effective_write_mode = (
                    entity_config.date_batch_write_mode or self.cdf.date_batch_write_mode_default
                )
                if effective_write_mode not in valid_date_batch_write_modes:
                    raise ValueError(
                        f"Invalid date_batch_write_mode for {entity_name}: {effective_write_mode}. "
                        f"Must be one of {valid_date_batch_write_modes}"
                    )

        logger.info("Configuration validation passed")

    @staticmethod
    def _qualify_name(*parts: Optional[str]) -> str:
        """Join non-empty identifier parts into a Spark table name."""
        normalized_parts = [part for part in parts if part]
        if not normalized_parts:
            raise ValueError("At least one identifier part must be provided")
        return ".".join(normalized_parts)

    def get_enabled_entities(self) -> List[str]:
        """Get list of enabled entity names"""
        return [
            entity_name
            for entity_name, entity_config in self.entities.items()
            if entity_config.enabled
        ]

    def get_entity_config(self, entity_name: str) -> EntityConfig:
        """Get configuration for specific entity"""
        if entity_name not in self.entities:
            raise ValueError(f"Unknown entity: {entity_name}")

        return self.entities[entity_name]

    def resolve_bronze_source_name(self, entity_name: str) -> str:
        """Resolve the bronze source entity name for a configured silver entity."""
        if entity_name not in self.entities:
            return entity_name

        entity_config = self.get_entity_config(entity_name)
        return entity_config.bronze_source_name or entity_name

    def get_bronze_table_path(self, table_name: str) -> str:
        """Get full S3 path for bronze table"""
        bronze_source_name = self.resolve_bronze_source_name(table_name)
        return f"{self.bronze.base_path}/{bronze_source_name}/"

    def get_bronze_table_name(self, table_name: str) -> str:
        """Get full qualified bronze table name"""
        bronze_source_name = self.resolve_bronze_source_name(table_name)
        return self._qualify_name(self.bronze.catalog, self.bronze.schema, bronze_source_name)

    def get_silver_table_name(self, table_name: str) -> str:
        """Get full qualified silver table name"""
        return self._qualify_name(self.delta.catalog, self.delta.silver_schema, table_name)

    def get_silver_table_path(self, table_name: str) -> Optional[str]:
        """Get full path for silver table if base path is configured"""
        if not self.delta.silver_base_path:
            return None
        return f"{self.delta.silver_base_path.rstrip('/')}/{table_name}/"

    def is_postgres_enrichment_enabled(self) -> bool:
        """Check if PostgreSQL enrichment is enabled"""
        return self.postgres.enabled and (
            self.postgres.enrich_with_match_metadata or
            self.postgres.enrich_with_player_metadata
        )


def load_config(config_path: str) -> PipelineConfig:
    """
    Convenience function to load pipeline configuration

    Args:
        config_path: Path to YAML configuration file

    Returns:
        PipelineConfig object
    """
    return PipelineConfig.from_yaml(config_path)
