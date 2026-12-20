"""
Silver Layer Pipeline Package
Bronze-to-Silver transformations for CS2 Demo Parser

This pipeline provides:
- Data quality filtering (merges framework + notebook filters)
- Clan name consistency cleaning
- PostgreSQL enrichment (match + player metadata)
- Enum mappings and calculated fields
- Idempotent processing via Databricks Auto Loader
"""

from .config_loader import (
    PipelineConfig,
    load_config,
    DeltaConfig,
    BronzeConfig,
    PostgresConfig,
    DataQualityConfig,
    EntityConfig,
    LoggingConfig,
    MonitoringConfig,
    AdvancedConfig,
    CdfConfig
)

# Legacy Spark/DLT modules (base_pipeline, cdf_batch_runner, data_quality_unified,
# postgres_enrichment, postgres_reference_provider, dlt_orchestrator) were archived
# to silver/archive/pipeline/. The active silver path is the DuckDB
# engine below; those Spark modules are no longer imported or re-exported here.

# DuckDB engine (no Spark/JVM dependency)
try:
    from .duckdb_base_pipeline import DuckDBBaseEntityPipeline
    from .duckdb_entity_pipelines import (
        DUCKDB_PIPELINE_REGISTRY,
        KillEventsDuckDBPipeline,
        DamageEventsDuckDBPipeline,
        FlashEventsDuckDBPipeline,
        GrenadeEventsDuckDBPipeline,
        WeaponFireEventsDuckDBPipeline,
        EconomyEventsDuckDBPipeline,
        MatchMetadataDuckDBPipeline,
        PlayerStatesDuckDBPipeline,
        PlayerEventStatesDuckDBPipeline,
        TeamStatesDuckDBPipeline,
        TeamEventStatesDuckDBPipeline,
        EventIndexDuckDBPipeline,
        EventStateAvailabilityDuckDBPipeline,
        BombEventsDuckDBPipeline,
        RoundEventsDuckDBPipeline,
        FreezeEventsDuckDBPipeline,
        DuckDBRejectedMapsPipeline,
    )
    from .duckdb_runner import create_duckdb_connection, run_pipeline_duckdb
    DUCKDB_AVAILABLE = True
except ImportError:
    # duckdb / deltalake not installed — DuckDB engine unavailable
    DUCKDB_AVAILABLE = False

__all__ = [
    # Configuration
    "PipelineConfig",
    "load_config",
    "DeltaConfig",
    "BronzeConfig",
    "PostgresConfig",
    "DataQualityConfig",
    "EntityConfig",
    "LoggingConfig",
    "MonitoringConfig",
    "AdvancedConfig",
    "CdfConfig",
]

# Add DuckDB exports only if available
if DUCKDB_AVAILABLE:
    __all__.extend([
        "DUCKDB_AVAILABLE",
        "DUCKDB_PIPELINE_REGISTRY",
        "DuckDBBaseEntityPipeline",
        "create_duckdb_connection",
        "run_pipeline_duckdb",
        "KillEventsDuckDBPipeline",
        "DamageEventsDuckDBPipeline",
        "FlashEventsDuckDBPipeline",
        "GrenadeEventsDuckDBPipeline",
        "WeaponFireEventsDuckDBPipeline",
        "EconomyEventsDuckDBPipeline",
        "MatchMetadataDuckDBPipeline",
        "PlayerStatesDuckDBPipeline",
        "PlayerEventStatesDuckDBPipeline",
        "TeamStatesDuckDBPipeline",
        "TeamEventStatesDuckDBPipeline",
        "EventIndexDuckDBPipeline",
        "EventStateAvailabilityDuckDBPipeline",
        "BombEventsDuckDBPipeline",
        "RoundEventsDuckDBPipeline",
        "FreezeEventsDuckDBPipeline",
        "DuckDBRejectedMapsPipeline",
    ])

__version__ = "1.0.0"
