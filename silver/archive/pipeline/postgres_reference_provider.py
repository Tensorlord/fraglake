"""
PostgreSQL reference data provider.
Loads reference DataFrames on demand (no caching).
"""

import logging
from typing import Optional, Tuple

from pyspark.sql import DataFrame, SparkSession

from .postgres_enrichment import PostgresEnrichmentManager
from .config_loader import PipelineConfig

logger = logging.getLogger(__name__)


class PostgresReferenceProvider:
    """
    Loads PostgreSQL reference data for enrichment without caching.
    Intended for serverless/ephemeral execution environments.
    """

    def __init__(self, spark: SparkSession, config: PipelineConfig) -> None:
        self.spark = spark
        self.config = config

    def load_match_metadata(self) -> Optional[DataFrame]:
        if not self.config.postgres.enrich_with_match_metadata:
            return None

        logger.info("Loading PostgreSQL match metadata (no cache).")
        manager = PostgresEnrichmentManager(self.spark, self.config)
        if not manager.enricher:
            logger.info("PostgreSQL enricher unavailable; match metadata not loaded")
            return None

        df = manager.enricher.load_match_metadata_all()
        logger.info("Match metadata schema: %s", df.schema.simpleString())
        try:
            sample_rows = df.limit(5).toJSON().collect()
            logger.info("Match metadata sample rows: %s", sample_rows)
        except Exception as exc:
            logger.warning("Failed to collect match metadata samples: %s", exc)
        return df

    def load_player_metadata(self) -> Optional[DataFrame]:
        if not self.config.postgres.enrich_with_player_metadata:
            return None

        logger.info("Loading PostgreSQL player metadata (no cache).")
        manager = PostgresEnrichmentManager(self.spark, self.config)
        if not manager.enricher:
            logger.info("PostgreSQL enricher unavailable; player metadata not loaded")
            return None

        df = manager.enricher.load_player_metadata()
        logger.info("Player metadata schema: %s", df.schema.simpleString())
        try:
            sample_rows = df.limit(5).toJSON().collect()
            logger.info("Player metadata sample rows: %s", sample_rows)
        except Exception as exc:
            logger.warning("Failed to collect player metadata samples: %s", exc)
        return df

    def load_reference_data(self) -> Tuple[Optional[DataFrame], Optional[DataFrame]]:
        """
        Load match + player metadata on demand (no cache).
        """
        logger.info("PostgresReferenceProvider source file: %s", __file__)
        match_df = self.load_match_metadata()
        player_df = self.load_player_metadata()
        return match_df, player_df
