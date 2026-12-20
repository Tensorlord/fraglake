"""
PostgreSQL Enrichment Module for Silver Layer Pipeline
Handles match metadata and player metadata enrichment from PostgreSQL
"""

from typing import Dict, List, Any, Optional, Set, Tuple
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    coalesce,
    upper,
    trim,
    lower,
    regexp_replace,
    broadcast,
    current_timestamp,
    expr,
)
from pyspark.sql.types import IntegerType, StringType
import logging
from difflib import SequenceMatcher
import re

logger = logging.getLogger(__name__)


class PostgresEnricher:
    """
    PostgreSQL enrichment for silver layer
    Enriches data with:
    1. Match metadata (event info, datetime, team keys)
    2. Player metadata (HLTV player IDs via nickname matching)
    """

    def __init__(
        self,
        spark: SparkSession,
        jdbc_url: str,
        user: str,
        password: str,
        database: str,
        schema: str = "hltv_metadata_bronze"
    ):
        """
        Initialize PostgreSQL enricher

        Args:
            spark: SparkSession
            jdbc_url: JDBC connection URL
            user: Database user
            password: Database password
            database: Database name
            schema: Schema name
        """
        self.spark = spark
        self.jdbc_url = jdbc_url
        self.user = user
        self.password = password
        self.database = database
        self.schema = schema

        # Table names
        self.match_table = f"{schema}.dim_matches"
        self.player_table = f"{schema}.dim_players"
        self.event_table = f"{schema}.dim_events"

        # JDBC properties
        self.jdbc_properties = {
            "user": user,
            "password": password,
            "driver": "org.postgresql.Driver",
            "fetchsize": "1000"
        }

        # Cache for metadata DataFrames
        self._match_metadata_cache_df: Optional[DataFrame] = None
        self._match_metadata_cache_ids: Set[int] = set()
        self._match_metadata_cache_all: bool = False
        self._player_metadata_cache: Optional[DataFrame] = None

        logger.info("PostgreSQL Enricher initialized")

    def _is_streaming(self, df: DataFrame) -> bool:
        """Return True if the DataFrame is streaming."""
        return getattr(df, "isStreaming", False)

    def _normalize_nickname(self, nickname: str) -> str:
        """
        Normalize nickname for matching
        - Convert to lowercase
        - Remove special characters
        - Trim whitespace

        Args:
            nickname: Raw nickname

        Returns:
            Normalized nickname
        """
        if not nickname:
            return ""

        # Lowercase
        normalized = nickname.lower()

        # Remove special characters (keep only alphanumeric)
        normalized = re.sub(r'[^a-z0-9\s]', '', normalized)

        # Trim whitespace
        normalized = normalized.strip()

        return normalized

    def _calculate_similarity(self, str1: str, str2: str) -> float:
        """
        Calculate string similarity using SequenceMatcher

        Args:
            str1: First string
            str2: Second string

        Returns:
            Similarity score (0.0 to 1.0)
        """
        return SequenceMatcher(None, str1.lower(), str2.lower()).ratio()

    def load_match_metadata(self, match_ids: Optional[List[int]] = None) -> DataFrame:
        """
        Load match metadata from PostgreSQL

        Args:
            match_ids: List of match IDs to load. If None, loads all matches.

        Returns:
            DataFrame with match metadata
        """
        if match_ids is None:
            return self.load_match_metadata_all()

        logger.info(f"Loading match metadata for {len(match_ids)} matches")

        if not match_ids:
            logger.warning("No match IDs provided, returning empty DataFrame")
            return self.spark.createDataFrame([], schema="match_key int, hltv_match_id int")

        # Check cache first
        uncached_ids = [mid for mid in match_ids if mid not in self._match_metadata_cache_ids]

        if uncached_ids:
            try:
                # Query PostgreSQL - wrap as subquery to avoid Spark JDBC wrapping issues
                query = f"""(
                    SELECT
                        match_key,
                        hltv_match_id,
                        match_date_key,
                        match_datetime,
                        event_key,
                        event_name,
                        team1_key,
                        team2_key,
                        team1_name,
                        team2_name,
                        team1_hltv_id,
                        team2_hltv_id
                    FROM {self.match_table}
                    WHERE hltv_match_id IN ({','.join(map(str, uncached_ids))})
                ) AS match_subquery"""

                df = self.spark.read.jdbc(
                    url=self.jdbc_url,
                    table=query,
                    properties=self.jdbc_properties
                )

                if self._match_metadata_cache_df is None:
                    self._match_metadata_cache_df = df
                else:
                    self._match_metadata_cache_df = self._match_metadata_cache_df.unionByName(df)

                self._match_metadata_cache_df = self._match_metadata_cache_df.dropDuplicates(["hltv_match_id"])
                self._match_metadata_cache_ids.update(uncached_ids)

                logger.info(f"Loaded metadata for {len(uncached_ids)} matches from PostgreSQL")

            except Exception as e:
                logger.error(f"Error loading match metadata: {e}", exc_info=True)
                # Return empty DataFrame on error
                return self.spark.createDataFrame([], schema="match_key int, hltv_match_id int")

        if self._match_metadata_cache_df is None:
            return self.spark.createDataFrame([], schema="match_key int, hltv_match_id int")

        result = self._match_metadata_cache_df.filter(col("hltv_match_id").isin(match_ids))

        return result.select(
            "match_key",
            "hltv_match_id",
            "match_date_key",
            "match_datetime",
            "event_key",
            "event_name",
            "team1_key",
            "team2_key",
            "team1_name",
            "team2_name",
            "team1_hltv_id",
            "team2_hltv_id"
        ).distinct()

    def load_match_metadata_all(self) -> DataFrame:
        """
        Load all match metadata from PostgreSQL.

        Returns:
            DataFrame with match metadata
        """
        if self._match_metadata_cache_df is not None and self._match_metadata_cache_all:
            return self._match_metadata_cache_df

        logger.info("Loading full match metadata from PostgreSQL")

        try:
            query = f"""(
                SELECT
                    match_key,
                    hltv_match_id,
                    match_date_key,
                    match_datetime,
                    event_key,
                    event_name,
                    team1_key,
                    team2_key,
                    team1_name,
                    team2_name,
                    team1_hltv_id,
                    team2_hltv_id
                FROM {self.match_table}
            ) AS match_subquery"""

            df = self.spark.read.jdbc(
                url=self.jdbc_url,
                table=query,
                properties=self.jdbc_properties
            )

            self._match_metadata_cache_df = df.dropDuplicates(["hltv_match_id"])
            self._match_metadata_cache_all = True
            logger.info(f"Loaded {self._match_metadata_cache_df.count()} match records from PostgreSQL")

            return self._match_metadata_cache_df

        except Exception as e:
            logger.error(f"Error loading full match metadata: {e}", exc_info=True)
            return self.spark.createDataFrame([], schema="match_key int, hltv_match_id int")

    def load_player_metadata(self) -> DataFrame:
        """
        Load all player metadata from PostgreSQL

        Returns:
            DataFrame with player metadata including normalized nickname
        """
        if self._player_metadata_cache is not None:
            return self._player_metadata_cache

        logger.info("Loading player metadata from PostgreSQL")

        try:
            # Query PostgreSQL for current player records only - wrap as subquery
            query = f"""(
                SELECT
                    player_key,
                    hltv_player_id,
                    nickname,
                    first_name,
                    last_name,
                    country_name,
                    is_benched,
                    is_retired,
                    current_team_key,
                    current_team_name,
                    current_team_hltv_id
                FROM {self.player_table}
                WHERE is_current = true
            ) AS player_subquery"""

            df = self.spark.read.jdbc(
                url=self.jdbc_url,
                table=query,
                properties=self.jdbc_properties
            )

            # Add normalized nickname column
            df = df.withColumn(
                "nickname_normalized",
                lower(trim(regexp_replace(col("nickname"), r"[^a-zA-Z0-9\s]", "")))
            )

            self._player_metadata_cache = df

            logger.info(f"Loaded {df.count()} player records from PostgreSQL")

            return df

        except Exception as e:
            logger.error(f"Error loading player metadata: {e}", exc_info=True)
            return self.spark.createDataFrame([], schema="player_key int, hltv_player_id int, nickname string")

    def enrich_with_match_metadata(
        self,
        bronze_df: DataFrame,
        match_metadata_df: DataFrame
    ) -> DataFrame:
        """
        Enrich bronze DataFrame with match metadata

        Args:
            bronze_df: Bronze layer DataFrame
            match_metadata_df: Match metadata DataFrame

        Returns:
            Enriched DataFrame
        """
        logger.info("Enriching with match metadata")

        # Broadcast join for small metadata table
        match_metadata_broadcast = broadcast(match_metadata_df)

        # Join on match_id (note: match_id in bronze = hltv_match_id in postgres)
        enriched_df = bronze_df.join(
            match_metadata_broadcast,
            bronze_df["match_id"] == match_metadata_broadcast["hltv_match_id"],
            "left"
        )

        # Drop duplicate column
        enriched_df = enriched_df.drop(match_metadata_broadcast["hltv_match_id"])

        logger.info("Match metadata enrichment complete")

        return enriched_df

    def enrich_with_player_metadata(
        self,
        bronze_df: DataFrame,
        player_metadata_df: DataFrame,
        player_columns: List[str],
        fuzzy_threshold: float = 0.85,
        log_failures: bool = True
    ) -> DataFrame:
        """
        Enrich bronze DataFrame with player metadata via nickname matching

        Args:
            bronze_df: Bronze layer DataFrame
            player_metadata_df: Player metadata DataFrame
            player_columns: List of player column names to enrich
            fuzzy_threshold: Minimum similarity threshold for fuzzy matching
            log_failures: Whether to log failed matches

        Returns:
            Enriched DataFrame with player_hltv_id columns
        """
        logger.info(f"Enriching with player metadata for columns: {player_columns}")

        # Broadcast join for small player table
        player_metadata_broadcast = broadcast(player_metadata_df)
        is_streaming = self._is_streaming(bronze_df)

        enriched_df = bronze_df
        for player_col in player_columns:
            if player_col not in bronze_df.columns:
                logger.warning(f"Player column {player_col} not found in DataFrame")
                continue

            logger.info(f"Matching players for column: {player_col}")

            # Create normalized nickname column for matching
            enriched_df = enriched_df.withColumn(
                f"{player_col}_normalized",
                lower(trim(regexp_replace(col(player_col), r"[^a-zA-Z0-9\s]", "")))
            )

            # Use alias to avoid ambiguous column references when joining multiple times
            player_alias = f"player_meta_{player_col}"
            enriched_df = enriched_df.join(
                player_metadata_broadcast.alias(player_alias),
                col(f"{player_col}_normalized") == col(f"{player_alias}.nickname_normalized"),
                "left"
            )

            # Extract HLTV ID and drop all player metadata columns to avoid ambiguity
            hltv_id_col = f"{player_col.replace('_name', '')}_hltv_id"
            enriched_df = enriched_df.withColumn(
                hltv_id_col,
                col(f"{player_alias}.hltv_player_id")
            )

            # Drop the temporary normalized column and all joined player metadata columns
            enriched_df = enriched_df.drop(f"{player_col}_normalized")
            for meta_col in player_metadata_df.columns:
                enriched_df = enriched_df.drop(col(f"{player_alias}.{meta_col}"))

            # Log unmatched players
            if log_failures and not is_streaming:
                unmatched = enriched_df.filter(col(hltv_id_col).isNull()).select(player_col).distinct()
                unmatched_count = unmatched.count()
                if unmatched_count > 0:
                    logger.warning(
                        f"Failed to match {unmatched_count} unique nicknames for {player_col}"
                    )
                # TODO: Write unmatched nicknames to a Delta log table for review
            elif log_failures and is_streaming:
                logger.info(
                    f"Skipping unmatched nickname counts for streaming column: {player_col}"
                )

        logger.info("Player metadata enrichment complete")

        return enriched_df

    def log_missing_players(
        self,
        df: DataFrame,
        table_name: str,
        player_columns: List[str]
    ) -> DataFrame:
        """
        Create a log DataFrame of players that weren't matched

        Args:
            df: Enriched DataFrame
            table_name: Table name for logging
            player_columns: Player column names

        Returns:
            DataFrame with missing player information
        """
        missing_data = []

        for player_col in player_columns:
            hltv_id_col = f"{player_col.replace('_name', '')}_hltv_id"

            if hltv_id_col not in df.columns:
                continue

            missing = df.filter(col(hltv_id_col).isNull()).select(
                lit(table_name).alias("table_name"),
                col(player_col).alias("player_name"),
                lit(player_col).alias("player_column")
            ).distinct()

            missing_data.append(missing)

        if missing_data:
            result = missing_data[0]
            for md in missing_data[1:]:
                result = result.union(md)

            return result

        return self.spark.createDataFrame(
            [],
            schema="table_name string, player_name string, player_column string"
        )


class PostgresEnrichmentManager:
    """
    Manager class for PostgreSQL enrichment operations
    Coordinates match and player enrichment
    """

    _cached_match_metadata_df: Optional[DataFrame] = None
    _cached_player_metadata_df: Optional[DataFrame] = None
    _cached_signature: Optional[Tuple[str, str, str]] = None

    def __init__(self, spark, config):
        """
        Initialize PostgreSQL enrichment manager

        Args:
            spark: SparkSession
            config: PipelineConfig object
        """
        self.spark = spark
        self.config = config
        self.postgres_config = config.postgres

        # Initialize enricher if enabled
        self.enricher = None
        if self.postgres_config.enabled:
            if not self.postgres_config.jdbc_url:
                logger.warning("PostgreSQL enrichment enabled but jdbc_url is empty")
            elif "your-neon-postgres-host" in self.postgres_config.jdbc_url:
                logger.warning("PostgreSQL jdbc_url looks like a placeholder")

            user, user_source = self._resolve_credential(
                self.postgres_config.user_secret_key,
                "POSTGRES_USER",
                "postgres"
            )
            password, password_source = self._resolve_credential(
                self.postgres_config.password_secret_key,
                "POSTGRES_PASSWORD",
                ""
            )
            logger.info(
                "PostgreSQL enrichment config: match_metadata=%s, player_metadata=%s, user_source=%s, password_source=%s",
                self.postgres_config.enrich_with_match_metadata,
                self.postgres_config.enrich_with_player_metadata,
                user_source,
                password_source
            )
            self.enricher = PostgresEnricher(
                spark=spark,
                jdbc_url=self.postgres_config.jdbc_url,
                user=user,
                password=password,
                database=self.postgres_config.database,
                schema=self.postgres_config.schema
            )

        # Player columns configuration per entity
        self.player_columns_config = {
            "bomb_events": ["player_name"],
            "damage_events": ["attacker_name", "victim_name"],
            "economy_events": ["player_name"],
            "flash_events": ["flasher_name", "flashed_name"],
            "freeze_events": [],  # No player columns - only match metadata enrichment
            "grenade_events": ["thrower_name"],
            "kill_events": ["killer_name", "victim_name"],
            "player_states": ["player_name"],
            "weapon_fire_events": ["shooter_name"]
        }

    def _resolve_player_columns(self, entity_name: str, entity_config: Optional[Any]) -> List[str]:
        """
        Resolve player columns for enrichment.
        Prefer entity config when provided; fall back to defaults.
        """
        if entity_config is not None:
            enrichment_cfg = getattr(entity_config, "enrichment", None) or {}
            configured = enrichment_cfg.get("player_columns")
            if configured is not None:
                return list(configured)
        return self.player_columns_config.get(entity_name, [])

    def _cache_signature(self) -> Tuple[str, str, str]:
        return (
            self.postgres_config.jdbc_url or "",
            self.postgres_config.database or "",
            self.postgres_config.schema or "",
        )

    def _load_reference_data_cached(self) -> Tuple[Optional[DataFrame], Optional[DataFrame]]:
        if not self.enricher:
            return None, None

        signature = self._cache_signature()
        if (
            self.postgres_config.cache_reference_data
            and self._cached_signature == signature
            and self._cached_match_metadata_df is not None
            and self._cached_player_metadata_df is not None
        ):
            logger.info("Using cached PostgreSQL reference data")
            return self._cached_match_metadata_df, self._cached_player_metadata_df

        match_metadata = self.enricher.load_match_metadata_all()
        player_metadata = self.enricher.load_player_metadata()

        if self.postgres_config.cache_reference_data:
            self._cached_signature = signature
            self._cached_match_metadata_df = match_metadata.cache()
            self._cached_player_metadata_df = player_metadata.cache()
            logger.info("Cached PostgreSQL reference data")

        return match_metadata, player_metadata

    def _nickname_logging_config(self) -> Dict[str, Any]:
        """Return nickname logging configuration."""
        nickname_config = self.postgres_config.nickname_matching or {}
        return nickname_config.get("logging", {}) or {}

    def _ensure_nickname_log_table(self, full_table_name: str, partition_columns: List[str]) -> None:
        parts = full_table_name.split(".")
        if len(parts) != 3:
            raise ValueError(f"Expected a 3-part table name, got: {full_table_name}")
        catalog, schema, _ = parts
        try:
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        except Exception as exc:
            logger.warning("Failed to ensure schema %s.%s: %s", catalog, schema, exc)

        allowed_columns = {
            "pipeline_name",
            "pipeline_version",
            "environment",
            "entity_name",
            "player_column",
            "nickname_source",
            "nickname",
            "nickname_normalized",
            "run_timestamp",
            "run_date",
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
            "player_column STRING, "
            "nickname_source STRING, "
            "nickname STRING, "
            "nickname_normalized STRING, "
            "run_timestamp TIMESTAMP, "
            "run_date STRING"
            ") USING DELTA "
            f"{partition_clause}"
        )
        self.spark.sql(create_stmt)

    def _log_distinct_nicknames(
        self,
        df: DataFrame,
        player_metadata: DataFrame,
        entity_name: str,
        player_columns: List[str],
    ) -> None:
        logging_config = self._nickname_logging_config()
        if not logging_config.get("enabled", False):
            return

        if getattr(df, "isStreaming", False):
            logger.info("Skipping nickname logging for streaming DataFrame")
            return

        catalog = logging_config.get("catalog", self.config.delta.catalog)
        schema = logging_config.get("schema", "logs")
        table_name = logging_config.get("table_name", "nickname_audit")
        partition_columns = logging_config.get("partition_columns", []) or []
        full_table_name = f"{catalog}.{schema}.{table_name}"

        self._ensure_nickname_log_table(full_table_name, partition_columns)

        bronze_frames = []
        for player_col in player_columns:
            if player_col not in df.columns:
                continue
            bronze_frames.append(
                df.select(
                    lit(entity_name).alias("entity_name"),
                    lit(player_col).alias("player_column"),
                    lit("bronze").alias("nickname_source"),
                    col(player_col).alias("nickname"),
                    lower(trim(regexp_replace(col(player_col), r"[^a-zA-Z0-9\\s]", ""))).alias(
                        "nickname_normalized"
                    ),
                )
                .filter(col("nickname").isNotNull())
                .distinct()
            )

        postgres_df = (
            player_metadata.select(
                lit(entity_name).alias("entity_name"),
                lit("nickname").alias("player_column"),
                lit("postgres").alias("nickname_source"),
                col("nickname").alias("nickname"),
                col("nickname_normalized").alias("nickname_normalized"),
            )
            .filter(col("nickname").isNotNull())
            .distinct()
        )

        combined = postgres_df
        if bronze_frames:
            for frame in bronze_frames:
                combined = combined.unionByName(frame, allowMissingColumns=True)

        combined = combined.withColumn("pipeline_name", lit(self.config.name)).withColumn(
            "pipeline_version",
            lit(self.config.version),
        ).withColumn(
            "environment",
            lit(self.config.environment),
        ).withColumn(
            "run_timestamp",
            current_timestamp(),
        ).withColumn(
            "run_date",
            expr("date_format(current_timestamp(), 'yyyy-MM-dd')"),
        )

        writer = combined.write.format("delta").mode("append")
        if partition_columns:
            writer = writer.partitionBy(*partition_columns)
        writer.saveAsTable(full_table_name)

    def _get_db_user(self) -> str:
        """Get database user from secrets or config"""
        import os
        secret_value = self._get_secret(self.postgres_config.user_secret_key)
        if secret_value:
            return secret_value
        return os.getenv("POSTGRES_USER", "postgres")

    def _get_db_password(self) -> str:
        """Get database password from secrets or config"""
        import os
        secret_value = self._get_secret(self.postgres_config.password_secret_key)
        if secret_value:
            return secret_value
        return os.getenv("POSTGRES_PASSWORD", "")

    def _resolve_credential(self, secret_key: str, env_key: str, default: str) -> Tuple[str, str]:
        """Resolve credentials without logging secrets; returns (value, source)."""
        import os
        secret_value = self._get_secret(secret_key)
        if secret_value:
            return secret_value, "secret"
        env_value = os.getenv(env_key)
        if env_value:
            return env_value, "env"
        if default:
            return default, "default"
        return "", "missing"

    def _get_secret(self, key: str) -> Optional[str]:
        """Try to resolve a Databricks secret; returns None if unavailable."""
        scope = self.postgres_config.secret_scope
        if not scope or not key:
            return None

        try:
            from pyspark.dbutils import DBUtils
            dbutils = DBUtils(self.spark)
            return dbutils.secrets.get(scope=scope, key=key)
        except Exception:
            pass

        try:
            dbutils = globals().get("dbutils")
            if dbutils:
                return dbutils.secrets.get(scope=scope, key=key)
        except Exception:
            pass

        return None

    def enrich_entity(
        self,
        df: DataFrame,
        entity_name: str,
        entity_config: Optional[Any] = None
    ) -> Tuple[DataFrame, Dict[str, Any]]:
        """
        Enrich an entity with match and player metadata

        Args:
            df: Input DataFrame
            entity_name: Entity name (e.g., 'kill_events')

        Returns:
            Tuple of (enriched DataFrame, enrichment statistics)
        """
        stats = {
            "entity_name": entity_name,
            "match_metadata_enriched": False,
            "player_metadata_enriched": False,
            "matched_players": 0,
            "unmatched_players": 0
        }

        if not self.enricher:
            logger.info("PostgreSQL enrichment is disabled")
            return df, stats

        logger.info("Starting PostgreSQL enrichment for %s", entity_name)
        print(f"[INFO] Starting PostgreSQL enrichment for {entity_name}")

        # Step 1: Match metadata enrichment
        if self.postgres_config.enrich_with_match_metadata:
            try:
                if self.postgres_config.cache_reference_data:
                    match_metadata, _ = self._load_reference_data_cached()
                else:
                    match_metadata = self.enricher.load_match_metadata_all()

                match_count = match_metadata.count()
                if match_count > 0:
                    df = self.enricher.enrich_with_match_metadata(df, match_metadata)
                    stats["match_metadata_enriched"] = True
                    stats["matches_enriched"] = match_count
                    logger.info(f"Enriched {stats['matches_enriched']} matches")
                else:
                    logger.warning("No match metadata found in PostgreSQL")

            except Exception as e:
                logger.error(f"Error during match metadata enrichment: {e}", exc_info=True)

        # Step 2: Player metadata enrichment
        if self.postgres_config.enrich_with_player_metadata:
            try:
                player_columns = self._resolve_player_columns(entity_name, entity_config)
                logger.info("Resolved player columns for %s: %s", entity_name, player_columns)

                if player_columns:
                    if self.postgres_config.cache_reference_data:
                        _, player_metadata = self._load_reference_data_cached()
                    else:
                        player_metadata = self.enricher.load_player_metadata()

                    if player_metadata.count() > 0:
                        self._log_distinct_nicknames(df, player_metadata, entity_name, player_columns)

                        fuzzy_threshold = self.postgres_config.nickname_matching.get('fuzzy_threshold', 0.85)
                        log_failures = self.postgres_config.nickname_matching.get('log_failures', True)

                        # Count matched players before enrichment
                        before_count = df.count()

                        df = self.enricher.enrich_with_player_metadata(
                            df,
                            player_metadata,
                            player_columns,
                            fuzzy_threshold=fuzzy_threshold,
                            log_failures=log_failures
                        )

                        stats["player_metadata_enriched"] = True
                        stats["matched_players"] = before_count
                        logger.info(f"Player metadata enrichment complete for {len(player_columns)} columns")

                        # Log missing players if requested
                        if log_failures:
                            missing = self.enricher.log_missing_players(df, entity_name, player_columns)
                            stats["unmatched_players"] = missing.count()
                            if missing.count() > 0:
                                logger.warning(f"Found {missing.count()} unmatched player entries")

                    else:
                        logger.warning("No player metadata found in PostgreSQL")

            except Exception as e:
                logger.error(f"Error during player metadata enrichment: {e}", exc_info=True)

        logger.info(f"PostgreSQL enrichment complete for {entity_name}")

        return df, stats

    def enrich_entity_with_reference_data(
        self,
        df: DataFrame,
        entity_name: str,
        match_metadata_df: Optional[DataFrame] = None,
        player_metadata_df: Optional[DataFrame] = None,
        entity_config: Optional[Any] = None
    ) -> Tuple[DataFrame, Dict[str, Any]]:
        """
        Enrich an entity using pre-loaded reference DataFrames (for streaming/DLT).
        """
        stats = {
            "entity_name": entity_name,
            "match_metadata_enriched": False,
            "player_metadata_enriched": False,
            "matched_players": None,
            "unmatched_players": None
        }

        if not self.enricher:
            logger.info("PostgreSQL enrichment is disabled")
            return df, stats

        logger.info("Starting PostgreSQL enrichment (reference data) for %s", entity_name)
        print(f"[INFO] Starting PostgreSQL enrichment (reference data) for {entity_name}")

        is_streaming = getattr(df, "isStreaming", False)

        if self.postgres_config.enrich_with_match_metadata and match_metadata_df is not None:
            df = self.enricher.enrich_with_match_metadata(df, match_metadata_df)
            stats["match_metadata_enriched"] = True
            if not is_streaming:
                stats["matches_enriched"] = match_metadata_df.count()
        elif self.postgres_config.enrich_with_match_metadata:
            logger.info("Match metadata reference DataFrame not provided; skipping match enrichment")

        if self.postgres_config.enrich_with_player_metadata and player_metadata_df is not None:
            player_columns = self._resolve_player_columns(entity_name, entity_config)
            logger.info("Resolved player columns for %s: %s", entity_name, player_columns)
            if player_columns:
                fuzzy_threshold = self.postgres_config.nickname_matching.get('fuzzy_threshold', 0.85)
                log_failures = self.postgres_config.nickname_matching.get('log_failures', True)
                df = self.enricher.enrich_with_player_metadata(
                    df,
                    player_metadata_df,
                    player_columns,
                    fuzzy_threshold=fuzzy_threshold,
                    log_failures=log_failures
                )
                stats["player_metadata_enriched"] = True
                if not is_streaming:
                    stats["matched_players"] = df.count()
            else:
                logger.info("No player columns configured for enrichment")
        elif self.postgres_config.enrich_with_player_metadata:
            logger.info("Player metadata reference DataFrame not provided; skipping player enrichment")

        return df, stats
