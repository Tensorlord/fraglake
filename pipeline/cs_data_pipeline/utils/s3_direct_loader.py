"""Direct S3 data loader for CS2 demo and player data.

This module provides utilities to load data directly to S3 without going through
Databricks, then create external tables in Unity Catalog for querying.
"""

import logging
import os
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from cs_data_pipeline.config.required_env import require_env
from cs_data_pipeline.utils.config import resolve

logger = logging.getLogger(__name__)


class S3DirectLoader:
    """Direct S3 loader for CS2 data with external table support."""

    def __init__(
        self,
        bucket_name: str = None,
        aws_access_key_id: str = None,
        aws_secret_access_key: str = None,
        aws_region: str = "us-east-1",
        base_prefix: str = "cs-data-lake/bronze/"
    ):
        """Initialize S3 direct loader.

        Args:
            bucket_name: S3 bucket name (else the S3_BUCKET_DATA_LAKE env var; no default)
            aws_access_key_id: AWS access key (defaults to environment)
            aws_secret_access_key: AWS secret key (defaults to environment)
            aws_region: AWS region (defaults to us-east-1)
            base_prefix: Base prefix for data (defaults to cs-data-lake/bronze/)
        """
        self.bucket_name = bucket_name or require_env("S3_BUCKET_DATA_LAKE")
        # `aws_region` / `base_prefix` have no env-var fallback in the original
        # code -- left inline.
        self.aws_region = aws_region
        self.base_prefix = base_prefix.rstrip('/')

        # AWS credentials
        self.aws_access_key_id = resolve(aws_access_key_id, "AWS_ACCESS_KEY_ID")
        self.aws_secret_access_key = resolve(aws_secret_access_key, "AWS_SECRET_ACCESS_KEY")

        if not all([self.aws_access_key_id, self.aws_secret_access_key]):
            raise ValueError(
                "AWS credentials not configured. Set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY "
                "environment variables or pass them explicitly."
            )

        # Initialize boto3 session and client
        import boto3
        self.session = boto3.Session(
            aws_access_key_id=self.aws_access_key_id,
            aws_secret_access_key=self.aws_secret_access_key,
            region_name=self.aws_region
        )
        self.s3_client = self.session.client('s3')

        logger.info(f"Initialized S3DirectLoader for bucket: {self.bucket_name}")

    def _get_table_s3_path(self, table_name: str) -> str:
        """Get S3 path for a specific table.

        Args:
            table_name: Table name (e.g., 'kill_events')

        Returns:
            S3 path with prefix (e.g., 'cs-data-lake/bronze/cs_data/kill_events/')
        """
        return f"{self.base_prefix}/cs_data/{table_name}/"

    def _upload_parquet_file(
        self,
        local_file_path: str,
        table_name: str,
        filename: str,
        partition_path: Optional[str] = None
    ) -> str:
        """Upload a Parquet file to S3.

        Args:
            local_file_path: Path to local Parquet file
            table_name: Target table name
            filename: Target filename
            partition_path: Optional partition path (e.g., 'match_id=12345/')

        Returns:
            S3 URI of uploaded file
        """
        s3_prefix = self._get_table_s3_path(table_name)
        if partition_path:
            s3_key = f"{s3_prefix}{partition_path}{filename}"
        else:
            s3_key = f"{s3_prefix}{filename}"

        try:
            self.s3_client.upload_file(
                Filename=local_file_path,
                Bucket=self.bucket_name,
                Key=s3_key
            )

            s3_uri = f"s3://{self.bucket_name}/{s3_key}"
            logger.info(f"✓ Uploaded {local_file_path} to {s3_uri}")
            return s3_uri

        except ClientError as e:
            logger.error(f"✗ Failed to upload {local_file_path} to S3: {e}")
            raise

    def load_parquet_table(
        self,
        local_parquet_path: str,
        table_name: str,
        match_id: int,
        metadata: Optional[Dict[str, Any]] = None,
        partition_by_match: bool = True
    ) -> Dict[str, Any]:
        """Load a Parquet file to S3 with optional metadata enrichment.

        Args:
            local_parquet_path: Path to local Parquet file
            table_name: Target table name
            match_id: Match ID for partitioning/metadata
            metadata: Additional metadata to add
            partition_by_match: Whether to partition by match_id

        Returns:
            Dict with upload info and row count
        """
        if not Path(local_parquet_path).exists():
            raise FileNotFoundError(f"Parquet file not found: {local_parquet_path}")

        # Read the Parquet file to get row count and schema
        df = pd.read_parquet(local_parquet_path, engine='pyarrow')
        row_count = len(df)

        if row_count == 0:
            logger.warning(f"Empty Parquet file: {local_parquet_path}")
            return {"row_count": 0, "s3_uri": None}

        logger.info(f"Loading {row_count} rows for table {table_name} from {local_parquet_path}")

        # Enrich with metadata if provided
        if metadata:
            for key, value in metadata.items():
                df[key] = value
            logger.info(f"Enriched data with metadata: {list(metadata.keys())}")

        # Create a temporary Parquet with enriched data
        import tempfile
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as temp_file:
            temp_path = temp_file.name

            # Write enriched data to temp Parquet
            df.to_parquet(temp_path, engine='pyarrow', compression='snappy')

            try:
                # Upload to S3
                partition_path = f"match_id={match_id}/" if partition_by_match else None
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                filename = f"{match_id}_{timestamp}.parquet"

                s3_uri = self._upload_parquet_file(
                    temp_path, table_name, filename, partition_path
                )

                return {
                    "row_count": row_count,
                    "s3_uri": s3_uri,
                    "table_name": table_name,
                    "match_id": match_id,
                    "partition_path": partition_path,
                    "filename": filename,
                    "metadata_added": list(metadata.keys()) if metadata else []
                }

            finally:
                # Clean up temp file
                try:
                    os.unlink(temp_path)
                except OSError:
                    pass

    def load_multiple_tables(
        self,
        conversion_result: Dict[str, Any],
        match_id: int,
        metadata: Optional[Dict[str, Any]] = None,
        table_mapping: Optional[Dict[str, str]] = None
    ) -> Dict[str, Dict[str, Any]]:
        """Load multiple Parquet tables from conversion result.

        Args:
            conversion_result: Output from convert_json_to_parquet task
            match_id: Match ID for partitioning/metadata
            metadata: Base metadata to add to all tables
            table_mapping: Optional mapping of filenames to table names

        Returns:
            Dict mapping table names to load results
        """
        parquet_files = conversion_result.get("parquet_files", [])

        if not parquet_files:
            logger.warning("No Parquet files in conversion result")
            return {}

        logger.info(f"Loading {len(parquet_files)} Parquet tables to S3")

        # Default table mapping (JSON filename -> table name)
        default_mapping = {
            "bomb_events": "bomb_events",
            "damage_events": "damage_events",
            "economy_events": "economy_events",
            "flash_events": "flash_events",
            "grenade_events": "grenade_events",
            "kill_events": "kill_events",
            "player_states": "player_states",
            "round_events": "round_events",
            "team_states": "team_states",
            "weapon_fire_events": "weapon_fire_events",
        }

        table_mapping = table_mapping or default_mapping

        results = {}

        for parquet_file_path in parquet_files:
            local_file = Path(parquet_file_path)
            table_name = local_file.stem

            # Skip if not in mapping
            if table_name not in table_mapping:
                logger.info(f"Skipping {table_name} (not in table mapping)")
                continue

            if not local_file.exists():
                logger.error(f"File not found: {local_file}")
                continue

            try:
                result = self.load_parquet_table(
                    local_parquet_path=str(local_file),
                    table_name=table_mapping[table_name],
                    match_id=match_id,
                    metadata=metadata,
                    partition_by_match=True
                )

                results[table_mapping[table_name]] = result
                logger.info(f"✓ Loaded {table_mapping[table_name]}: {result['row_count']} rows")

            except Exception as e:
                logger.error(f"✗ Failed to load {table_name}: {e}", exc_info=True)
                continue

        return results

    def create_table_metadata_json(self, table_name: str) -> Dict[str, Any]:
        """Create metadata for Unity Catalog external table creation.

        Args:
            table_name: Name of the table

        Returns:
            Dict with table metadata for external table creation
        """
        s3_path = self._get_table_s3_path(table_name)
        s3_uri = f"s3://{self.bucket_name}/{s3_path}"

        return {
            "table_name": table_name,
            "s3_uri": s3_uri,
            "s3_path": s3_path,
            "bucket": self.bucket_name,
            "format": "parquet",
            "compression": "snappy",
            "partition_columns": ["match_id"] if table_name != "round_events" else None,
            "created_at": datetime.now().isoformat()
        }

    def list_table_files(self, table_name: str, match_id: Optional[int] = None) -> List[str]:
        """List files for a specific table in S3.

        Args:
            table_name: Table name to list files for
            match_id: Optional match_id to filter by partition

        Returns:
            List of S3 URIs for the table files
        """
        s3_prefix = self._get_table_s3_path(table_name)

        if match_id:
            s3_prefix += f"match_id={match_id}/"

        try:
            response = self.s3_client.list_objects_v2(
                Bucket=self.bucket_name,
                Prefix=s3_prefix
            )

            files = []
            for obj in response.get('Contents', []):
                if obj['Key'].endswith('.parquet'):
                    s3_uri = f"s3://{self.bucket_name}/{obj['Key']}"
                    files.append(s3_uri)

            logger.info(f"Found {len(files)} files for {table_name}" + (f" (match_id={match_id})" if match_id else ""))
            return files

        except ClientError as e:
            logger.error(f"Failed to list files for {table_name}: {e}")
            return []

    def get_table_size_info(self, table_name: str) -> Dict[str, Any]:
        """Get size information for a table in S3.

        Args:
            table_name: Table name to get info for

        Returns:
            Dict with size and file count information
        """
        s3_prefix = self._get_table_s3_path(table_name)

        try:
            paginator = self.s3_client.get_paginator('list_objects_v2')
            pages = paginator.paginate(Bucket=self.bucket_name, Prefix=s3_prefix)

            total_size = 0
            file_count = 0
            partitions = set()

            for page in pages:
                for obj in page.get('Contents', []):
                    if obj['Key'].endswith('.parquet'):
                        total_size += obj['Size']
                        file_count += 1

                        # Extract partition info
                        key_parts = obj['Key'].split('/')
                        for part in key_parts:
                            if part.startswith('match_id='):
                                partitions.add(part.split('=')[1])

            return {
                "table_name": table_name,
                "total_size_bytes": total_size,
                "total_size_mb": round(total_size / (1024 * 1024), 2),
                "file_count": file_count,
                "partition_count": len(partitions),
                "partitions": sorted(list(partitions))
            }

        except ClientError as e:
            logger.error(f"Failed to get size info for {table_name}: {e}")
            return {
                "table_name": table_name,
                "total_size_bytes": 0,
                "total_size_mb": 0,
                "file_count": 0,
                "partition_count": 0,
                "partitions": []
            }


class S3PlayerDataLoader(S3DirectLoader):
    """Specialized loader for player data."""

    def __init__(self, **kwargs):
        """Initialize player data loader with different base prefix."""
        kwargs['base_prefix'] = kwargs.get('base_prefix', 'cs-data-lake/bronze/dim_players/')
        super().__init__(**kwargs)

    def load_player_records(
        self,
        player_records: List[Dict[str, Any]],
        as_of_date: date = None
    ) -> Dict[str, int]:
        """Load player records directly to S3.

        Args:
            player_records: List of player records
            as_of_date: As-of date for SCD Type 2

        Returns:
            Mapping of hltv_player_id to row number/index
        """
        if not player_records:
            logger.warning("No player records to load")
            return {}

        as_of_date = as_of_date or date.today()
        logger.info(f"Loading {len(player_records)} player records to S3")

        # Convert to DataFrame
        df = pd.DataFrame(player_records)

        # Add SCD metadata
        df['valid_from'] = as_of_date
        df['valid_to'] = None  # Current record
        df['is_current'] = True
        df['created_at'] = datetime.now()

        # Create temporary Parquet file
        import tempfile
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as temp_file:
            temp_path = temp_file.name

            try:
                df.to_parquet(temp_path, engine='pyarrow', compression='snappy')

                # Upload with timestamp
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                filename = f"players_{timestamp}.parquet"

                s3_uri = self._upload_parquet_file(temp_path, "dim_players", filename)

                logger.info(f"✓ Loaded {len(player_records)} player records to {s3_uri}")

                # Return mapping of hltv_player_id to index (simulating player_key)
                mapping = {}
                for i, record in enumerate(player_records):
                    hltv_id = record.get('hltv_player_id')
                    if hltv_id:
                        mapping[str(hltv_id)] = i + 1  # 1-based indexing

                return mapping

            finally:
                # Clean up temp file
                try:
                    os.unlink(temp_path)
                except OSError:
                    pass

    def load_player_snapshots(
        self,
        player_metrics_list: List[Dict[str, Any]],
        snapshot_date: date = None
    ) -> int:
        """Load player performance snapshots to S3.

        Args:
            player_metrics_list: List of player metrics
            snapshot_date: Snapshot date

        Returns:
            Number of snapshots loaded
        """
        if not player_metrics_list:
            logger.warning("No player metrics to load")
            return 0

        snapshot_date = snapshot_date or date.today()
        logger.info(f"Loading {len(player_metrics_list)} player snapshots to S3")

        # Convert to DataFrame
        df = pd.DataFrame(player_metrics_list)

        # Add snapshot metadata
        df['snapshot_date'] = snapshot_date
        df['created_at'] = datetime.now()

        # Create temporary Parquet file
        import tempfile
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as temp_file:
            temp_path = temp_file.name

            try:
                df.to_parquet(temp_path, engine='pyarrow', compression='snappy')

                # Upload with timestamp
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                filename = f"player_snapshots_{snapshot_date}_{timestamp}.parquet"

                s3_uri = self._upload_parquet_file(temp_path, "fact_players", filename)

                logger.info(f"✓ Loaded {len(player_metrics_list)} player snapshots to {s3_uri}")
                return len(player_metrics_list)

            finally:
                # Clean up temp file
                try:
                    os.unlink(temp_path)
                except OSError:
                    pass