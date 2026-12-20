"""MinIO client for storing large data objects instead of XCom."""

import json
import logging
import shutil
import tempfile
import requests
from io import BytesIO
from pathlib import Path
from typing import Any, List, Optional
from uuid import uuid4

import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from minio import Minio
from minio.error import S3Error

from cs_platform_common.lake_access import LakeSettings, boto3_client_kwargs
from cs_data_pipeline.utils.retry import (
    REQUESTS_TRANSIENT_EXCEPTIONS,
    call_with_retry,
)

logger = logging.getLogger(__name__)


class MinIOClient:
    """Client for storing/retrieving data from MinIO."""

    def __init__(
        self,
        settings: Optional[LakeSettings] = None,
        bucket: str = None,
    ):
        """Initialize MinIO client.

        Args:
            settings: Validated OVH lake settings. When omitted, read the required
                ``OVH_S3_*`` environment contract at construction time.
            bucket: Optional bucket override for non-lake objects.
        """
        self.settings = settings or LakeSettings.from_environment()
        self.endpoint = self.settings.endpoint_url
        self.endpoint_clean = self.settings.endpoint_host
        self.access_key = self.settings.access_key_id.reveal()
        self.secret_key = self.settings.secret_access_key.reveal()
        self.bucket = bucket or self.settings.bucket
        self.secure = self.endpoint.startswith("https://")

        # Initialize MinIO client (for legacy operations)
        self.client = Minio(
            self.endpoint_clean,
            access_key=self.access_key,
            secret_key=self.secret_key,
            secure=self.secure,
        )

        # Initialize boto3 S3 client (for S3-compatible operations with proper credentials)
        self.s3_client = boto3.client("s3", **boto3_client_kwargs(self.settings))

        # Ensure bucket exists
        self._ensure_bucket_exists()

    def _ensure_bucket_exists(self):
        """Create bucket if it doesn't exist."""
        try:
            if not self.client.bucket_exists(self.bucket):
                self.client.make_bucket(self.bucket)
                logger.info(f"Created MinIO bucket: {self.bucket}")
        except S3Error as e:
            logger.warning(f"Bucket check/create failed: {e}")

    def put_json(self, data: Any, prefix: str = "xcom") -> str:
        """Store JSON data in MinIO and return reference path.

        Args:
            data: Data to store (will be JSON serialized)
            prefix: Object key prefix (default: "xcom")

        Returns:
            MinIO object path (reference to store in XCom)
        """
        # Generate unique object key
        object_key = f"{prefix}/{uuid4()}.json"

        # Serialize to JSON
        json_data = json.dumps(data, default=str)
        json_bytes = json_data.encode("utf-8")

        # Upload to MinIO - wrap bytes in BytesIO for file-like interface
        try:
            self.client.put_object(
                self.bucket,
                object_key,
                data=BytesIO(json_bytes),
                length=len(json_bytes),
                content_type="application/json",
            )
            logger.info(f"Stored data in MinIO: s3://{self.bucket}/{object_key}")
            return f"s3://{self.bucket}/{object_key}"

        except S3Error as e:
            logger.error(f"Failed to upload to MinIO: {e}")
            raise

    def get_json(self, reference: str) -> Any:
        """Retrieve JSON data from MinIO using reference path.

        Args:
            reference: MinIO object path (e.g., "s3://bucket/key")

        Returns:
            Deserialized data
        """
        # Parse reference (e.g., "s3://hltv_backend_data/xcom/uuid.json")
        if not reference.startswith("s3://"):
            raise ValueError(f"Invalid MinIO reference: {reference}")

        parts = reference.replace("s3://", "").split("/", 1)
        bucket = parts[0]
        object_key = parts[1] if len(parts) > 1 else ""

        try:
            # Download from MinIO using boto3 (ensures proper credentials)
            response = self.s3_client.get_object(Bucket=bucket, Key=object_key)
            json_data = response['Body'].read().decode("utf-8")

            # Deserialize
            data = json.loads(json_data)
            logger.info(f"Retrieved data from MinIO: {reference}")
            return data

        except ClientError as e:
            logger.error(f"Failed to download from MinIO: {e}")
            raise
        except NoCredentialsError as e:
            logger.error(f"No credentials available to access MinIO: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error downloading from MinIO: {e}")
            raise

    def delete_object(self, reference: str):
        """Delete object from MinIO.

        Args:
            reference: MinIO object path (e.g., "s3://bucket/key")
        """
        if not reference.startswith("s3://"):
            raise ValueError(f"Invalid MinIO reference: {reference}")

        parts = reference.replace("s3://", "").split("/", 1)
        bucket = parts[0]
        object_key = parts[1] if len(parts) > 1 else ""

        try:
            self.client.remove_object(bucket, object_key)
            logger.info(f"Deleted from MinIO: {reference}")
        except S3Error as e:
            logger.warning(f"Failed to delete from MinIO: {e}")

    def put_file(
        self,
        file_data: bytes,
        object_name: str,
        bucket: Optional[str] = None,
        content_type: str = "application/octet-stream",
    ) -> str:
        """Upload file bytes to MinIO with a custom name.

        Args:
            file_data: File content as bytes
            object_name: Object name/key in MinIO (e.g., "demos/12345-demo.dem")
            bucket: Bucket name (default: self.bucket)
            content_type: MIME type (default: "application/octet-stream")

        Returns:
            MinIO object path (e.g., "s3://bucket/object_name")
        """
        target_bucket = bucket or self.bucket

        # Ensure bucket exists (using boto3)
        try:
            self.s3_client.head_bucket(Bucket=target_bucket)
        except ClientError:
            # Bucket doesn't exist, create it
            try:
                self.s3_client.create_bucket(Bucket=target_bucket)
                logger.info(f"Created MinIO bucket: {target_bucket}")
            except ClientError as e:
                logger.warning(f"Bucket check/create failed for {target_bucket}: {e}")

        try:
            # Upload using boto3
            self.s3_client.put_object(
                Bucket=target_bucket,
                Key=object_name,
                Body=file_data,
                ContentType=content_type,
            )
            logger.info(f"Uploaded file to MinIO: s3://{target_bucket}/{object_name} ({len(file_data)} bytes)")
            return f"s3://{target_bucket}/{object_name}"

        except ClientError as e:
            logger.error(f"Failed to upload file to MinIO: {e}")
            raise

    def download_and_store_file(
        self,
        url: str,
        object_name: str,
        bucket: Optional[str] = None,
        content_type: str = "application/zip",
        timeout: int = 600,
        part_size: int = 50 * 1024 * 1024,  # 50MB chunks for multipart upload
        headers: Optional[dict] = None,
        cookies: Optional[dict] = None,
    ) -> str:
        """Download a file from URL and stream it directly to MinIO (memory efficient).

        Uses streaming upload to handle large files (>500MB) without loading into memory.
        Supports multipart upload for efficient handling of large files.

        Args:
            url: URL to download file from
            object_name: Object name/key in MinIO (e.g., "demos/12345-demo.zip")
            bucket: Bucket name (default: self.bucket)
            content_type: MIME type (default: "application/zip" for demo files)
            timeout: Download timeout in seconds (default: 600 = 10 minutes)
            part_size: Chunk size for multipart upload (default: 50MB)
            headers: Optional HTTP headers for download request
            cookies: Optional cookies for download request

        Returns:
            MinIO object path (e.g., "s3://bucket/object_name")
        """
        target_bucket = bucket or self.bucket

        # Ensure bucket exists
        try:
            if not self.client.bucket_exists(target_bucket):
                self.client.make_bucket(target_bucket)
                logger.info(f"Created MinIO bucket: {target_bucket}")
        except S3Error as e:
            logger.warning(f"Bucket check/create failed for {target_bucket}: {e}")

        logger.info(f"Streaming file from {url} directly to MinIO")

        try:
            # Build request parameters
            request_kwargs = {
                "timeout": timeout,
                "stream": True,
            }
            if headers:
                request_kwargs["headers"] = headers
            if cookies:
                request_kwargs["cookies"] = cookies

            # Stream the download (don't load into memory).
            #
            # F7 3.4: the initial GET is a read-only, idempotent
            # network read, so wrap ONLY this call in a bounded retry -- a
            # transient ConnectionError/Timeout while establishing the
            # connection can be safely re-issued. On exhaustion the original
            # exception is re-raised unchanged and still lands in the existing
            # ``except requests.RequestException`` handler below. The subsequent
            # streaming upload to MinIO is deliberately NOT wrapped.
            response = call_with_retry(
                lambda: requests.get(url, **request_kwargs),
                retry_on=REQUESTS_TRANSIENT_EXCEPTIONS,
                description=f"GET {url}",
            )
            response.raise_for_status()

            # Get content length if available for progress tracking
            content_length = response.headers.get('Content-Length')
            if content_length:
                logger.info(f"File size: {int(content_length) / (1024*1024):.2f} MB")

            # Stream directly to MinIO using response.raw
            # response.raw is a file-like object that can be read in chunks
            response.raw.decode_content = True  # Handle compressed responses

            self.client.put_object(
                target_bucket,
                object_name,
                data=response.raw,
                length=-1,  # Unknown length for streaming (MinIO will handle it)
                content_type=content_type,
                part_size=part_size,  # Use multipart upload for large files
            )

            logger.info(f"Successfully streamed file to MinIO: s3://{target_bucket}/{object_name}")
            return f"s3://{target_bucket}/{object_name}"

        except requests.RequestException as e:
            logger.error(f"Failed to download file from {url}: {e}")
            raise
        except S3Error as e:
            logger.error(f"Failed to upload streamed file to MinIO: {e}")
            raise
        except Exception as e:
            logger.error(f"Failed to stream file to MinIO: {e}")
            raise
        finally:
            # Ensure response is closed
            if 'response' in locals():
                response.close()

    def download_to_temp(
        self,
        s3_path: str,
        suffix: Optional[str] = None,
        prefix: str = "minio_download_",
    ) -> Path:
        """Download an object from MinIO to a temporary file.

        Args:
            s3_path: S3 path to the object (e.g., "s3://bucket/key")
            suffix: File suffix/extension (e.g., ".zip")
            prefix: Temporary file prefix (default: "minio_download_")

        Returns:
            Path to the temporary file (caller responsible for cleanup)

        Raises:
            ValueError: If s3_path is invalid
            S3Error: If download fails
        """
        # Parse S3 path
        if not s3_path.startswith("s3://"):
            raise ValueError(f"Invalid S3 path format: {s3_path}")

        path_without_prefix = s3_path[5:]
        parts = path_without_prefix.split("/", 1)

        if len(parts) != 2:
            raise ValueError(f"Invalid S3 path format: {s3_path}")

        bucket, object_key = parts

        # Create temporary file
        temp_file = tempfile.NamedTemporaryFile(delete=False, suffix=suffix, prefix=prefix)
        temp_path = Path(temp_file.name)
        temp_file.close()

        try:
            # Download from MinIO
            response = self.client.get_object(bucket, object_key)
            with open(temp_path, "wb") as f:
                shutil.copyfileobj(response, f)
            response.close()
            response.release_conn()

            logger.info(
                "Downloaded %s to temporary file %s (%.2f MB)",
                s3_path,
                temp_path,
                temp_path.stat().st_size / 1024 / 1024,
            )
            return temp_path

        except S3Error as e:
            # Clean up temp file on error
            temp_path.unlink(missing_ok=True)
            logger.error(f"Failed to download from MinIO: {e}")
            raise
        except Exception as e:
            # Clean up temp file on error
            temp_path.unlink(missing_ok=True)
            logger.error(f"Failed to download to temp file: {e}")
            raise

    def copy_object(
        self,
        source_s3_path: str,
        dest_s3_path: str,
        remove_source: bool = False,
    ) -> str:
        """Copy or move an object within MinIO.

        Args:
            source_s3_path: Source S3 path (e.g., "s3://bucket/source/key")
            dest_s3_path: Destination S3 path (e.g., "s3://bucket/dest/key")
            remove_source: If True, delete source after copy (move operation)

        Returns:
            Destination S3 path

        Raises:
            ValueError: If S3 paths are invalid
            S3Error: If copy/delete fails
        """
        # Parse source path
        if not source_s3_path.startswith("s3://"):
            raise ValueError(f"Invalid source S3 path: {source_s3_path}")

        source_parts = source_s3_path[5:].split("/", 1)
        if len(source_parts) != 2:
            raise ValueError(f"Invalid source S3 path: {source_s3_path}")
        source_bucket, source_key = source_parts

        # Parse destination path
        if not dest_s3_path.startswith("s3://"):
            raise ValueError(f"Invalid destination S3 path: {dest_s3_path}")

        dest_parts = dest_s3_path[5:].split("/", 1)
        if len(dest_parts) != 2:
            raise ValueError(f"Invalid destination S3 path: {dest_s3_path}")
        dest_bucket, dest_key = dest_parts

        try:
            # Ensure destination bucket exists
            if not self.client.bucket_exists(dest_bucket):
                self.client.make_bucket(dest_bucket)
                logger.info(f"Created MinIO bucket: {dest_bucket}")

            # Copy object
            from minio.commonconfig import CopySource

            self.client.copy_object(
                dest_bucket,
                dest_key,
                CopySource(source_bucket, source_key),
            )

            logger.info("Copied %s to %s", source_s3_path, dest_s3_path)

            # Remove source if requested (move operation)
            if remove_source:
                self.client.remove_object(source_bucket, source_key)
                logger.info("Removed source object: %s", source_s3_path)

            return dest_s3_path

        except S3Error as e:
            logger.error(f"Failed to copy object: {e}")
            raise

    def list_objects_in_path(
        self,
        bucket: Optional[str] = None,
        prefix: str = "",
        recursive: bool = True,
    ) -> List[str]:
        """List all objects under a prefix in MinIO.

        Args:
            bucket: Bucket name (default: self.bucket)
            prefix: Object key prefix to filter by (default: "" for all)
            recursive: List recursively (default: True)

        Returns:
            List of object keys

        Raises:
            S3Error: If listing fails
        """
        target_bucket = bucket or self.bucket

        try:
            objects = self.client.list_objects(
                target_bucket,
                prefix=prefix,
                recursive=recursive,
            )

            object_keys = [obj.object_name for obj in objects]

            logger.info(
                "Found %d object(s) in s3://%s/%s",
                len(object_keys),
                target_bucket,
                prefix or "(root)",
            )

            return object_keys

        except S3Error as e:
            logger.error(f"Failed to list objects in bucket {target_bucket}: {e}")
            raise
