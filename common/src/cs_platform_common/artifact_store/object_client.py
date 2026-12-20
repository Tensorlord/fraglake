"""The S3 operations the store needs, and their boto3 implementation.

``ObjectClient`` is the whole surface the store uses: a conditional create (``If-None-Match: *``,
write-once), size, bounded read, streamed read, listing and batch delete, all in one bucket.
``open_object_client(settings)`` builds the boto3 implementation; boto3 and botocore are optional
extras imported only there. A client library that cannot send ``If-None-Match`` on ``PutObject``
is refused, so that write-once never silently degrades to an overwrite.
"""

from __future__ import annotations

import base64
from collections.abc import Callable, Sequence
from typing import Any, BinaryIO, Protocol

from cs_platform_common.artifact_store.errors import ArtifactStoreError, require
from cs_platform_common.artifact_store.settings import StoreSettings

__all__ = [
    "SIGNING_REGION",
    "Boto3ObjectClient",
    "ObjectClient",
    "open_object_client",
]

# SeaweedFS has no region of its own and accepts any; signing needs one. Nobody sets it differently.
SIGNING_REGION = "us-east-1"
_CONNECT_TIMEOUT_SECONDS = 5
_READ_TIMEOUT_SECONDS = 60
_MAXIMUM_ATTEMPTS = 3
_CHUNK_BYTES = 1024 * 1024
# S3 refuses a DeleteObjects request of more keys than this.
_DELETE_BATCH = 1000
_PRECONDITION_FAILED = 412
_NOT_FOUND = 404
_NOT_FOUND_CODES = frozenset({"404", "NoSuchKey", "NotFound"})


class ObjectClient(Protocol):
    """Object operations in the store's one bucket."""

    def create(self, key: str, body: bytes | BinaryIO, *, sha256: str) -> bool:
        """Store ``body`` at ``key`` unless an object is there; False when one is (nothing written).

        ``sha256`` is the hex digest of ``body``; the server refuses bytes that do not match it.
        """
        ...

    def size(self, key: str) -> int | None:
        """The size of the object at ``key``, or None when there is none."""
        ...

    def read(self, key: str, maximum_bytes: int) -> bytes | None:
        """The object's bytes, or None when absent; refused above ``maximum_bytes``."""
        ...

    def stream(self, key: str, write: Callable[[bytes], object]) -> bool:
        """Pass the object's bytes to ``write`` chunk by chunk; False when there is no object."""
        ...

    def keys(self, prefix: str) -> list[str]:
        """Every key that starts with ``prefix``."""
        ...

    def delete(self, keys: Sequence[str]) -> dict[str, str]:
        """Delete these keys; the server's error code of every key it did not delete."""
        ...


def _status_and_code(error: Any) -> tuple[int | None, str]:
    response = getattr(error, "response", {}) or {}
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return status, str(response.get("Error", {}).get("Code", ""))


class Boto3ObjectClient:
    """``ObjectClient`` over a boto3 S3 client and one bucket."""

    def __init__(self, s3_client: Any, bucket: str) -> None:
        operation = s3_client.meta.service_model.operation_model("PutObject")
        require(
            "IfNoneMatch" in operation.input_shape.members,
            "client_unsupported",
            "this botocore cannot send If-None-Match on PutObject; install a newer boto3",
        )
        self._s3 = s3_client
        self._bucket = bucket

    def _failed(self, operation: str, key: str, error: Exception) -> ArtifactStoreError:
        status, code = _status_and_code(error)
        reason = code or type(error).__name__
        return ArtifactStoreError(
            "store_request_failed", f"{operation} {key}: {reason} (HTTP {status})"
        )

    def create(self, key: str, body: bytes | BinaryIO, *, sha256: str) -> bool:
        from botocore.exceptions import BotoCoreError, ClientError

        checksum = base64.b64encode(bytes.fromhex(sha256)).decode("ascii")
        try:
            self._s3.put_object(
                Bucket=self._bucket, Key=key, Body=body, IfNoneMatch="*", ChecksumSHA256=checksum
            )
        except ClientError as error:
            status, code = _status_and_code(error)
            if status == _PRECONDITION_FAILED or code == "PreconditionFailed":
                return False
            raise self._failed("PutObject", key, error) from None
        except BotoCoreError as error:
            raise self._failed("PutObject", key, error) from None
        return True

    def size(self, key: str) -> int | None:
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            response = self._s3.head_object(Bucket=self._bucket, Key=key)
        except ClientError as error:
            status, code = _status_and_code(error)
            if status == _NOT_FOUND or code in _NOT_FOUND_CODES:
                return None
            raise self._failed("HeadObject", key, error) from None
        except BotoCoreError as error:
            raise self._failed("HeadObject", key, error) from None
        return int(response["ContentLength"])

    def _get(self, key: str) -> Any:
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            return self._s3.get_object(Bucket=self._bucket, Key=key)
        except ClientError as error:
            status, code = _status_and_code(error)
            if status == _NOT_FOUND or code in _NOT_FOUND_CODES:
                return None
            raise self._failed("GetObject", key, error) from None
        except BotoCoreError as error:
            raise self._failed("GetObject", key, error) from None

    def read(self, key: str, maximum_bytes: int) -> bytes | None:
        response = self._get(key)
        if response is None:
            return None
        body = response["Body"]
        try:
            content: bytes = body.read(maximum_bytes + 1)
        finally:
            body.close()
        require(
            len(content) <= maximum_bytes,
            "object_too_large",
            f"{key} is larger than {maximum_bytes} bytes",
        )
        return content

    def stream(self, key: str, write: Callable[[bytes], object]) -> bool:
        response = self._get(key)
        if response is None:
            return False
        body = response["Body"]
        try:
            for chunk in body.iter_chunks(_CHUNK_BYTES):
                write(chunk)
        finally:
            body.close()
        return True

    def keys(self, prefix: str) -> list[str]:
        from botocore.exceptions import BotoCoreError, ClientError

        found: list[str] = []
        try:
            pages = self._s3.get_paginator("list_objects_v2").paginate(
                Bucket=self._bucket, Prefix=prefix
            )
            for page in pages:
                found.extend(item["Key"] for item in page.get("Contents", ()))
        except (ClientError, BotoCoreError) as error:
            raise self._failed("ListObjectsV2", prefix, error) from None
        return found

    def delete(self, keys: Sequence[str]) -> dict[str, str]:
        from botocore.exceptions import BotoCoreError, ClientError

        refused: dict[str, str] = {}
        for start in range(0, len(keys), _DELETE_BATCH):
            batch = keys[start : start + _DELETE_BATCH]
            try:
                response = self._s3.delete_objects(
                    Bucket=self._bucket,
                    Delete={"Objects": [{"Key": key} for key in batch], "Quiet": False},
                )
            except (ClientError, BotoCoreError) as error:
                raise self._failed("DeleteObjects", batch[0], error) from None
            # A denied delete answers 200 and lists the key under Errors.
            refused.update(
                {item["Key"]: str(item.get("Code", "")) for item in response.get("Errors", ())}
            )
        return refused


def open_object_client(settings: StoreSettings) -> Boto3ObjectClient:
    """A boto3-backed client for the store of ``settings`` (path-style, SigV4, bounded retries).

    Raises:
        ImportError: boto3 is not installed (install ``cs-platform-common[boto3]``).
        ArtifactStoreError: ``client_unsupported`` when botocore cannot send ``If-None-Match``.
    """
    require(isinstance(settings, StoreSettings), "settings_invalid", type(settings).__name__)
    try:
        import boto3
        from botocore.config import Config
    except ImportError as exc:
        raise ImportError(
            "the artifact store needs boto3: install cs-platform-common[boto3]"
        ) from exc
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.endpoint_url,
        aws_access_key_id=settings.access_key_id.reveal(),
        aws_secret_access_key=settings.secret_access_key.reveal(),
        region_name=SIGNING_REGION,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=_CONNECT_TIMEOUT_SECONDS,
            read_timeout=_READ_TIMEOUT_SECONDS,
            retries={"max_attempts": _MAXIMUM_ATTEMPTS, "mode": "standard"},
        ),
    )
    return Boto3ObjectClient(s3, settings.bucket)
