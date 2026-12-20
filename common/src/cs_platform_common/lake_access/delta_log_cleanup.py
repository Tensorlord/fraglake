"""Expired Delta log cleanup, kept out of writer commits and run as maintenance.

By default delta-rs deletes the expired files of ``_delta_log`` inside every commit and raises when
that delete fails, although the commit has landed. The delete is one bulk request per 1000 objects
with a 30 s default timeout, which a slow object store exceeds after a pause in writing. So every
writer passes ``writer_post_commit_properties()``, and ``cleanup_expired_logs`` deletes the files on
its own, with a long request timeout and a bounded number of attempts.

delta-rs does not apply the writer properties to the commits of ``optimize`` or to the first commit
of ``vacuum``. Maintenance therefore runs the cleanup before those commits and opens its tables with
``maintenance_storage_options``.

``deltalake`` is an optional extra and is imported inside the functions that need it.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, TypedDict

if TYPE_CHECKING:
    from deltalake import PostCommitHookProperties

__all__ = [
    "LogCleanupResult",
    "cleanup_expired_logs",
    "list_delta_table_uris",
    "maintenance_storage_options",
    "writer_post_commit_properties",
]

logger = logging.getLogger(__name__)

# object_store client option. One request deletes up to 1000 objects; at 8 deletes per second,
# the slowest rate seen, that takes 125 s.
_REQUEST_TIMEOUT_KEY = "timeout"
_REQUEST_TIMEOUT = "300s"
# Each attempt lists the log again, and the store goes on deleting after a request timed out, so
# the attempts converge.
_ATTEMPTS = 5

_S3_SCHEME = "s3://"
_LOG_DIRECTORY = "_delta_log/"


class LogCleanupResult(TypedDict):
    """Outcome for one table; ``status`` is ``cleaned``, ``no_table`` or ``failed``."""

    status: str
    attempts: int
    error: str | None


def writer_post_commit_properties() -> PostCommitHookProperties:
    """``post_commithook_properties`` of every writer commit: checkpoints on, no log cleanup."""
    from deltalake import PostCommitHookProperties

    return PostCommitHookProperties(cleanup_expired_logs=False)


def maintenance_storage_options(storage_options: dict[str, str] | None) -> dict[str, str]:
    """A copy of ``storage_options`` with the long request timeout of maintenance.

    A ``RedactedOptions`` stays one, so the credentials remain masked.
    """
    options: dict[str, str] = {} if storage_options is None else storage_options.copy()
    options[_REQUEST_TIMEOUT_KEY] = _REQUEST_TIMEOUT
    return options


def cleanup_expired_logs(
    table_uri: str, storage_options: dict[str, str] | None
) -> LogCleanupResult:
    """Delete the log files of one table that are past ``delta.logRetentionDuration``.

    Makes no commit. A failure is returned, not raised: the caller reports it, and the files
    stay for the next cleanup. The table property ``delta.enableExpiredLogCleanup`` only
    governs commits and does not stop this cleanup.
    """
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    options = maintenance_storage_options(storage_options)
    error = None
    for attempt in range(1, _ATTEMPTS + 1):
        try:
            DeltaTable(table_uri, storage_options=options).cleanup_metadata()
        except TableNotFoundError as exc:
            return {"status": "no_table", "attempts": attempt, "error": str(exc)}
        except Exception as exc:
            error = str(exc)
            logger.warning(
                "expired log cleanup of %s failed (attempt %d/%d): %s",
                table_uri,
                attempt,
                _ATTEMPTS,
                error,
            )
        else:
            return {"status": "cleaned", "attempts": attempt, "error": None}
    return {"status": "failed", "attempts": _ATTEMPTS, "error": error}


def list_delta_table_uris(s3_client: Any, root_uri: str) -> Sequence[str]:
    """The Delta tables at or directly under ``s3://bucket[/prefix]``, sorted.

    ``root_uri`` itself is returned when it is a table. A directory without a ``_delta_log``
    is not listed.
    """
    if not root_uri.startswith(_S3_SCHEME):
        raise ValueError(f"not an s3:// URI: {root_uri}")
    bucket, _, path = root_uri.removeprefix(_S3_SCHEME).strip("/").partition("/")
    paginator = s3_client.get_paginator("list_objects_v2")

    def directories(prefix: str) -> list[str]:
        return [
            entry["Prefix"]
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/")
            for entry in page.get("CommonPrefixes", [])
        ]

    def is_table(children: list[str]) -> bool:
        return any(child.endswith(f"/{_LOG_DIRECTORY}") for child in children)

    root = f"{path}/" if path else ""
    children = directories(root)
    if is_table(children):
        tables = [root]
    else:
        tables = [child for child in children if is_table(directories(child))]
    return sorted(f"{_S3_SCHEME}{bucket}/{table}".rstrip("/") for table in tables)
