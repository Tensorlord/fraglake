"""In-memory S3 stand-in and builders shared by the artifact store tests."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO

from cs_platform_common.artifact_store import ArtifactStoreError

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
CONFIG_HASH = "c" * 64
GIT_COMMIT = "a" * 40


class FakeObjectClient:
    """One bucket in a dict, with the server rules the store relies on.

    ``create`` is write-once (``If-None-Match: *``) and refuses bytes that do not match the sha256
    the caller sends, like SeaweedFS. ``refused_deletes`` holds keys whose delete is denied.
    """

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.created: list[str] = []
        self.refused_deletes: set[str] = set()

    def create(self, key: str, body: bytes | BinaryIO, *, sha256: str) -> bool:
        data = body if isinstance(body, bytes) else body.read()
        if hashlib.sha256(data).hexdigest() != sha256:
            raise ArtifactStoreError("store_request_failed", f"PutObject {key}: BadDigest")
        if key in self.objects:
            return False
        self.objects[key] = data
        self.created.append(key)
        return True

    def size(self, key: str) -> int | None:
        return len(self.objects[key]) if key in self.objects else None

    def read(self, key: str, maximum_bytes: int) -> bytes | None:
        return self.objects.get(key)

    def stream(self, key: str, write: Callable[[bytes], object]) -> bool:
        if key not in self.objects:
            return False
        data = self.objects[key]
        for start in range(0, len(data), 3):
            write(data[start : start + 3])
        return True

    def keys(self, prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))

    def delete(self, keys: Sequence[str]) -> dict[str, str]:
        refused = {key: "AccessDenied" for key in keys if key in self.refused_deletes}
        for key in keys:
            if key not in refused:
                self.objects.pop(key, None)
        return refused


def facts(**changes: Any) -> dict[str, Any]:
    """Valid facts of a version; each keyword replaces or adds one member."""
    return {"config_hash": CONFIG_HASH, "as_of": "2026-09-20", "git_commit": GIT_COMMIT, **changes}


def write(directory: Path, name: str, content: bytes) -> Path:
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path
