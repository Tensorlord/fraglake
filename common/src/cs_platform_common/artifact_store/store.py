"""The content-addressed store: files by sha256, write-once version manifests, verified pulls.

Objects lie at ``objects/sha256/<first 2 hex>/<sha256>``, one per distinct content. A version is
stored by uploading every file it lists, then creating its manifest with ``If-None-Match: *``: a
version is listed only when it is complete, and a manifest is never replaced. Every read of a file
checks its size and sha256 before the file appears at its destination.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from cs_platform_common.artifact_store.errors import ArtifactStoreError, require
from cs_platform_common.artifact_store.identity import (
    KINDS,
    FileEntry,
    InputRef,
    is_sha256,
    kind_of,
)
from cs_platform_common.artifact_store.manifest import (
    MANIFEST_PREFIX,
    MAXIMUM_MANIFEST_BYTES,
    VersionManifest,
    build_manifest,
    encode_manifest,
    manifest_key,
    parse_manifest,
)
from cs_platform_common.artifact_store.object_client import ObjectClient

__all__ = ["OBJECT_PREFIX", "ArtifactStore", "StoredVersion", "file_entry", "object_key"]

OBJECT_PREFIX = "objects/sha256/"
_FAN_OUT_CHARACTERS = 2
_CHUNK_BYTES = 1024 * 1024
_PARTIAL_SUFFIX = ".partial"


def object_key(sha256: str) -> str:
    require(is_sha256(sha256), "digest_invalid", "not a lowercase sha256")
    return f"{OBJECT_PREFIX}{sha256[:_FAN_OUT_CHARACTERS]}/{sha256}"


def _digest_file(path: Path) -> tuple[int, str]:
    hasher = hashlib.sha256()
    size = 0
    with open(path, "rb") as source:
        while chunk := source.read(_CHUNK_BYTES):
            size += len(chunk)
            hasher.update(chunk)
    return size, hasher.hexdigest()


def file_entry(path_in_version: str, local_path: Path) -> FileEntry:
    """The entry of a local file under ``path_in_version``: its size and sha256 read from disk."""
    require(Path(local_path).is_file(), "file_missing", str(local_path))
    size, sha256 = _digest_file(Path(local_path))
    return FileEntry(path_in_version, size, sha256)


@dataclass(frozen=True)
class StoredVersion:
    """The result of ``put_version``: the version in the store, and whether this call created it."""

    manifest: VersionManifest
    created: bool


class ArtifactStore:
    """Put and get files by sha256 and versions by content id in one bucket."""

    def __init__(self, client: ObjectClient) -> None:
        self._client = client

    # ------------------------------------------------------------------ files

    def put_file(self, local_path: Path) -> str:
        """Store a file under its sha256 (once per content); returns the sha256."""
        size, sha256 = _digest_file(Path(local_path))
        self._put_object(Path(local_path), size, sha256)
        return sha256

    def _put_object(self, local_path: Path, size: int, sha256: str) -> None:
        key = object_key(sha256)
        with open(local_path, "rb") as body:
            created = self._client.create(key, body, sha256=sha256)
        if not created:
            stored = self._client.size(key)
            require(
                stored == size,
                "object_size_mismatch",
                f"object {sha256} holds {stored} bytes, not {size}",
            )

    def get_file(self, sha256: str, size: int, destination: Path) -> None:
        """Write the object of ``sha256`` to ``destination``; it appears only once verified.

        Refused, with nothing left at ``destination``: ``object_missing`` when the store has no
        such object, ``object_digest_mismatch`` when its bytes differ in size or sha256.
        """
        destination = Path(destination)
        partial = destination.with_name(destination.name + _PARTIAL_SUFFIX)
        partial.unlink(missing_ok=True)
        hasher = hashlib.sha256()
        received = 0
        try:
            with open(partial, "xb") as target:

                def write(chunk: bytes) -> None:
                    nonlocal received
                    received += len(chunk)
                    hasher.update(chunk)
                    target.write(chunk)

                found = self._client.stream(object_key(sha256), write)
            require(found, "object_missing", f"no object {sha256}")
            require(
                received == size and hasher.hexdigest() == sha256,
                "object_digest_mismatch",
                f"object {sha256} holds other bytes ({received} received, {size} expected)",
            )
            os.replace(partial, destination)
        finally:
            partial.unlink(missing_ok=True)

    # ------------------------------------------------------------------ versions

    def read_version(self, content_id: str) -> VersionManifest | None:
        """The manifest of a content id, or None when the store holds no such version."""
        kind = kind_of(content_id)
        key = manifest_key(kind, content_id)
        content = self._client.read(key, MAXIMUM_MANIFEST_BYTES)
        if content is None:
            return None
        try:
            manifest = parse_manifest(content)
        except ArtifactStoreError as error:
            raise ArtifactStoreError(error.name, f"{key}: {error.detail}") from None
        require(
            (manifest.kind, manifest.content_id) == (kind, content_id),
            "version_manifest_invalid",
            f"{key} holds the manifest of {manifest.content_id}",
        )
        return manifest

    def require_version(self, content_id: str) -> VersionManifest:
        manifest = self.read_version(content_id)
        require(manifest is not None, "version_unknown", f"the store holds no version {content_id}")
        assert manifest is not None
        return manifest

    def _require_inputs(self, inputs: Iterable[InputRef]) -> None:
        for ref in inputs:
            stored = self.read_version(ref.content_id)
            require(
                stored is not None, "input_unknown", f"the store holds no version {ref.content_id}"
            )
            assert stored is not None
            require(
                stored.digest == ref.digest,
                "input_differs",
                f"{ref.content_id} is stored with digest {stored.digest}, not {ref.digest}",
            )

    def put_version(
        self,
        *,
        kind: str,
        name: str,
        files: Mapping[str, Path],
        inputs: Sequence[InputRef],
        facts: Mapping[str, Any],
        created_at: datetime,
    ) -> StoredVersion:
        """Store a version: every file, then its manifest, created once.

        ``files`` maps the path inside the version to the local file. Every input must be a stored
        version with that digest. When the store already holds this version (same digest), it is
        kept as it is and returned with ``created=False``; a different version under the same
        content id is refused as ``content_id_collision``.
        """
        entries = [file_entry(path, local) for path, local in files.items()]
        manifest = build_manifest(
            kind=kind, name=name, files=entries, inputs=inputs, facts=facts, created_at=created_at
        )
        self._require_inputs(manifest.inputs)
        local = {path: Path(source) for path, source in files.items()}
        for entry in manifest.files:
            self._put_object(local[entry.path], entry.size, entry.sha256)
            # The bytes may have changed between hashing and upload; the server's checksum check
            # refuses that, and this keeps a racing local writer from going unnoticed.
            require(
                file_entry(entry.path, local[entry.path]) == entry,
                "file_changed",
                f"{entry.path} changed while it was stored",
            )
        if self._client.create(manifest.key, encode_manifest(manifest), sha256=_sha(manifest)):
            return StoredVersion(manifest, True)
        stored = self.read_version(manifest.content_id)
        require(
            stored is not None,
            "store_request_failed",
            f"{manifest.content_id} was refused as existing and cannot be read",
        )
        assert stored is not None
        require(
            stored.digest == manifest.digest,
            "content_id_collision",
            f"{manifest.content_id} names the version with digest {stored.digest}, "
            f"not {manifest.digest}",
        )
        return StoredVersion(stored, False)

    def versions(self, kinds: Iterable[str] = KINDS) -> list[VersionManifest]:
        """Every stored manifest of ``kinds``, by kind, then creation time, then content id."""
        found: list[VersionManifest] = []
        for kind in kinds:
            require(kind in KINDS, "kind_unknown", repr(kind))
            prefix = f"{MANIFEST_PREFIX}{kind}/"
            for key in self._client.keys(prefix):
                identifier = key[len(prefix) :].removesuffix(".json")
                try:
                    valid = manifest_key(kind, identifier) == key
                except ArtifactStoreError:
                    valid = False
                require(valid, "version_manifest_invalid", f"{key} is not the key of a manifest")
                manifest = self.read_version(identifier)
                # A version removed between the listing and the read is no longer one.
                if manifest is not None:
                    found.append(manifest)
        return sorted(
            found, key=lambda item: (KINDS.index(item.kind), item.created_at, item.content_id)
        )

    def pull(
        self, content_id: str, destination: Path, *, expected_digest: str | None
    ) -> VersionManifest:
        """Write every file of a version under ``destination``, each verified by size and sha256.

        ``expected_digest`` (for example the registry's) must equal the stored version's digest.
        A file that fails verification is refused and never appears at its path.
        """
        manifest = self.require_version(content_id)
        require(
            expected_digest is None or manifest.digest == expected_digest,
            "version_differs",
            f"{content_id} is stored with digest {manifest.digest}, not {expected_digest}",
        )
        root = Path(destination)
        for entry in manifest.files:
            target = root.joinpath(*entry.path.split("/"))
            target.parent.mkdir(parents=True, exist_ok=True)
            self.get_file(entry.sha256, entry.size, target)
        return manifest

    # ------------------------------------------------------------------ removal (gc)

    def delete_objects(self, sha256s: Iterable[str]) -> dict[str, str]:
        """Delete objects by sha256; the server's code of each one it did not delete."""
        keys = {object_key(sha256): sha256 for sha256 in sha256s}
        refused = self._client.delete(sorted(keys))
        return {keys[key]: code for key, code in refused.items() if key in keys}

    def delete_manifests(self, manifests: Iterable[VersionManifest]) -> dict[str, str]:
        """Delete version manifests; the server's code of each content id whose manifest stays."""
        keys = {manifest.key: manifest.content_id for manifest in manifests}
        refused = self._client.delete(sorted(keys))
        return {keys[key]: code for key, code in refused.items() if key in keys}


def _sha(manifest: VersionManifest) -> str:
    return hashlib.sha256(encode_manifest(manifest)).hexdigest()
