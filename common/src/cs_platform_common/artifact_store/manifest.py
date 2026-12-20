"""Version manifests: the one immutable JSON document that lists a stored version.

A manifest lies at ``versions/<kind>/<content id>.json``. Members: ``schema_version, kind,
content_id, digest, name, created_at, files[{path, bytes, sha256}], inputs[{kind, content_id,
digest}], facts``. ``facts`` is a JSON object that holds at least ``config_hash`` (sha256 of the
configuration), ``as_of`` (ISO day) and ``git_commit`` (40 hex digits); any further member is the
producer's. Reading a manifest recomputes its digest and content id from its files and inputs, so a
manifest that was edited by hand is refused.
"""

from __future__ import annotations

import copy
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any

from cs_platform_common.artifact_store.canonical import canonical_json, parse_strict_json
from cs_platform_common.artifact_store.errors import ArtifactStoreError, require
from cs_platform_common.artifact_store.identity import (
    KIND_PREFIXES,
    FileEntry,
    InputRef,
    content_id,
    identity_digest,
    kind_of,
)

__all__ = [
    "MANIFEST_PREFIX",
    "MAXIMUM_MANIFEST_BYTES",
    "REQUIRED_FACTS",
    "SCHEMA_VERSION",
    "VersionManifest",
    "build_manifest",
    "encode_manifest",
    "format_timestamp",
    "manifest_key",
    "parse_manifest",
    "parse_timestamp",
]

SCHEMA_VERSION = 1
MANIFEST_PREFIX = "versions/"
_MANIFEST_SUFFIX = ".json"
# Far above a real manifest (a few kilobytes); a larger object is refused before it is parsed.
MAXIMUM_MANIFEST_BYTES = 8 * 1024 * 1024
REQUIRED_FACTS = ("config_hash", "as_of", "git_commit")
_MEMBERS = frozenset(
    {
        "schema_version",
        "kind",
        "content_id",
        "digest",
        "name",
        "created_at",
        "files",
        "inputs",
        "facts",
    }
)
_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z")
_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
_GIT_COMMIT = re.compile(r"[0-9a-f]{40}")
_CONFIG_HASH = re.compile(r"[0-9a-f]{64}")
_MAXIMUM_NAME_CHARACTERS = 200
_INVALID = "version_manifest_invalid"


def format_timestamp(moment: datetime) -> str:
    """UTC with microseconds and a ``Z``; a naive datetime is refused."""
    require(moment.tzinfo is not None, "timestamp_invalid", "a creation time needs a time zone")
    return moment.astimezone(UTC).strftime(_TIMESTAMP_FORMAT)


def parse_timestamp(text: object) -> datetime:
    require(
        isinstance(text, str) and _TIMESTAMP.fullmatch(text) is not None,
        "timestamp_invalid",
        f"{text!r} is not YYYY-MM-DDTHH:MM:SS.ffffffZ",
    )
    assert isinstance(text, str)
    try:
        return datetime.strptime(text, _TIMESTAMP_FORMAT).replace(tzinfo=UTC)
    except ValueError:
        raise ArtifactStoreError("timestamp_invalid", repr(text)) from None


def manifest_key(kind: str, identifier: str) -> str:
    require(kind_of(identifier) == kind, "content_id_invalid", f"{identifier} is not a {kind}")
    return f"{MANIFEST_PREFIX}{kind}/{identifier}{_MANIFEST_SUFFIX}"


def _require_facts(facts: object) -> dict[str, Any]:
    require(isinstance(facts, Mapping), _INVALID, "facts is not an object")
    assert isinstance(facts, Mapping)
    # A deep copy through JSON: what is stored is exactly what is kept, and NaN is refused.
    copied: dict[str, Any] = json.loads(canonical_json(dict(facts)))
    missing = [member for member in REQUIRED_FACTS if member not in copied]
    require(not missing, _INVALID, f"facts lack {', '.join(missing)}")
    config_hash, as_of, commit = (copied[member] for member in REQUIRED_FACTS)
    require(
        isinstance(config_hash, str) and _CONFIG_HASH.fullmatch(config_hash) is not None,
        _INVALID,
        "facts.config_hash is not a lowercase sha256",
    )
    require(
        isinstance(as_of, str) and _DAY.fullmatch(as_of) is not None,
        _INVALID,
        "facts.as_of is not YYYY-MM-DD",
    )
    try:
        date.fromisoformat(as_of)
    except ValueError:
        raise ArtifactStoreError(_INVALID, "facts.as_of is not a calendar day") from None
    require(
        isinstance(commit, str) and _GIT_COMMIT.fullmatch(commit) is not None,
        _INVALID,
        "facts.git_commit is not 40 lowercase hex digits",
    )
    return copied


def _require_name(name: object) -> str:
    require(
        isinstance(name, str)
        and 0 < len(name) <= _MAXIMUM_NAME_CHARACTERS
        and name.isprintable()
        and name == name.strip(),
        _INVALID,
        f"name is not one line of 1 to {_MAXIMUM_NAME_CHARACTERS} printable characters",
    )
    assert isinstance(name, str)
    return name


@dataclass(frozen=True)
class VersionManifest:
    """A stored version. Build one with ``build_manifest``; read one with ``parse_manifest``."""

    kind: str
    content_id: str
    digest: str
    name: str
    created_at: str
    files: tuple[FileEntry, ...]
    inputs: tuple[InputRef, ...]
    facts: dict[str, Any] = field(compare=True)

    @property
    def key(self) -> str:
        return manifest_key(self.kind, self.content_id)

    def as_input(self) -> InputRef:
        """The lineage reference a version made from this one records."""
        return InputRef(self.kind, self.content_id, self.digest)

    def to_document(self) -> dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "kind": self.kind,
            "content_id": self.content_id,
            "digest": self.digest,
            "name": self.name,
            "created_at": self.created_at,
            "files": [entry.to_document() for entry in self.files],
            "inputs": [ref.to_document() for ref in self.inputs],
            "facts": copy.deepcopy(self.facts),
        }


def build_manifest(
    *,
    kind: str,
    name: str,
    files: Iterable[FileEntry],
    inputs: Iterable[InputRef],
    facts: Mapping[str, Any],
    created_at: datetime,
) -> VersionManifest:
    """The checked manifest of a version; its digest and content id follow from files and inputs."""
    require(kind in KIND_PREFIXES, "kind_unknown", repr(kind))
    listed_files = tuple(sorted(files, key=lambda entry: entry.path))
    listed_inputs = tuple(sorted(set(inputs), key=lambda ref: (ref.kind, ref.content_id)))
    require(bool(listed_files), _INVALID, "a version holds at least one file")
    digest = identity_digest(kind, listed_files, listed_inputs)
    manifest = VersionManifest(
        kind=kind,
        content_id=content_id(kind, digest),
        digest=digest,
        name=_require_name(name),
        created_at=format_timestamp(created_at),
        files=listed_files,
        inputs=listed_inputs,
        facts=_require_facts(facts),
    )
    return parse_manifest(encode_manifest(manifest))


def encode_manifest(manifest: VersionManifest) -> bytes:
    """The stored bytes: indented JSON with sorted keys and a final newline."""
    text = json.dumps(
        manifest.to_document(), indent=1, sort_keys=True, ensure_ascii=False, allow_nan=False
    )
    return (text + "\n").encode("utf-8")


def _list(document: Mapping[str, Any], member: str) -> list[Any]:
    value = document[member]
    require(isinstance(value, list), _INVALID, f"{member} is not a list")
    assert isinstance(value, list)
    return value


def _object(value: object, members: frozenset[str], where: str) -> Mapping[str, Any]:
    require(
        isinstance(value, dict) and set(value) == members,
        _INVALID,
        f"{where} does not hold exactly {', '.join(sorted(members))}",
    )
    assert isinstance(value, dict)
    return value


def _parse_files(document: Mapping[str, Any]) -> tuple[FileEntry, ...]:
    files = []
    for item in _list(document, "files"):
        entry = _object(item, frozenset({"path", "bytes", "sha256"}), "a file entry")
        try:
            files.append(FileEntry(entry["path"], entry["bytes"], entry["sha256"]))
        except ArtifactStoreError as error:
            raise ArtifactStoreError(_INVALID, error.detail) from None
    require(bool(files), _INVALID, "a version holds at least one file")
    require(
        [entry.path for entry in files] == sorted(entry.path for entry in files),
        _INVALID,
        "files are not sorted by path",
    )
    return tuple(files)


def _parse_inputs(document: Mapping[str, Any]) -> tuple[InputRef, ...]:
    inputs = []
    for item in _list(document, "inputs"):
        ref = _object(item, frozenset({"kind", "content_id", "digest"}), "an input")
        try:
            inputs.append(InputRef(ref["kind"], ref["content_id"], ref["digest"]))
        except ArtifactStoreError as error:
            raise ArtifactStoreError(_INVALID, error.detail) from None
    return tuple(inputs)


def parse_manifest(content: bytes) -> VersionManifest:
    """Read a version manifest strictly, or refuse it as ``version_manifest_invalid``."""
    require(len(content) <= MAXIMUM_MANIFEST_BYTES, _INVALID, "larger than a manifest may be")
    document = _object(parse_strict_json(content, _INVALID), _MEMBERS, "the manifest")
    require(
        type(document["schema_version"]) is int and document["schema_version"] == SCHEMA_VERSION,
        _INVALID,
        f"schema_version is not {SCHEMA_VERSION}",
    )
    kind = document["kind"]
    require(kind in KIND_PREFIXES, _INVALID, f"unknown kind {kind!r}")
    files = _parse_files(document)
    inputs = _parse_inputs(document)
    try:
        digest = identity_digest(kind, files, inputs)
        parse_timestamp(document["created_at"])
    except ArtifactStoreError as error:
        raise ArtifactStoreError(_INVALID, f"{error.name}: {error.detail}") from None
    require(
        document["digest"] == digest,
        _INVALID,
        "the digest is not the identity of the listed files and inputs",
    )
    require(
        document["content_id"] == content_id(kind, digest),
        _INVALID,
        "the content id is not that of the digest",
    )
    return VersionManifest(
        kind=kind,
        content_id=document["content_id"],
        digest=digest,
        name=_require_name(document["name"]),
        created_at=document["created_at"],
        files=files,
        inputs=tuple(sorted(inputs, key=lambda ref: (ref.kind, ref.content_id))),
        facts=_require_facts(document["facts"]),
    )
