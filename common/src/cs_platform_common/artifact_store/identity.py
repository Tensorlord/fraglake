"""What makes two versions the same: kinds, files, lineage inputs, the digest and the content id.

The identity of a version is its kind, its file list (every path, size and sha256) and its lineage
inputs (every input's kind, content id and digest). Its ``digest`` is the sha256 of the canonical
JSON of that identity; its content id is the kind's prefix, a hyphen and the first 8 hex digits of
the digest. The name, the creation time and the facts describe a version and are not part of its
identity, so re-running a computation on the same inputs gives the same content id.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from cs_platform_common.artifact_store.canonical import canonical_json, sha256_hex
from cs_platform_common.artifact_store.errors import ArtifactStoreError, require

__all__ = [
    "CONTENT_ID_HEX_DIGITS",
    "KINDS",
    "KIND_PREFIXES",
    "MODEL_KIND",
    "FileEntry",
    "InputRef",
    "content_id",
    "identity_digest",
    "is_sha256",
    "kind_of",
    "require_file_path",
]

KIND_PREFIXES = {
    "input-snapshot": "snap",
    "rating-history": "rating",
    "feature-set": "feat",
    "prediction-set": "pred",
    "model": "model",
    "gate-report": "gate",
}
KINDS = tuple(KIND_PREFIXES)
MODEL_KIND = "model"
CONTENT_ID_HEX_DIGITS = 8
_SHA256 = re.compile(r"[0-9a-f]{64}")
_SHORT_HEX = re.compile(r"[0-9a-f]{8}")
# A relative POSIX path of segments the program writes: no empty, hidden, "." or ".." segment,
# no backslash, no drive. Closed grammar of the file names of a version.
_PATH_SEGMENT = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]*")
_MAXIMUM_PATH_CHARACTERS = 255


def is_sha256(value: object) -> bool:
    """Whether ``value`` is a lowercase hex sha256."""
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None


def require_file_path(path: object, refusal: str) -> None:
    """Refuse a path a version may not hold: it must stay inside the directory it is pulled to."""
    require(
        isinstance(path, str)
        and 0 < len(path) <= _MAXIMUM_PATH_CHARACTERS
        and all(_PATH_SEGMENT.fullmatch(segment) for segment in path.split("/")),
        refusal,
        f"{path!r} is not a relative path of letters, digits, '.', '_' and '-' segments",
    )


@dataclass(frozen=True)
class FileEntry:
    """One file of a version: its path inside the version, its size in bytes and its sha256."""

    path: str
    size: int
    sha256: str

    def __post_init__(self) -> None:
        require_file_path(self.path, "file_entry_invalid")
        require(
            type(self.size) is int and self.size >= 0,
            "file_entry_invalid",
            f"{self.path}: size is not a whole number of bytes",
        )
        require(
            is_sha256(self.sha256), "file_entry_invalid", f"{self.path}: not a lowercase sha256"
        )

    def to_document(self) -> dict[str, Any]:
        return {"path": self.path, "bytes": self.size, "sha256": self.sha256}


@dataclass(frozen=True)
class InputRef:
    """A lineage input: a stored version this version was made from."""

    kind: str
    content_id: str
    digest: str

    def __post_init__(self) -> None:
        require(
            self.kind in KIND_PREFIXES and is_sha256(self.digest),
            "input_invalid",
            f"{self.content_id!r}: unknown kind or digest is not a lowercase sha256",
        )
        require(
            content_id(self.kind, self.digest) == self.content_id,
            "input_invalid",
            f"{self.content_id!r} is not the content id of a {self.kind} with that digest",
        )

    def to_document(self) -> dict[str, Any]:
        return {"kind": self.kind, "content_id": self.content_id, "digest": self.digest}


def _sorted_files(files: Iterable[FileEntry]) -> list[FileEntry]:
    listed = sorted(files, key=lambda entry: entry.path)
    paths = [entry.path for entry in listed]
    duplicates = sorted({path for path in paths if paths.count(path) > 1})
    require(not duplicates, "file_path_repeated", ", ".join(duplicates))
    # "a" and "a/b" cannot both be files once pulled into one directory.
    nested = [path for path in paths if any(other.startswith(path + "/") for other in paths)]
    require(not nested, "file_path_conflict", f"{', '.join(nested)} is a file and a directory")
    return listed


def _sorted_inputs(inputs: Iterable[InputRef]) -> list[InputRef]:
    listed = sorted(set(inputs), key=lambda ref: (ref.kind, ref.content_id, ref.digest))
    identifiers = [ref.content_id for ref in listed]
    require(
        len(identifiers) == len(set(identifiers)),
        "input_repeated",
        "one content id is listed with two digests",
    )
    return listed


def identity_digest(kind: str, files: Iterable[FileEntry], inputs: Iterable[InputRef]) -> str:
    """The sha256 of the canonical JSON of the identity of a version of ``kind``."""
    require(kind in KIND_PREFIXES, "kind_unknown", repr(kind))
    identity = {
        "kind": kind,
        "files": [entry.to_document() for entry in _sorted_files(files)],
        "inputs": [ref.to_document() for ref in _sorted_inputs(inputs)],
    }
    return sha256_hex(canonical_json(identity))


def content_id(kind: str, digest: str) -> str:
    """``<kind prefix>-<first 8 hex digits of digest>``."""
    require(kind in KIND_PREFIXES, "kind_unknown", repr(kind))
    require(is_sha256(digest), "digest_invalid", "not a lowercase sha256")
    return f"{KIND_PREFIXES[kind]}-{digest[:CONTENT_ID_HEX_DIGITS]}"


def kind_of(identifier: object) -> str:
    """The kind a content id names; anything that is not a content id of this store is refused."""
    if isinstance(identifier, str):
        prefix, _, short = identifier.rpartition("-")
        for kind, known in KIND_PREFIXES.items():
            if known == prefix and _SHORT_HEX.fullmatch(short):
                return kind
    raise ArtifactStoreError("content_id_invalid", repr(identifier))
