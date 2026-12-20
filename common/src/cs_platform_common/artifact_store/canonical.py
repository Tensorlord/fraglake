"""Canonical JSON (one byte string per value) and strict JSON reading.

Canonical JSON: keys sorted, no whitespace, UTF-8 without ``\\u`` escapes for non-ASCII text, and no
NaN or infinity. Equal values give equal bytes, so the sha256 of the canonical JSON of a version's
identity is the same on every machine and every run.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from cs_platform_common.artifact_store.errors import ArtifactStoreError

__all__ = ["canonical_json", "parse_strict_json", "sha256_hex"]


def canonical_json(value: Any) -> bytes:
    """The canonical JSON encoding of ``value``; a NaN or an infinity is refused."""
    try:
        text = json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        )
    except (TypeError, ValueError) as error:
        raise ArtifactStoreError("value_not_json", str(error)) from None
    return text.encode("utf-8")


def sha256_hex(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _no_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    document: dict[str, Any] = {}
    for key, value in pairs:
        if key in document:
            raise ValueError(f"duplicate key {key!r}")
        document[key] = value
    return document


def _no_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


def parse_strict_json(content: bytes, refusal: str) -> Any:
    """Read UTF-8 JSON without repeated keys, NaN or infinity, or refuse it as ``refusal``."""
    try:
        return json.loads(
            content.decode("utf-8"),
            object_pairs_hook=_no_duplicate_keys,
            parse_constant=_no_constant,
        )
    except (UnicodeDecodeError, ValueError) as error:
        raise ArtifactStoreError(refusal, str(error)) from None
