"""The list of accepted matches: synthetic values and false positives of the closed-grammar checks.

Each entry names a check, the exact matched text (``value``) or the start of it (``prefix``), optionally the
files it applies to (``files``: glob patterns on the relative path) and a reason. A match that no entry
covers is a finding. Matching is exact text comparison, never a pattern over free text.
"""

from __future__ import annotations

import fnmatch
import json
from dataclasses import dataclass
from pathlib import Path

ALLOWLIST_FILE = Path(__file__).resolve().parent / "allowlist.json"
SCHEMA_VERSION = 1
_ENTRY_KEYS = {"check", "value", "prefix", "files", "reason"}


class AllowListError(ValueError):
    """The allow-list file is not valid."""


@dataclass(frozen=True)
class Entry:
    check: str
    reason: str
    value: str | None = None
    prefix: str | None = None
    files: tuple[str, ...] = ()

    def covers(self, check: str, path: str, value: str) -> bool:
        if check != self.check:
            return False
        if self.files and not any(fnmatch.fnmatchcase(path, pattern) for pattern in self.files):
            return False
        if self.value is not None:
            return value == self.value
        return self.prefix is not None and value.startswith(self.prefix)


class AllowList:
    def __init__(self, entries: list[Entry]):
        self.entries = entries
        self._used: set[int] = set()

    def allows(self, check: str, path: str, value: str) -> bool:
        for index, entry in enumerate(self.entries):
            if entry.covers(check, path, value):
                self._used.add(index)
                return True
        return False

    def unused(self) -> list[Entry]:
        return [e for i, e in enumerate(self.entries) if i not in self._used]


def parse(document: object, known_checks: set[str]) -> AllowList:
    if not isinstance(document, dict) or document.get("version") != SCHEMA_VERSION:
        raise AllowListError(f"allow-list: expected an object with version {SCHEMA_VERSION}")
    raw_entries = document.get("allow")
    if not isinstance(raw_entries, list):
        raise AllowListError("allow-list: 'allow' must be a list")
    entries = []
    for index, raw in enumerate(raw_entries):
        label = f"allow-list entry {index}"
        if not isinstance(raw, dict) or not raw.keys() <= _ENTRY_KEYS:
            raise AllowListError(f"{label}: an object with the keys {sorted(_ENTRY_KEYS)} only")
        if raw.get("check") not in known_checks:
            raise AllowListError(f"{label}: unknown check")
        if not isinstance(raw.get("reason"), str) or not raw["reason"].strip():
            raise AllowListError(f"{label}: a reason is required")
        if ("value" in raw) == ("prefix" in raw):
            raise AllowListError(f"{label}: exactly one of 'value' and 'prefix'")
        text = raw.get("value", raw.get("prefix"))
        if not isinstance(text, str) or not text:
            raise AllowListError(f"{label}: 'value' or 'prefix' must be a non-empty string")
        files = raw.get("files", [])
        if not isinstance(files, list) or not all(isinstance(f, str) and f for f in files):
            raise AllowListError(f"{label}: 'files' must be a list of glob patterns")
        entries.append(
            Entry(
                check=raw["check"],
                reason=raw["reason"],
                value=raw.get("value"),
                prefix=raw.get("prefix"),
                files=tuple(files),
            )
        )
    return AllowList(entries)


def load(path: Path, known_checks: set[str]) -> AllowList:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise AllowListError(f"cannot read the allow-list {path.name}: {exc}") from exc
    return parse(document, known_checks)
