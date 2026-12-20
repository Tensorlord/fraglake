"""Personal or machine-local paths: drive letters, user home directories, host data directories."""

from __future__ import annotations

import re
from collections.abc import Iterator

from public_tree_guard.findings import Hit

CHECK = "personal-paths"

_NAME = r"[A-Za-z0-9_][A-Za-z0-9_.-]*"
# The whole path text is the matched value, so that an allow-list entry can name a synthetic path by prefix.
_PATH = re.compile(
    r"(?:(?<![\w$%])[A-Za-z]:(?:\\\\|\\|/)(?![\\/])"
    rf"|/home/{_NAME}|/Users/{_NAME}|/srv/{_NAME}|/mnt/[A-Za-z](?![\w])"
    r"|%USERPROFILE%)"
    r"[^\s\"'`,;()\[\]<>|*]*"
)


def scan(text: str) -> Iterator[Hit]:
    for number, line in enumerate(text.splitlines(), 1):
        for match in _PATH.finditer(line):
            yield Hit(number, "personal or machine-local path", match.group())
