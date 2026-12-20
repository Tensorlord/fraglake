"""Paths that belong to the private side: no file under them, no agent-instruction file, no link into them."""

from __future__ import annotations

import posixpath
import re
from collections.abc import Iterator

from public_tree_guard.findings import Hit

CHECK = "private-paths"

# Directories whose whole content stays private. No tracked path starts with one, and no text links into one.
PRIVATE_TREES = (
    "wiki",
    ".beads",
    ".cursor",
    ".mulch",
    "dashboards-rill",
    "deploy/home_server",
)
# Agent-instruction files of a developer's machine. Public agent text (AGENTS.md) is not on this list.
INSTRUCTION_FILE_NAMES = ("CLAUDE.md", "CLAUDE.local.md", "settings.local.json")

# A link names a directory from the repository root, alone or after './' or '../', followed by a slash
# (several of the names are ordinary words without it).
_TREE_ALTERNATIVES = "|".join(re.escape(tree) for tree in PRIVATE_TREES)
_LINK = re.compile(rf"(?<![\w./~-])(?:\.{{1,2}}/)*(?:{_TREE_ALTERNATIVES})/")


def scan_path(path: str) -> Iterator[Hit]:
    for tree in PRIVATE_TREES:
        if path == tree or path.startswith(tree + "/"):
            yield Hit(0, "tracked path under a private directory", path)
    if posixpath.basename(path) in INSTRUCTION_FILE_NAMES:
        yield Hit(0, "agent-instruction file in the tracked tree", path)


def scan(text: str) -> Iterator[Hit]:
    for number, line in enumerate(text.splitlines(), 1):
        for match in _LINK.finditer(line):
            yield Hit(number, "link into a private path", match.group())
