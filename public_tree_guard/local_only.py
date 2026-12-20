"""Local-only files that git would commit. The names are constants: files that stay on a developer's machine."""

from __future__ import annotations

from pathlib import Path

from public_tree_guard.findings import Finding
from public_tree_guard.tree import is_git_checkout, run_git

CHECK = "local-only"
# The pointer file of a checkout. Git ignores it through .git/info/exclude and it is never committed.
LOCAL_ONLY_FILES = ("CLAUDE.md",)


def check(root: Path) -> list[Finding]:
    if not is_git_checkout(root):
        return []
    out = run_git(
        root,
        "ls-files",
        "-z",
        "--cached",
        "--others",
        "--exclude-standard",
        "--",
        *LOCAL_ONLY_FILES,
    )
    return [
        Finding(
            CHECK,
            name.decode("utf-8", errors="replace"),
            0,
            "local-only file that git would commit",
        )
        for name in sorted(out.split(b"\0"))
        if name
    ]
