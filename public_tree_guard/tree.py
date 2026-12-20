"""The files a check looks at: what git would commit, or every file of a directory that is no git checkout."""

from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path

_BINARY_PROBE = 8192


class TreeError(RuntimeError):
    """The tree cannot be listed or read."""


@dataclass(frozen=True)
class TreeFile:
    path: str  # relative to the root, '/' separated
    data: bytes

    @property
    def is_binary(self) -> bool:
        return b"\0" in self.data[:_BINARY_PROBE]

    @property
    def text(self) -> str:
        return self.data.decode("utf-8", errors="replace")

    @property
    def raw_text(self) -> str:
        """A lossless text view of any file, for literal searches in binary files."""
        return self.data.decode("latin-1")


def is_git_checkout(root: Path) -> bool:
    return (root / ".git").exists()


def run_git(root: Path, *args: str) -> bytes:
    try:
        done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, check=False)
    except FileNotFoundError as exc:
        raise TreeError("the git command is not installed") from exc
    if done.returncode != 0:
        raise TreeError(f"git {args[0]} failed in the tree (exit {done.returncode})")
    return done.stdout


def list_paths(root: Path) -> list[str]:
    """Relative paths of the files to check, sorted. In a git checkout: tracked files plus untracked files
    that are not ignored (what a commit would take); local-only files that git ignores are not part of the tree."""
    if is_git_checkout(root):
        out = run_git(root, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
        names = {name.decode("utf-8", errors="surrogateescape") for name in out.split(b"\0") if name}
        return sorted(name for name in names if (root / name).is_file())
    return sorted(
        p.relative_to(root).as_posix()
        for p in root.rglob("*")
        if p.is_file() and ".git" not in p.relative_to(root).parts
    )


def read_tree(root: Path) -> list[TreeFile]:
    files = []
    for rel in list_paths(root):
        try:
            files.append(TreeFile(rel, (root / rel).read_bytes()))
        except OSError as exc:
            raise TreeError(f"cannot read {rel}: {exc.strerror}") from exc
    return files
