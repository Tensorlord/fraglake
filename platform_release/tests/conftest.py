"""Import paths of the repository for the platform_release tests."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

# A branch of the ``checkout`` fixture whose tree has no compose file of the stack.
WITHOUT_STACK = "without-stack"
_STACK_FILE = "pipeline/docker-compose.airflow.yaml"
_STACK = "services:\n  airflow-scheduler:\n    image: ${AIRFLOW_IMAGE}\n"
_IDENTITY = {
    f"GIT_{role}_{key}": value
    for role in ("AUTHOR", "COMMITTER")
    for key, value in (("NAME", "test"), ("EMAIL", "test@users.noreply.github.com"))
}


def _git(repository: Path, *argv: str, text: str | None = None) -> str:
    result = subprocess.run(
        ["git", "-C", str(repository), *argv],
        input=text,
        env={**os.environ, **_IDENTITY},
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def _commit_index(repository: Path, parent: str, message: str) -> str:
    tree = _git(repository, "write-tree")
    return _git(repository, "commit-tree", tree, "-p", parent, "-m", message)


@pytest.fixture(scope="session")
def checkout(tmp_path_factory) -> Path:
    """A clone of this checkout whose HEAD also holds a compose file of the stack.

    The public tree has none, and a delivery refuses a commit without it. The branch
    ``WITHOUT_STACK`` is the same tree without the file.
    """
    clone = tmp_path_factory.mktemp("delivery") / "checkout"
    try:
        _git(REPO_ROOT, "rev-parse", "HEAD")
    except (FileNotFoundError, subprocess.CalledProcessError):
        pytest.skip("needs git and the git repository")
    subprocess.run(
        ["git", "clone", "--quiet", "--no-checkout", str(REPO_ROOT), str(clone)],
        capture_output=True,
        check=True,
    )
    base = _git(clone, "rev-parse", "HEAD")
    _git(clone, "read-tree", base)
    _git(clone, "update-index", "--force-remove", _STACK_FILE)
    without = _commit_index(clone, base, "without the stack")
    _git(clone, "update-ref", f"refs/heads/{WITHOUT_STACK}", without)
    blob = _git(clone, "hash-object", "-w", "--stdin", text=_STACK)
    _git(clone, "update-index", "--add", "--cacheinfo", f"100644,{blob},{_STACK_FILE}")
    head = _commit_index(clone, base, "with a stack")
    _git(clone, "update-ref", "--no-deref", "HEAD", head)
    return clone
