"""The semantic-registry checksum pin must agree with the registry YAML: the registry refuses to load otherwise.

The check runs the registry's own loader in a subprocess of the current interpreter (``pydantic`` and
``PyYAML`` installed), with the registry packages of the tree on its path.
"""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

from public_tree_guard.findings import Finding

CHECK = "registry-pin"
PACKAGE_SOURCES = (
    "agent/packages/cs2-metric-contracts/src",
    "agent/packages/cs2-semantic-registry/src",
)
EXIT_DEPENDENCIES_MISSING = 3
_LOADER = f"""
import sys
sys.path[:0] = sys.argv[1:]
try:
    import pydantic, yaml
except ImportError:
    sys.exit({EXIT_DEPENDENCIES_MISSING})
from cs2_semantic_registry.registry import get_registry
get_registry()
"""

# Runs the loader on the tree and returns its exit code. Tests replace it.
Runner = Callable[[Path], int]


class RegistryCheckError(RuntimeError):
    """The loader could not run."""


def run_loader(root: Path) -> int:
    sources = [str(root / source) for source in PACKAGE_SOURCES]
    try:
        done = subprocess.run(
            [sys.executable, "-P", "-B", "-c", _LOADER, *sources],
            capture_output=True, check=False, cwd=root,
        )  # fmt: skip
    except OSError as exc:
        raise RegistryCheckError(f"cannot start the registry loader: {exc.strerror}") from exc
    return done.returncode


def applicable(root: Path) -> bool:
    return all((root / source).is_dir() for source in PACKAGE_SOURCES)


def check(root: Path, runner: Runner = run_loader) -> list[Finding]:
    if not applicable(root):
        return []
    code = runner(root)
    if code == 0:
        return []
    if code == EXIT_DEPENDENCIES_MISSING:
        raise RegistryCheckError("the registry loader needs pydantic and PyYAML in this interpreter")
    return [Finding(CHECK, PACKAGE_SOURCES[1], 0, "registry checksum pin disagrees with the registry YAML")]
