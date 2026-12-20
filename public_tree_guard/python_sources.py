"""Python files of the tree: each compiles, and each import of the tree's own code resolves inside the tree.

An absolute import counts as the tree's own when its first name is the name of a regular package of the tree
(a directory with ``__init__.py``, such as ``platform_release`` or ``silver``); every other import names the
standard library or an installed package (a directory without ``__init__.py`` that shares its name with an
installed package, like ``ml/airflow``, is not the tree's own) and is not judged here. A relative import
always names the tree's own code. A dotted name resolves when it is the path of a module or package below some
directory of the tree (code is imported from many roots), so ``pipeline.cs_data_pipeline.x`` and
``cs_data_pipeline.x`` both resolve to ``pipeline/cs_data_pipeline/x.py``.
"""

from __future__ import annotations

import ast
import posixpath
import sys
from collections.abc import Iterator

from public_tree_guard.findings import Finding, Hit
from public_tree_guard.tree import TreeFile

COMPILE_CHECK = "compile"
IMPORTS_CHECK = "imports"


class ModuleIndex:
    """Dotted names under which the tree's modules and packages can be imported."""

    def __init__(self, paths: list[str]):
        self.dotted: set[str] = set()
        self.directories: set[str] = set()
        self.names: set[str] = set()  # names of the regular packages
        self._module_paths: set[str] = set()
        for path in paths:
            if not path.endswith(".py"):
                continue
            parts = path[: -len(".py")].split("/")
            if parts[-1] == "__init__":
                parts = parts[:-1]
                if parts:
                    self.names.add(parts[-1])
            self._module_paths.add("/".join(parts))
            for start in range(len(parts)):
                self.dotted.add(".".join(parts[start:]))
            self.directories.update("/".join(parts[:end]) for end in range(1, len(parts) + 1))

    def is_tree_module(self, dotted: str) -> bool:
        return dotted in self.dotted

    def has_directory(self, path: str) -> bool:
        return path in self.directories

    def has_module(self, path: str) -> bool:
        """Whether a module or package exists at this tree path (without suffix)."""
        return path in self._module_paths


def compile_findings(files: list[TreeFile]) -> list[Finding]:
    found = []
    for file in files:
        if not file.path.endswith(".py"):
            continue
        try:
            compile(file.data, file.path, "exec", dont_inherit=True)
        except SyntaxError as exc:
            found.append(Finding(COMPILE_CHECK, file.path, exc.lineno or 0, "Python file does not compile"))
        except (ValueError, RecursionError):
            found.append(Finding(COMPILE_CHECK, file.path, 0, "Python file does not compile"))
    return found


def _absolute_names(node: ast.AST) -> Iterator[str]:
    if isinstance(node, ast.Import):
        for alias in node.names:
            yield alias.name
    elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
        yield node.module


def _relative_target(path: str, node: ast.ImportFrom) -> str | None:
    """Tree path (without suffix) of the module a relative import names, or None for 'from . import x'."""
    base = posixpath.dirname(path)
    for _ in range(node.level - 1):
        base = posixpath.dirname(base)
    if not node.module:
        return None
    return posixpath.join(base, *node.module.split("."))


def scan_imports(file: TreeFile, index: ModuleIndex, stdlib: frozenset[str]) -> Iterator[Hit]:
    try:
        module = ast.parse(file.data, filename=file.path)
    except (SyntaxError, ValueError, RecursionError):
        return  # reported by the compile check
    for node in ast.walk(module):
        line = getattr(node, "lineno", 0)
        for name in _absolute_names(node):
            first = name.split(".")[0]
            if first in stdlib or first not in index.names:
                continue
            if not index.is_tree_module(name):
                yield Hit(line, "import of a module that is not in the tree", name)
        if isinstance(node, ast.ImportFrom) and node.level > 0:
            target = _relative_target(file.path, node)
            if target is not None and not (index.has_module(target) or index.has_directory(target)):
                yield Hit(line, "relative import of a module that is not in the tree", target)


def standard_library() -> frozenset[str]:
    return frozenset(sys.stdlib_module_names)
