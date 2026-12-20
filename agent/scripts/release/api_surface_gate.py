"""Changed-but-unbumped gate: public API / schema surface fingerprints.

For each of the five distributions this computes a deterministic fingerprint
of its PUBLIC API surface from the AST of every git-tracked ``*.py`` in the
distribution's shipped source tree, at the current working tree and at a
base git ref. If the fingerprint CHANGED while the distribution's
MAJOR.MINOR stayed the same, the change is "changed-but-unbumped" and the
gate fails -- the author must bump the meaningful version component:

- L1 / L3 / L4: bump ``VERSION_BASE`` in the package's ``_version.py``
  (MAJOR.MINOR = the public API).
- L2: bump ``REGISTRY_VERSION`` in ``catalog.py`` (MINOR *is* the schema
  epoch; the base version is derived from it mechanically). L2's fingerprint
  covers ONLY the schema surface -- the pydantic contract models that feed
  the registry checksum -- because REGISTRY_VERSION deliberately does not
  track code-only changes. L2 code-API changes ride along at PATCH.

Surface definition (deterministic, docstring- and comment-free):

- modules whose file name starts with ``_`` are private and excluded
  (``_version.py``, ``_build_info.py``, ``_registry_expectation.py``);
- names starting with ``_`` are excluded everywhere;
- public module-level functions/classes/constants are in; imports and
  docstring-only edits are out;
- function entries capture the full signature (parameter names, kinds,
  annotations, defaults, return annotation) -- a body-only edit leaves the
  fingerprint untouched;
- pydantic model classes (anything inheriting BaseModel/BaseContract,
  directly or transitively within the package) capture their FIELD SET:
  (field name, annotation, required?) -- a description-text tweak inside
  ``Field(...)`` is deliberately NOT a schema change;
- other classes capture bases, decorators, and public method signatures.

Runs against the working tree vs any base ref, so it works identically in PR
CI (base = pull_request.base.sha), on pushes (base = event.before), and
locally for a negative control (edit a file, run with ``--base HEAD``).
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

from scripts.release import release_lib

_MODEL_BASE_NAMES = frozenset({"BaseModel", "BaseContract"})


# ---------------------------------------------------------------------------
# AST fingerprinting
# ---------------------------------------------------------------------------


def _unparse(node: ast.AST | None) -> str:
    return ast.unparse(node) if node is not None else ""


def _is_public(name: str) -> bool:
    return not name.startswith("_")


def _is_private_module(path: str) -> bool:
    """Modules whose FILE name is underscore-prefixed are private (``_version.py``,
    ``_build_info.py``, ``_registry_expectation.py``) and never part of the
    fingerprinted public surface."""
    return path.rsplit("/", 1)[-1].startswith("_")


def _function_entry(node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    args = node.args
    parts: list[str] = []

    def _arg(a: ast.arg, default: ast.expr | None) -> str:
        return f"{a.arg}:{_unparse(a.annotation)}={_unparse(default)}"

    positional = list(args.posonlyargs) + list(args.args)
    defaults: list[ast.expr | None] = [None] * (len(positional) - len(args.defaults)) + list(
        args.defaults
    )
    for a, d in zip(positional, defaults, strict=True):
        parts.append(_arg(a, d))
    if args.vararg is not None:
        parts.append(f"*{_arg(args.vararg, None)}")
    for a, d in zip(args.kwonlyargs, args.kw_defaults, strict=True):
        parts.append(_arg(a, d))
    if args.kwarg is not None:
        parts.append(f"**{_arg(args.kwarg, None)}")
    prefix = "async def" if isinstance(node, ast.AsyncFunctionDef) else "def"
    decorators = ",".join(_unparse(d) for d in node.decorator_list)
    return f"{prefix} {node.name}({';'.join(parts)})->{_unparse(node.returns)}[{decorators}]"


def _class_is_model(
    node: ast.ClassDef,
    known_models: set[str],
) -> bool:
    for base in node.bases:
        name = ""
        if isinstance(base, ast.Name):
            name = base.id
        elif isinstance(base, ast.Attribute):
            name = base.attr
        if name in _MODEL_BASE_NAMES or name in known_models:
            return True
    return False


def _model_field_entries(node: ast.ClassDef) -> list[str]:
    entries: list[str] = []
    for stmt in node.body:
        if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
            name = stmt.target.id
            if not _is_public(name):
                continue
            entries.append(
                f"field {name}:{_unparse(stmt.annotation)} required={stmt.value is None}"
            )
        elif isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                if isinstance(target, ast.Name) and _is_public(target.id):
                    # Un-annotated class attribute: presence only (aliases
                    # like ``model_config`` are excluded above via ``_``...
                    # ``model_config`` is public -- record name only, its
                    # value is config, not schema).
                    entries.append(f"attr {target.id}")
    return entries


def _plain_class_entries(node: ast.ClassDef) -> list[str]:
    entries: list[str] = []
    for stmt in node.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)) and _is_public(stmt.name):
            entries.append(f"method {_function_entry(stmt)}")
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
            if _is_public(stmt.target.id):
                entries.append(
                    f"attr {stmt.target.id}:{_unparse(stmt.annotation)}"
                    f"={_unparse(stmt.value)}"
                )
        elif isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                if isinstance(target, ast.Name) and _is_public(target.id):
                    entries.append(f"attr {target.id}={_unparse(stmt.value)}")
    return entries


def fingerprint_module(
    source: str,
    known_models: set[str],
    *,
    models_only: bool = False,
) -> list[str]:
    """Deterministic public-surface entries for one module's source.

    ``models_only`` restricts the surface to pydantic contract models -- the
    L2 mode, where the version's meaningful component is the schema epoch and
    code-API changes deliberately cost only PATCH.
    """
    tree = ast.parse(source)
    entries: list[str] = []
    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if _is_public(stmt.name) and not models_only:
                entries.append(_function_entry(stmt))
        elif isinstance(stmt, ast.ClassDef):
            if not _is_public(stmt.name):
                continue
            bases = ",".join(_unparse(b) for b in stmt.bases)
            decorators = ",".join(_unparse(d) for d in stmt.decorator_list)
            header = f"class {stmt.name}({bases})[{decorators}]"
            if _class_is_model(stmt, known_models):
                known_models.add(stmt.name)
                entries.append(f"{header} model")
                entries.extend(_model_field_entries(stmt))
            elif not models_only:
                entries.append(header)
                entries.extend(_plain_class_entries(stmt))
        elif models_only:
            continue
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
            if _is_public(stmt.target.id):
                entries.append(
                    f"const {stmt.target.id}:{_unparse(stmt.annotation)}"
                )
        elif isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                if not isinstance(target, ast.Name) or not _is_public(target.id):
                    continue
                if target.id == "__all__":
                    continue  # dunder, excluded by _is_public anyway
                entries.append(f"const {target.id}")
    return entries


def fingerprint_tree(files: dict[str, str], *, models_only: bool = False) -> str:
    """sha256 over the sorted (module, entry) pairs of a ``{path: source}`` tree.

    ``known_models`` is shared across modules of one package so models
    inheriting from a package-local model base are recognised.
    """
    all_entries: list[str] = []
    known_models: set[str] = set()
    for path in sorted(files):
        if _is_private_module(path):
            continue
        for entry in fingerprint_module(files[path], known_models, models_only=models_only):
            all_entries.append(f"{path}::{entry}")
    payload = "\n".join(all_entries)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def diff_entries(
    base_files: dict[str, str],
    head_files: dict[str, str],
    *,
    models_only: bool = False,
) -> list[str]:
    """Human-readable surface differences between two ``{path: source}`` trees."""
    lines: list[str] = []
    paths = sorted(p for p in set(base_files) | set(head_files) if not _is_private_module(p))
    known_models_base: set[str] = set()
    known_models_head: set[str] = set()
    for path in paths:
        base_entries: list[str] = []
        head_entries: list[str] = []
        if path in base_files:
            base_entries = fingerprint_module(
                base_files[path], known_models_base, models_only=models_only
            )
        if path in head_files:
            head_entries = fingerprint_module(
                head_files[path], known_models_head, models_only=models_only
            )
        removed = sorted(set(base_entries) - set(head_entries))
        added = sorted(set(head_entries) - set(base_entries))
        for entry in removed:
            lines.append(f"  - {path}::{entry}")
        for entry in added:
            lines.append(f"  + {path}::{entry}")
    return lines


# ---------------------------------------------------------------------------
# Git access (tracked files only -- gitignored build stamps are invisible)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Git:
    toplevel: Path

    def tracked_sources(self, repo_rel: str) -> dict[str, str]:
        """Working-tree sources of fingerprintable *.py under ``repo_rel``.

        Union of tracked (``--cached``) and untracked-but-not-ignored
        (``--others --exclude-standard``) files: a brand-new module the
        author has not ``git add``-ed yet is still part of the PR's public
        surface, while gitignored build stamps (``_build_info.py``) and
        venvs stay invisible.
        """
        completed = subprocess.run(
            [
                "git",
                "-C",
                str(self.toplevel),
                "ls-files",
                "--cached",
                "--others",
                "--exclude-standard",
                "--",
                f"{repo_rel}/*.py",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        files: dict[str, str] = {}
        for line in completed.stdout.splitlines():
            if line:
                files[line] = (self.toplevel / line).read_text(encoding="utf-8")
        return files

    def sources_at(self, ref: str, repo_rel: str) -> dict[str, str]:
        """Sources of git-tracked *.py under ``repo_rel`` at ``ref``."""
        completed = subprocess.run(
            ["git", "-C", str(self.toplevel), "ls-tree", "-r", "--name-only", ref, "--", repo_rel],
            capture_output=True,
            text=True,
            check=True,
        )
        files: dict[str, str] = {}
        for line in completed.stdout.splitlines():
            if line and line.endswith(".py"):
                show = subprocess.run(
                    ["git", "-C", str(self.toplevel), "show", f"{ref}:{line}"],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                files[line] = show.stdout
        return files

    def file_at(self, ref: str, repo_rel: str) -> str:
        completed = subprocess.run(
            ["git", "-C", str(self.toplevel), "show", f"{ref}:{repo_rel}"],
            capture_output=True,
            text=True,
            check=True,
        )
        return completed.stdout


# ---------------------------------------------------------------------------
# Gate
# ---------------------------------------------------------------------------


def _base_version_at(git: _Git, agent_root: Path, ref: str, spec: release_lib.PackageSpec) -> str:
    """A distribution's MAJOR.MINOR as of ``ref`` (same strategies as HEAD)."""
    if spec.base_strategy == release_lib.STRATEGY_REGISTRY_EPOCH:
        catalog_rel = _repo_rel(git, agent_root, release_lib.REGISTRY_CATALOG_REL)
        return release_lib.registry_epoch_base(git.file_at(ref, catalog_rel))
    version_py_rel = _repo_rel(
        git, agent_root, f"{spec.rel_src}/{spec.import_name}/_version.py"
    )
    try:
        return release_lib.parse_version_base(git.file_at(ref, version_py_rel))
    except subprocess.CalledProcessError:
        # _version.py did not exist at base (pre-Phase-9 ref): the package's
        # pyproject static version is the base -- read its MAJOR.MINOR.
        pyproject_rel = _repo_rel(git, agent_root, spec.rel_pyproject)
        content = git.file_at(ref, pyproject_rel)
        static = tomllib.loads(content)["project"]["version"]
        parts = static.split(".")
        return ".".join(parts[:2])


def _repo_rel(git: _Git, agent_root: Path, rel: str) -> str:
    return (agent_root / rel).resolve().relative_to(git.toplevel.resolve()).as_posix()


def run_gate(agent_root: Path, base_ref: str) -> list[str]:
    """Compare surface + base versions of every distribution against ``base_ref``.

    Returns a list of human-readable failures (empty = gate passes).
    """
    toplevel_completed = subprocess.run(
        ["git", "-C", str(agent_root), "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
        check=True,
    )
    git = _Git(toplevel=Path(toplevel_completed.stdout.strip()))
    failures: list[str] = []
    for spec in release_lib.PACKAGES:
        # L2's meaningful version is the schema epoch, so its gate surface is
        # the schema (pydantic contract models) only; the other three gate on
        # their full public API.
        models_only = spec.base_strategy == release_lib.STRATEGY_REGISTRY_EPOCH
        repo_rel_src = _repo_rel(git, agent_root, spec.rel_src)
        head_files = git.tracked_sources(repo_rel_src)
        base_files = git.sources_at(base_ref, repo_rel_src)
        if not base_files:
            # The distribution does not exist at the base ref (the PR that
            # introduces it, e.g. cs-platform-common): nothing
            # to compare against, and there is no earlier release to break.
            continue
        if fingerprint_tree(head_files, models_only=models_only) == fingerprint_tree(
            base_files, models_only=models_only
        ):
            continue
        head_base = release_lib.compute_base_version(agent_root, spec)
        base_base = _base_version_at(git, agent_root, base_ref, spec)
        if head_base != base_base:
            continue  # bumped -- the change is acknowledged
        diff = diff_entries(base_files, head_files, models_only=models_only)
        bump_hint = (
            "bump REGISTRY_VERSION (its epoch IS the MINOR) in catalog.py"
            if spec.base_strategy == release_lib.STRATEGY_REGISTRY_EPOCH
            else f"bump VERSION_BASE in {spec.rel_src}/{spec.import_name}/_version.py"
        )
        shown = "\n".join(diff[:20])
        more = f"\n  ... and {len(diff) - 20} more" if len(diff) > 20 else ""
        failures.append(
            f"{spec.dist}: public API/schema surface changed between {base_ref} "
            f"and the working tree, but MAJOR.MINOR stayed at {head_base} -- "
            f"{bump_hint}.\nChanged surface entries:\n{shown}{more}"
        )
    return failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--base",
        required=True,
        help="base git ref to compare the working tree against "
        "(PR: pull_request.base.sha; push: event.before; local: HEAD)",
    )
    args = parser.parse_args(argv)
    agent_root = Path(__file__).resolve().parents[2]
    failures = run_gate(agent_root, args.base)
    if failures:
        print("CHANGED-BUT-UNBUMPED GATE FAILED:", file=sys.stderr)
        for failure in failures:
            print(f"\n{failure}", file=sys.stderr)
        return 1
    print(f"api-surface gate: no unbumped public API/schema changes vs {args.base}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
