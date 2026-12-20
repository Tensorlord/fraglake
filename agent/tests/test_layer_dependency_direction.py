"""Executable four-layer dependency-direction gate (Phase 1).

The agent code is organised into four ordered layers, shipped as four
separate distributions since Phase 8:

  L1 ``contracts``  -- pure data contracts and input types; depends on nothing.
  L2 ``registry``   -- the semantic registry built on those contracts.
  L3 ``compiler``   -- compiles registry definitions into backend SQL.
  L4 ``agent``      -- composition root, settings, planner, interfaces, web.

L1 ships as ``cs2-metric-contracts`` (Phase 2.5), L2 as
``cs2-semantic-registry`` and L3 as ``cs2-metric-compiler`` (Phase 8)
under ``agent/packages/*/src/``; only L4 remains in this tree as
``cs2_analytics_agent``.

An import may only point DOWNWARD (into a lower layer) or SIDEWAYS (same
layer). An import from a module into a HIGHER layer is an upward violation.
This module makes that rule executable: it walks the AST of every ``.py``
module under the package, classifies every import as RUNTIME or
TYPE_CHECKING, and fails on any upward import that is not explicitly seeded
in ``KNOWN_VIOLATIONS`` below.

Design rules that later phases rely on:

* Modules are ENUMERATED FROM THE FILESYSTEM -- no hardcoded module list or
  count. A new module that is not added to ``LAYER_TABLE`` fails
  ``test_every_module_is_assigned_to_exactly_one_layer`` BY NAME.
* The first-party package root is DERIVED from ``LAYER_TABLE`` (the one
  directory under ``src/`` that contains every top-level table entry), never
  from a hardcoded ``"cs2_analytics_agent."`` prefix string. Renaming the
  package cannot silently turn the first-party match into a no-op, and a
  renamed module makes the coverage test fail loudly instead of dropping out
  of the scan.
* Distributions extracted out of this tree (discovered under
  ``agent/packages/*/src/``) are declared in ``EXTRACTED_PACKAGES`` with
  their layer: ``cs2-metric-contracts`` (L1, Phase 2.5 pilot),
  ``cs2-semantic-registry`` (L2) and ``cs2-metric-compiler`` (L3) (both
  Phase 8). They remain first-party for direction checks and are
  enumerated and scanned with the same machinery, so an upward import inside
  an extracted package is caught here. The derived ``FIRST_PARTY_ROOTS`` set
  is the single source other gates use for first-party prefixes -- never a
  second hardcoded literal.
* Runtime and TYPE_CHECKING imports are tracked and reported SEPARATELY so
  Phase 4 (runtime) and the TYPE_CHECKING fix can land independently.
* Function-local imports are caught: the AST walk visits every statement,
  not just module headers. ``test_scanner_flags_synthetic_upward_import``
  proves this permanently, so the gate can never silently go vacuous.
* ``KNOWN_VIOLATIONS`` is compared by EXACT MULTISET EQUALITY: a new
  violation fails the gate, and so does a listed violation that has been
  FIXED but not removed (a stale allowlist entry is as bad as a missing
  one). It has been EMPTY since Phase 6 and stays empty through the Phase 8
  split -- a re-introduced upward import fails here by name.

``LAYER_TABLE`` below is the SINGLE source of truth for layer assignment --
the same table Phase 8 used to cut the packages.
"""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path
from typing import NamedTuple

# ---------------------------------------------------------------------------
# Layer table -- THE single source of truth (see module docstring).
# Keys are module paths relative to the package root, dotted, with
# ``__init__`` kept explicit (``evals.__init__`` is the package init of the
# evals subpackage; ``__init__`` alone is the root package). Since Phase 8
# every in-tree module is L4; the L1/L2/L3 modules live in the extracted
# distributions tracked by EXTRACTED_PACKAGES.
# ---------------------------------------------------------------------------

L1_CONTRACTS = 1
L2_REGISTRY = 2
L3_COMPILER = 3
L4_AGENT = 4

LAYER_NAMES = {
    L1_CONTRACTS: "L1 contracts",
    L2_REGISTRY: "L2 registry",
    L3_COMPILER: "L3 compiler",
    L4_AGENT: "L4 agent",
}

LAYER_TABLE: dict[str, int] = {
    # NOTE(Phase 8): the L1 contracts module left in Phase 2.5;
    # the L2 registry modules (semantic_registry.*) and the L3
    # compiler modules (compiler, validator, compiler_fingerprint,
    # compiled_query_cache) left in Phase 8. All are tracked in
    # EXTRACTED_PACKAGES below, not here. Adding any of them back here fails
    # the coverage test as a stale entry (no such module on disk in this
    # tree).
    #
    # input_gate resolved to L4 in Phase 8 (the Phase 1 TODO is settled):
    # the L1 distribution's contents are "contracts.py + shared constants"
    # only, and nothing below L4 imports input_gate. Assigning it L4 -- not
    # L1 -- means a future L2/L3 -> input_gate import is an UPWARD violation
    # and is caught, instead of being wrongly blessed as downward.
    # L4 agent -- composition root and everything it wires together.
    "__init__": L4_AGENT,
    "__main__": L4_AGENT,
    # Phase 9: release-pipeline modules. ``_version`` (hand-
    # maintained MAJOR.MINOR) and ``_registry_expectation`` (generated,
    # committed R9-b tripwire values) are data-only; ``registry_expectation``
    # holds the boot assertion wired into composition.
    "_registry_expectation": L4_AGENT,
    "_version": L4_AGENT,
    "composition": L4_AGENT,
    "dashboard_preview": L4_AGENT,
    "dashboard_tool": L4_AGENT,
    "evals.__init__": L4_AGENT,
    "evals.datasets": L4_AGENT,
    "evals.runner": L4_AGENT,
    "health_cache": L4_AGENT,
    "input_gate": L4_AGENT,
    "interfaces.__init__": L4_AGENT,
    "interfaces.api": L4_AGENT,
    "interfaces.audit": L4_AGENT,
    "interfaces.cli": L4_AGENT,
    "interfaces.mcp": L4_AGENT,
    "interfaces.rate_limit": L4_AGENT,
    "interfaces.responses": L4_AGENT,
    "logging_config": L4_AGENT,
    "operations": L4_AGENT,
    "planner": L4_AGENT,
    "policy": L4_AGENT,
    "prompt_data": L4_AGENT,
    "provider_metadata_cache": L4_AGENT,
    "query_engine": L4_AGENT,
    "registry_expectation": L4_AGENT,
    "result_cache": L4_AGENT,
    "scoped_context_cache": L4_AGENT,
    "settings": L4_AGENT,
    "web.__init__": L4_AGENT,
}

RUNTIME = "runtime"
TYPE_CHECKING = "type_checking"

# Upward violations seeded at Phase 1 and cleared since. Keys are (importing
# module, imported module, kind); values are the number of import STATEMENTS
# with that signature. Exact-multiset comparison means a NEW upward import
# fails the gate, and so does a listed violation that has been FIXED but not
# removed (a stale allowlist entry is as bad as a missing one). The allowlist
# is EMPTY as of Phase 6 -- it must stay that way.
#
# History:
# 1. compiler.py (L3) -> settings.py (L4): a single TYPE_CHECKING-only import
#    of CacheSettings. CLEARED by Phase 6: the compiler now takes
#    a narrow structural ``CompiledQueryCacheSettings`` Protocol instead of
#    importing the settings layer.
# 2.+3. semantic_registry/registry.py (L2) -> settings.py (L4): TWO
#    function-local runtime imports of Settings, each inside a bare
#    try/except (in the former _read_cache_config and the retrieval-knob
#    reader). CLEARED by Phase 4: get_registry() no longer reads
#    Settings -- the composition roots push the retrieval scores in via
#    configure_registry() instead, and the TTL / cache-enabled shims were
#    deleted outright.
KNOWN_VIOLATIONS: dict[tuple[str, str, str], int] = {}

# Distributions extracted OUT of this tree. Keys are the extracted top-level
# package names; values are the layer the whole package ships at. Imports of
# these packages remain FIRST-PARTY for direction checks, and the extracted
# trees are enumerated and scanned with the same machinery, so an upward
# import inside an extracted package (e.g. cs2_semantic_registry importing
# cs2_analytics_agent.settings) is still caught by this gate.
#
#   cs2_metric_contracts    L1 -- Phase 2.5 pilot
#   cs2_semantic_registry   L2 -- Phase 8, incl. data/registry/
#   cs2_metric_compiler     L3 -- Phase 8
EXTRACTED_PACKAGES: dict[str, int] = {
    "cs2_metric_contracts": L1_CONTRACTS,
    "cs2_semantic_registry": L2_REGISTRY,
    "cs2_metric_compiler": L3_COMPILER,
}

_SRC_DIR = Path(__file__).resolve().parents[1] / "src"
_AGENT_DIR = Path(__file__).resolve().parents[1]


def _table_top_level_roots() -> set[str]:
    """Top-level module/package names implied by LAYER_TABLE."""
    roots = set()
    for key in LAYER_TABLE:
        top = key.split(".")[0]
        if top not in ("__init__", "__main__"):
            roots.add(top)
    return roots


def _discover_package_root() -> tuple[str, Path]:
    """Derive the first-party package from LAYER_TABLE + the filesystem.

    The package root is the unique directory under ``src/`` that contains
    every top-level LAYER_TABLE entry. The package NAME (and therefore the
    first-party import prefix) is that directory's name -- never a hardcoded
    literal -- so renaming the package cannot silently disable matching.
    Fails closed when zero or several candidates match.
    """
    roots = _table_top_level_roots()
    candidates = [
        child
        for child in sorted(_SRC_DIR.iterdir())
        if child.is_dir()
        and all(
            (child / f"{root}.py").is_file() or (child / root / "__init__.py").is_file()
            for root in roots
        )
    ]
    if len(candidates) != 1:
        msg = (
            f"Expected exactly one package under {_SRC_DIR} containing all "
            f"LAYER_TABLE top-level roots {sorted(roots)}, found "
            f"{[c.name for c in candidates]}. Refusing to guess the "
            f"first-party prefix."
        )
        raise RuntimeError(msg)
    return candidates[0].name, candidates[0]


_PKG_NAME, _PKG_DIR = _discover_package_root()

# Public, derived first-party roots -- the single source other gates (e.g.
# test_compiler_fingerprint.py's first-party-import assertion) must use
# instead of re-typing a hardcoded "cs2_analytics_agent" prefix.
AGENT_PACKAGE_NAME = _PKG_NAME
FIRST_PARTY_ROOTS: frozenset[str] = frozenset({_PKG_NAME, *EXTRACTED_PACKAGES})


def _discover_extracted_package_dirs() -> dict[str, Path]:
    """Locate each EXTRACTED_PACKAGES distribution under agent/packages/.

    Convention: ``agent/packages/<dist-name>/src/<package>/__init__.py``.
    Fails closed when a declared extracted package is missing or ambiguous --
    a stale EXTRACTED_PACKAGES entry must turn the gate RED, not silently
    shrink the scanned surface.
    """
    dirs: dict[str, Path] = {}
    for pkg in EXTRACTED_PACKAGES:
        candidates = sorted(
            path
            for path in (_AGENT_DIR / "packages").glob(f"*/src/{pkg}")
            if (path / "__init__.py").is_file()
        )
        if len(candidates) != 1:
            msg = (
                f"Expected exactly one extracted package dir matching "
                f"packages/*/src/{pkg} under {_AGENT_DIR}, found "
                f"{[str(c) for c in candidates]}. A missing entry means the "
                f"package moved back in-tree (update LAYER_TABLE instead) or "
                f"EXTRACTED_PACKAGES is stale."
            )
            raise RuntimeError(msg)
        dirs[pkg] = candidates[0]
    return dirs


_EXTRACTED_DIRS = _discover_extracted_package_dirs()


def _layer_of(key: str) -> int:
    """Layer of a module key -- LAYER_TABLE for the in-tree package, the
    whole-package assignment for an extracted distribution."""
    if key in LAYER_TABLE:
        return LAYER_TABLE[key]
    top = key.split(".")[0]
    if top in EXTRACTED_PACKAGES:
        return EXTRACTED_PACKAGES[top]
    msg = f"no layer assignment for module key {key!r}"
    raise KeyError(msg)


def _enumerate_modules() -> dict[str, Path]:
    """All ``.py`` modules under the in-tree package, keyed like LAYER_TABLE.

    Skips ``_build_info.py``: that file is a gitignored build
    stamp generated by `python -m scripts.release.generate_release --write`,
    not a source module -- it is present on disk in a locally stamped tree
    and absent in a fresh CI checkout, so counting it either way would make
    the exact-coverage test environment-dependent.
    """
    modules: dict[str, Path] = {}
    for path in sorted(_PKG_DIR.rglob("*.py")):
        if path.name == "_build_info.py":
            continue
        key = ".".join(path.relative_to(_PKG_DIR).with_suffix("").parts)
        modules[key] = path
    return modules


def _enumerate_all_modules() -> dict[str, Path]:
    """In-tree modules plus every extracted distribution's modules.

    Extracted modules are keyed with their package-qualified dotted path
    (``cs2_metric_contracts.contracts``) so they can never collide with an
    in-tree LAYER_TABLE key.
    """
    modules = _enumerate_modules()
    for pkg, pkg_dir in _EXTRACTED_DIRS.items():
        for path in sorted(pkg_dir.rglob("*.py")):
            if path.name == "_build_info.py":
                continue  # gitignored build stamp, not a source module
            rel = ".".join(path.relative_to(pkg_dir).with_suffix("").parts)
            modules[f"{pkg}.{rel}"] = path
    return modules


_EXTRACTED_MODULE_KEYS: frozenset[str] = frozenset(
    key for key in _enumerate_all_modules() if key.split(".")[0] in EXTRACTED_PACKAGES
)


def _resolve_first_party(dotted: str) -> str | None:
    """Map an absolute import target to its module key, or None.

    Returns None for third-party imports and for names that are not modules
    (e.g. the ``Settings`` in ``from <pkg>.settings import Settings``).
    In-tree imports resolve to their LAYER_TABLE key; imports of an extracted
    distribution resolve to their package-qualified dotted path (layered
    wholesale via EXTRACTED_PACKAGES).
    """
    top = dotted.split(".")[0]
    if top in EXTRACTED_PACKAGES:
        if dotted == top:
            return f"{top}.__init__"
        if dotted in _EXTRACTED_MODULE_KEYS:
            return dotted
        package_init = dotted + ".__init__"
        if package_init in _EXTRACTED_MODULE_KEYS:
            return package_init
        return None
    if dotted == _PKG_NAME:
        return "__init__"
    prefix = _PKG_NAME + "."
    if not dotted.startswith(prefix):
        return None
    rel = dotted[len(prefix) :]
    if rel in LAYER_TABLE:
        return rel
    package_init = rel + ".__init__"
    if package_init in LAYER_TABLE:
        return package_init
    return None


class _RawImport(NamedTuple):
    targets: tuple[str, ...]
    kind: str  # RUNTIME or TYPE_CHECKING
    lineno: int


class ImportEdge(NamedTuple):
    importer: str  # LAYER_TABLE key of the importing module
    target: str  # LAYER_TABLE key of the imported module
    kind: str  # RUNTIME or TYPE_CHECKING
    lineno: int


def _is_type_checking_guard(test: ast.expr) -> bool:
    """True for ``if TYPE_CHECKING:`` and ``if typing.TYPE_CHECKING:``.

    Deliberately narrow: an aliased guard such as ``from typing import
    TYPE_CHECKING as TC`` / ``if TC:`` is NOT recognised and its imports are
    classified RUNTIME. That fails SAFE: an import the TC classifier misses
    is held to the stricter runtime bar, never the laxer one, so no upward
    dependency can slip through disguised as type-only. Phase 4 work that
    consumes this TC/runtime split must honour the same fail-safe direction
    (unknown -> RUNTIME), and any widening of this classifier needs a
    matching negative control in the tests below.
    """
    if isinstance(test, ast.Name):
        return test.id == "TYPE_CHECKING"
    return isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"


def _collect_import_statements(tree: ast.AST) -> list[_RawImport]:
    """Every import statement in the AST, including function-local ones.

    Statements inside an ``if TYPE_CHECKING:`` block are classified
    TYPE_CHECKING; everything else -- module level, function-local, inside
    try/except -- is RUNTIME because it executes when reached.
    """
    statements: list[_RawImport] = []

    def visit(node: ast.AST, in_type_checking: bool) -> None:
        kind = TYPE_CHECKING if in_type_checking else RUNTIME
        if isinstance(node, ast.Import):
            statements.append(
                _RawImport(tuple(alias.name for alias in node.names), kind, node.lineno)
            )
            return
        if isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module is not None:
                targets = (
                    node.module,
                    *(f"{node.module}.{alias.name}" for alias in node.names),
                )
                statements.append(_RawImport(targets, kind, node.lineno))
            elif node.level > 0:
                # Relative imports: none exist in the package today, so fail
                # closed rather than silently skipping them.
                msg = f"relative import at line {node.lineno} is unsupported"
                raise ValueError(msg)
            return
        if isinstance(node, ast.If) and _is_type_checking_guard(node.test):
            for stmt in node.body:
                visit(stmt, True)
            for stmt in node.orelse:
                visit(stmt, in_type_checking)
            return
        for child in ast.iter_child_nodes(node):
            visit(child, in_type_checking)

    visit(tree, False)
    return statements


def _violations_in_source(source: str, importer: str, filename: str) -> list[ImportEdge]:
    """Upward first-party imports in one module's source.

    ``importer`` must be a LAYER_TABLE key or an extracted-distribution
    module key. One edge is emitted per import STATEMENT per distinct target
    module, so two identical import lines in one file count as two violations.
    """
    importer_layer = _layer_of(importer)
    tree = ast.parse(source, filename=filename)
    violations: list[ImportEdge] = []
    for raw in _collect_import_statements(tree):
        resolved = {key for target in raw.targets if (key := _resolve_first_party(target))}
        for target_key in sorted(resolved):
            if _layer_of(target_key) > importer_layer:
                violations.append(ImportEdge(importer, target_key, raw.kind, raw.lineno))
    return violations


def _scan_package() -> tuple[list[ImportEdge], int]:
    """Scan every module (in-tree and extracted); return (upward violations,
    first-party edge count)."""
    violations: list[ImportEdge] = []
    first_party_edges = 0
    for key, path in _enumerate_all_modules().items():
        if key not in LAYER_TABLE and key.split(".")[0] not in EXTRACTED_PACKAGES:
            # Unassigned modules are reported by name in the coverage test;
            # skip here so this scan stays usable for diagnostics.
            continue
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        importer_layer = _layer_of(key)
        for raw in _collect_import_statements(tree):
            resolved = {t for target in raw.targets if (t := _resolve_first_party(target))}
            first_party_edges += len(resolved)
            for target_key in sorted(resolved):
                if _layer_of(target_key) > importer_layer:
                    violations.append(ImportEdge(key, target_key, raw.kind, raw.lineno))
    return violations, first_party_edges


def _format_edges(edges: list[ImportEdge], kind: str) -> str:
    lines = [
        f"  {e.importer} ({LAYER_NAMES[_layer_of(e.importer)]}) -> "
        f"{e.target} ({LAYER_NAMES[_layer_of(e.target)]}) "
        f"[{e.kind}] line {e.lineno}"
        for e in edges
        if e.kind == kind
    ]
    return "\n".join(lines) if lines else "  <none>"


def _assert_violations_match_allowlist(kind: str) -> None:
    violations, _ = _scan_package()
    actual = Counter((v.importer, v.target) for v in violations if v.kind == kind)
    expected = Counter(
        {
            (importer, target): count
            for (importer, target, k), count in KNOWN_VIOLATIONS.items()
            if k == kind
        }
    )
    assert actual == expected, (
        f"Upward {kind} imports differ from KNOWN_VIOLATIONS.\n"
        f"Actual upward {kind} imports:\n{_format_edges(violations, kind)}\n"
        f"Expected (seeded allowlist): {dict(expected)}\n"
        f"A NEW upward import means this change re-introduced an upward "
        f"dependency -- route it downward instead. A MISSING one means the "
        f"violation was fixed -- remove it from KNOWN_VIOLATIONS in the same "
        f"commit (a stale allowlist entry is as bad as a missing one)."
    )


def test_every_module_is_assigned_to_exactly_one_layer() -> None:
    """LAYER_TABLE covers the filesystem exactly -- no more, no less.

    Dynamic enumeration: adding a module without a layer assignment fails
    here BY NAME, and a stale table entry (renamed/removed module) fails too.
    """
    enumerated = set(_enumerate_modules())
    assigned = set(LAYER_TABLE)
    unassigned = sorted(enumerated - assigned)
    stale = sorted(assigned - enumerated)
    assert not unassigned and not stale, (
        f"Layer table drift. Modules with NO layer assignment: {unassigned}. "
        f"Table entries matching NO module on disk: {stale}. "
        f"Assign every new module a layer in LAYER_TABLE (the single source "
        f"of truth); remove or fix stale entries."
    )


def test_layer_table_entries_are_valid_layers() -> None:
    for key, layer in LAYER_TABLE.items():
        assert layer in LAYER_NAMES, f"{key}: unknown layer {layer}"


def test_first_party_import_matching_is_not_vacuous() -> None:
    """The scan must actually observe first-party imports.

    If the derived package prefix ever stopped matching real imports (e.g.
    after a rename), the violation scan would silently see zero edges; this
    assertion turns that failure RED.
    """
    _, first_party_edges = _scan_package()
    assert first_party_edges > 0, (
        f"Scanner observed zero first-party imports under {_PKG_DIR} "
        f"(derived package name {_PKG_NAME!r}) -- the first-party match is "
        f"vacuous and the layer gate cannot fire."
    )


def test_runtime_imports_never_point_upward() -> None:
    """Exactly the seeded RUNTIME violations exist -- no new, no stale."""
    _assert_violations_match_allowlist(RUNTIME)


def test_type_checking_imports_never_point_upward() -> None:
    """Exactly the seeded TYPE_CHECKING violations exist -- no new, no stale."""
    _assert_violations_match_allowlist(TYPE_CHECKING)


def test_scanner_flags_synthetic_upward_import() -> None:
    """Permanent non-vacuity proof for the classifier itself.

    Exercises the full parse -> resolve -> classify path on synthetic source:
    a function-local import inside try/except must be caught as RUNTIME (a
    module-header-only scan would miss it), a TYPE_CHECKING import must be
    classified separately, and a downward import must NOT be flagged.
    """
    # Negative control: a third-party target (not derivable from the layer
    # table) must never resolve as first-party, so it is never flagged.
    third_party = (
        "def read_config():\n"
        "    try:\n"
        "        from some_third_party_pkg.settings import Settings\n"
        "    except Exception:\n"
        "        Settings = None\n"
        "    return Settings\n"
    )
    edges = _violations_in_source(
        third_party, importer="cs2_metric_compiler.compiler", filename="<synthetic>"
    )
    assert edges == []

    # Function-local import inside try/except, caught as RUNTIME -- a
    # module-header-only scan would miss this entirely (registry.py's two
    # Phase 1-seeded violations, since cleared, had exactly this shape). The
    # importer is the extracted L3 compiler package (Phase 8): nothing below
    # L4 remains in-tree, so the upward target lives across a distribution
    # boundary -- exactly the case this gate must keep catching.
    real_upward_runtime = (
        "def read_config():\n"
        "    try:\n"
        f"        from {_PKG_NAME}.settings import Settings\n"
        "    except Exception:\n"
        "        Settings = None\n"
        "    return Settings\n"
    )
    edges = _violations_in_source(
        real_upward_runtime, importer="cs2_metric_compiler.compiler", filename="<synthetic>"
    )
    assert [(e.target, e.kind) for e in edges] == [("settings", RUNTIME)]

    real_upward_tc = (
        "from typing import TYPE_CHECKING\n"
        "if TYPE_CHECKING:\n"
        f"    from {_PKG_NAME}.settings import Settings\n"
    )
    edges = _violations_in_source(
        real_upward_tc, importer="cs2_metric_compiler.compiler", filename="<synthetic>"
    )
    assert [(e.target, e.kind) for e in edges] == [("settings", TYPE_CHECKING)]

    downward = "from cs2_metric_contracts.contracts import MetricQuery\n"
    edges = _violations_in_source(downward, importer="settings", filename="<synthetic>")
    assert edges == []

    # An extracted distribution is still first-party and still gated: an
    # UPWARD import from inside cs2_metric_contracts (L1) into the agent
    # package (L4) must be flagged exactly like an in-tree violation.
    extracted_upward = f"from {_PKG_NAME}.settings import Settings\n"
    edges = _violations_in_source(
        extracted_upward, importer="cs2_metric_contracts.contracts", filename="<synthetic>"
    )
    assert [(e.target, e.kind) for e in edges] == [("settings", RUNTIME)]
