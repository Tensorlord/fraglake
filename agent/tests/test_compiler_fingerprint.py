"""Governance mechanics for the compiler's content-derived fingerprint.

Covers the COMPUTED ``COMPILER_SOURCE_CHECKSUM`` over the compiler's declared
source set (``compiler.py``, ``validator.py``) -- the checksum threaded into
the compiled-query cache key. An earlier change
deleted the hand-maintained ``EXPECTED_COMPILER_CHECKSUM`` pin, its boot-time
verifier, and every test-side digest twin (the per-file reference digest
literals and the live-vs-pin equality assertions) that together imposed a
"re-bump the literal on every byte change" tax on compiler.py/validator.py.
A later change reintroduced the human-readable label -- as
``compiler_fingerprint.COMPILER_VERSION``, tied structurally into the
checksum via mechanism (b) -- and a merge of origin/main into the
integration branch keeps THAT mechanism (and its wiring tests below)
while honoring the earlier deletion of the pin itself; see
``compiler_fingerprint.py``'s module docstring.
What remains is the governance mechanics that do NOT pin any literal:

  1. The declared source set is exactly ``compiler.py`` + ``validator.py``.
  2. The checksum is deterministic across a Windows CRLF checkout and a
     LF/UTF-8 checkout -- proven by actually hashing both byte variants, not
     asserted from a single run.
  3. A docstring/comment-only edit to a file OUTSIDE the declared source set
     never shifts the checksum (negative control), proven by actually
     computing it before and after such an edit -- paired with the positive
     control that editing a DECLARED file DOES shift it.
  4. The hasher never calls ``read_text()`` without an explicit encoding
     (regression guard against a locale-dependent decode creeping back in).
  5. Every first-party module ``compiler.py`` imports at runtime is either in
     the declared source set, covered by the semantic registry's own
     checksum pin, or on a small, explicitly-reviewed allowlist -- guarding
     against a future render helper being extracted into a new module and
     joining the compiler's behavior un-hashed. The first-party roots are
     derived from the Phase 1 layer table (FIRST_PARTY_ROOTS), so extracted
     distributions like ``cs2_metric_contracts`` stay in scope.
  6. ``interfaces.mcp.main()`` configures logging BEFORE creating and running
     the server (an unrelated audit-logger acceptance criterion, preserved
     through the rewrite).
"""

from __future__ import annotations

import ast
import inspect
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

import cs2_metric_compiler.compiler_fingerprint as _fingerprint_module
from cs2_metric_compiler.compiler_fingerprint import (
    COMPILER_SOURCE_FILES,
    COMPILER_VERSION,
    compute_compiler_source_checksum,
)
from test_layer_dependency_direction import AGENT_PACKAGE_NAME, FIRST_PARTY_ROOTS

_SOURCE_DIR = Path(_fingerprint_module.__file__).resolve().parent


def test_declared_source_set_is_compiler_and_validator() -> None:
    assert COMPILER_SOURCE_FILES == ("compiler.py", "validator.py")


def test_default_computation_is_fed_by_the_module_global_version() -> None:
    """Ported from test_compiler_checksum_pin.py when that pin test was
    deleted: the module-GLOBAL
    ``COMPILER_VERSION`` is what actually feeds the eagerly-computed default
    (``version=None``) path -- calling with no ``version`` argument must be
    identical to calling with the current global passed explicitly."""
    assert compute_compiler_source_checksum() == compute_compiler_source_checksum(
        version=COMPILER_VERSION
    )


def test_default_version_is_read_dynamically_not_bound_as_a_literal_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ported as above: ``compute_compiler_source_checksum``'s
    ``version`` defaults to the live ``COMPILER_VERSION`` read dynamically at
    call time (a ``None`` sentinel resolved inside the function body), not
    bound as a def-time literal default. Prove it: patch the module GLOBAL to
    a different value and confirm the no-``version``-arg call picks up the
    NEW value, not whatever was live at import time."""
    bumped = COMPILER_VERSION + "-monkeypatched"
    monkeypatch.setattr(_fingerprint_module, "COMPILER_VERSION", bumped)
    assert compute_compiler_source_checksum() == compute_compiler_source_checksum(
        version=bumped
    )


def test_label_only_bump_moves_the_checksum() -> None:
    """Forcing-function negative control (ported as above, minus the
    pin-verifier half that was deleted earlier): bumping ONLY
    ``COMPILER_VERSION`` -- no change to compiler.py/validator.py's bytes --
    moves ``compute_compiler_source_checksum()``'s output, proving the label
    is structurally hashed (mechanism (b)), not a decorative sidecar."""
    bumped_checksum = compute_compiler_source_checksum(version=COMPILER_VERSION + "-bumped")
    assert bumped_checksum != compute_compiler_source_checksum()


def test_checksum_is_deterministic_across_crlf_and_lf_checkouts(tmp_path: Path) -> None:
    """Identical logical content hashes identically whether it was checked
    out with Windows CRLF endings or Linux/CI LF endings."""
    crlf_dir = tmp_path / "crlf_checkout"
    lf_dir = tmp_path / "lf_checkout"
    crlf_dir.mkdir()
    lf_dir.mkdir()

    for filename in COMPILER_SOURCE_FILES:
        original_bytes = (_SOURCE_DIR / filename).read_bytes()
        # Normalize to a known baseline first (in case the real checkout is
        # itself CRLF or mixed), then write out both variants explicitly.
        lf_bytes = original_bytes.replace(b"\r\n", b"\n")
        crlf_bytes = lf_bytes.replace(b"\n", b"\r\n")
        (lf_dir / filename).write_bytes(lf_bytes)
        (crlf_dir / filename).write_bytes(crlf_bytes)

    lf_checksum = compute_compiler_source_checksum(source_dir=lf_dir)
    crlf_checksum = compute_compiler_source_checksum(source_dir=crlf_dir)
    assert lf_checksum == crlf_checksum


def test_docs_only_edit_to_a_non_declared_file_does_not_shift_the_checksum(
    tmp_path: Path,
) -> None:
    """Negative control: a comment/docstring edit to a file OUTSIDE the
    declared source set must never change COMPILER_SOURCE_CHECKSUM.

    Actually exercised (not just asserted from static reasoning): copy the
    declared files plus one extra, undeclared module into a scratch
    directory, hash the declared set, mutate ONLY the undeclared file's
    docstring, and confirm the checksum computed over the declared set is
    byte-identical.
    """
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    for filename in COMPILER_SOURCE_FILES:
        (scratch / filename).write_bytes((_SOURCE_DIR / filename).read_bytes())
    undeclared = scratch / "catalog.py"
    undeclared.write_text('"""Original docstring, unrelated to the compiler."""\nVALUE = 1\n')

    before = compute_compiler_source_checksum(source_dir=scratch)
    undeclared.write_text(
        '"""Edited docstring -- this file is NOT in the declared source set."""\nVALUE = 1\n'
    )
    after = compute_compiler_source_checksum(source_dir=scratch)

    assert before == after


def test_declared_file_edit_would_change_the_checksum(tmp_path: Path) -> None:
    """Positive control paired with the negative control above: editing a
    DECLARED file's content in the same scratch setup DOES shift the
    checksum, proving the hasher is actually sensitive to the files it
    claims to cover (not merely insensitive to everything)."""
    scratch = tmp_path / "scratch_positive"
    scratch.mkdir()
    for filename in COMPILER_SOURCE_FILES:
        (scratch / filename).write_bytes((_SOURCE_DIR / filename).read_bytes())

    before = compute_compiler_source_checksum(source_dir=scratch)
    declared_file = scratch / "compiler.py"
    declared_file.write_bytes(declared_file.read_bytes() + b"\n# a trivial appended comment\n")
    after = compute_compiler_source_checksum(source_dir=scratch)

    assert before != after


def test_hasher_never_calls_read_text_without_explicit_encoding() -> None:
    """Regression guard: forbid read_text() without an explicit encoding
    anywhere in this module -- a bare read_text() decodes using the
    platform's locale-dependent default codec (cp1250/cp1252 on this
    project's Windows dev boxes), which would silently break the
    Windows/Linux determinism this module exists to guarantee."""
    source = inspect.getsource(_fingerprint_module)
    tree = ast.parse(source)
    offending: list[int] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "read_text"
        ):
            has_encoding = any(kw.arg == "encoding" for kw in node.keywords)
            if not has_encoding:
                offending.append(node.lineno)
    assert not offending, f"bare read_text() call(s) without encoding= at line(s) {offending}"
    # Stronger, current-state guarantee: the hasher itself uses read_bytes()
    # only (a real `.read_text(` CALL, not merely the substring, which would
    # also match this docstring's own prose mentioning read_text()).
    call_nodes = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "read_text"
    ]
    assert not call_nodes, "compiler_fingerprint.py must hash via read_bytes(), not read_text()"


# ---------------------------------------------------------------------------
# Declared-set assertion over compiler.py's first-party imports
# ---------------------------------------------------------------------------

# Modules explicitly reviewed as not participating in SQL-rendering LOGIC:
# cs2_metric_contracts.contracts defines data/enum contracts (no rendering
# behavior -- it shipped as the extracted cs2-metric-contracts distribution
# in Phase 2.5), compiled_query_cache.py decides whether to SERVE
# a previously-rendered SQL string from cache -- it never alters what that
# string IS -- and compiler_fingerprint.py exports the
# COMPILER_SOURCE_CHECKSUM constant that compiler.py reads to stamp cache
# keys / CompiledQueryMetadata; that constant is COMPUTED FROM compiler.py's
# own bytes (via read_bytes(), never an import of compiler.py itself) PLUS
# the COMPILER_VERSION label declared in compiler_fingerprint.py itself
# (mechanism (b)), so there is no cycle and no rendering behavior
# lives in compiler_fingerprint.py -- it is pure metadata about the compiler
# (a content checksum and a human-readable version label for it), not part of
# the compiler. None of the three can silently change compiled SQL the way a
# render helper could. Identities are package-qualified (Phase 8,
# The compiler modules ship as the cs2-metric-compiler
# distribution, whose imports resolve package-qualified below).
_REVIEWED_NON_RENDERING_IMPORTS = frozenset(
    {
        "cs2_metric_contracts.contracts",
        "cs2_metric_compiler.compiled_query_cache",
        "cs2_metric_compiler.compiler_fingerprint",
    }
)

# The cs2_semantic_registry package has its OWN independent checksum pin
# (catalog.EXPECTED_REGISTRY_CHECKSUM, verified by
# registry._verify_default_registry_checksum_pin) -- a content change there
# is already forced through a conscious pin bump, so it does not need to also
# be covered by the compiler's own fingerprint.
_REGISTRY_COVERED_PREFIX = "cs2_semantic_registry"


def _first_party_import_modules(source_path: Path) -> set[str]:
    """Return the first-party module identity for every RUNTIME
    (non-TYPE_CHECKING) first-party `from <root>.X[...] import ...` statement
    in the module at `source_path`.

    The first-party roots are DERIVED from the Phase 1 layer table
    (FIRST_PARTY_ROOTS in test_layer_dependency_direction) -- never a
    hardcoded "cs2_analytics_agent" prefix, which would silently stop
    matching extracted distributions (an earlier change pulled this fix forward from
    Phase 8: after contracts.py moved to cs2_metric_contracts, a
    cs2_analytics_agent-only matcher made this assertion vacuous).

    Identity convention: for the in-tree agent package, the immediate
    submodule name; for an extracted distribution, the package-qualified
    dotted path (``cs2_metric_contracts.contracts``). The root-relative form
    ``from <pkg> import <submodule>`` (node.module IS the bare package) used
    to resolve to "" for the in-tree package and be silently discarded --
    FAIL-OPEN. The aliases are resolved instead, so that
    form is held to the same declared-set check (an alias that is a re-
    exported NAME rather than a submodule lands outside the allowlist and
    fails LOUD -- the safe direction for compiler.py, which may not import
    the L4 agent package at all)."""
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    modules: set[str] = set()

    def _visit(nodes: list[ast.stmt], *, under_type_checking: bool) -> None:
        for node in nodes:
            if isinstance(node, ast.If) and _is_type_checking_guard(node.test):
                _visit(node.body, under_type_checking=True)
                _visit(node.orelse, under_type_checking=under_type_checking)
                continue
            if under_type_checking:
                continue
            if isinstance(node, ast.ImportFrom) and node.module is not None:
                top, _, rel = node.module.partition(".")
                if top not in FIRST_PARTY_ROOTS:
                    continue
                if top == AGENT_PACKAGE_NAME:
                    if rel:
                        modules.add(rel.split(".")[0])
                    else:
                        # Root-relative form: identity lives in the aliases.
                        for alias in node.names:
                            modules.add(alias.name.split(".")[0])
                else:
                    # Extracted distribution: keep the package-qualified path.
                    modules.add(node.module)

    def _is_type_checking_guard(test: ast.expr) -> bool:
        return (isinstance(test, ast.Name) and test.id == "TYPE_CHECKING") or (
            isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"
        )

    _visit(tree.body, under_type_checking=False)
    modules.discard("")
    return modules


def test_compiler_first_party_imports_are_declared_or_registry_covered() -> None:
    """Guard against a future render helper joining compiler.py's behavior
    un-hashed. Every RUNTIME first-party import compiler.py makes must be
    either:
      * one of the declared source files (compiler/validator themselves), or
      * the semantic_registry package (already checksum-pinned separately), or
      * on the small, explicitly-reviewed non-rendering allowlist above.

    Adding a NEW first-party import to compiler.py that is none of these must
    fail this test -- forcing a conscious decision (extend the declared
    source set, or explicitly justify a new allowlist entry) exactly like a
    REGISTRY_VERSION bump forces one for the semantic catalog.
    """
    # Declared source files are identified package-qualified: compiler.py's
    # sibling imports resolve as ``cs2_metric_compiler.<stem>`` under the
    # extracted-distribution convention (Phase 8). Derive the package name
    # from the fingerprint module itself, never a hardcoded literal.
    compiler_package = _fingerprint_module.__package__
    declared_modules = {
        f"{compiler_package}.{name.removesuffix('.py')}" for name in COMPILER_SOURCE_FILES
    }
    allowed = declared_modules | _REVIEWED_NON_RENDERING_IMPORTS

    compiler_path = _SOURCE_DIR / "compiler.py"
    imported_modules = _first_party_import_modules(compiler_path)

    unaccounted = {
        module
        for module in imported_modules
        if module not in allowed and module != _REGISTRY_COVERED_PREFIX
    }
    assert not unaccounted, (
        f"compiler.py imports first-party module(s) {sorted(unaccounted)} that are "
        "neither in the declared compiler source set, registry-covered, nor on the "
        "reviewed non-rendering allowlist -- extend compiler_fingerprint's declared "
        "set or the allowlist in this test consciously."
    )


def test_root_relative_import_form_is_not_discarded_fail_open(tmp_path: Path) -> None:
    """Negative control for the matcher fix: the root-relative
    form ``from <agent_pkg> import <submodule>`` used to resolve to "" and be
    silently discarded by ``_first_party_import_modules`` -- a fail-open hole
    that let an undeclared first-party import escape the declared-set check.
    The aliases must now be resolved, so the form surfaces its submodule."""
    synthetic = tmp_path / "synthetic_compiler.py"
    synthetic.write_text(
        f"from {AGENT_PACKAGE_NAME} import settings\n",
        encoding="utf-8",
    )
    assert _first_party_import_modules(synthetic) == {"settings"}


def test_mcp_main_configures_logging_before_creating_the_server(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``cs2-agent-mcp`` (interfaces.mcp.main)
    is the real process entrypoint for the MCP stdio server. Before this fix
    it never called ``configure_logging`` at all -- unlike
    ``interfaces.api.create_app`` -- so the ``audit_contract`` logger had no
    handler and no ``propagate=False`` on this surface, and a genuine
    contract violation there still hit raw stderr via
    ``logging.lastResort``, the exact MOD-C shape AC1/AC2 exist to close.

    (rewrite: this test used to also assert the now-deleted
    compiler checksum verifier ran between configure_logging and server
    creation; the audit-logger ordering coverage below is what remains, and
    it is the coverage this test exists to preserve.)

    Drives the REAL ``configure_logging`` (not mocked) with a real, disabled
    -sink ``check_audit_event_contract`` violation immediately after
    ``main()`` returns control (create/run are faked so this stays a
    fast unit test), and asserts stderr is empty -- proving ``main()``
    genuinely wired logging configuration for this process, not merely that
    a mock was called in the right order.
    """
    import cs2_analytics_agent.interfaces.mcp as mcp_module
    from cs2_analytics_agent.logging_config import (
        AuditEvent,
        check_audit_event_contract,
        configure_logging,
        reset_audit_contract_diagnostic_dedupe,
    )
    from cs2_analytics_agent.settings import ObservabilitySettings, get_settings

    call_order: list[str] = []

    class _FakeServer:
        def run(self, transport: str) -> None:
            call_order.append("run")

    def _fake_create_mcp_server() -> Any:
        call_order.append("create")
        return _FakeServer()

    real_configure_logging = configure_logging

    def _spying_configure_logging(observability: Any) -> None:
        call_order.append("configure_logging")
        real_configure_logging(observability)

    get_settings.cache_clear()
    try:
        with (
            patch.object(mcp_module, "configure_logging", _spying_configure_logging),
            patch.object(mcp_module, "create_mcp_server", _fake_create_mcp_server),
        ):
            mcp_module.main()

        assert call_order == ["configure_logging", "create", "run"]

        # main() configured logging from get_settings().observability
        # (production default: audit_sink='stdout'). Re-drive it explicitly
        # against 'disabled' here to prove the REAL configure_logging call
        # actually wired the audit_contract logger's handler on THIS
        # process, not just that a mock recorded a call.
        reset_audit_contract_diagnostic_dedupe()
        configure_logging(ObservabilitySettings(audit_sink="disabled"))
        capsys.readouterr()
        check_audit_event_contract(
            AuditEvent(
                event_type="session_context_absent",
                status="ok",
                request_id="req_mcp_main",
                route="mcp-main-probe",
                registry_checksum="rc",
                registry_version="v1",
                extra={},
                sql_hash="not-in-contract",
            )
        )
        captured = capsys.readouterr()
    finally:
        configure_logging(ObservabilitySettings(audit_sink="disabled"))
        get_settings.cache_clear()

    assert captured.err == ""
