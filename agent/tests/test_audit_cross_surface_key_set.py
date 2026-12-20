"""Runtime audit-event key-set contract.

Prevents the F1 divergence class found by the refactor: cli's
``_log_ask_result`` silently omitted ``cache_status`` while api's
``_log_planner_result`` set it, for the SAME ``event_type``. A human caught
it by diffing field-by-field; a runtime key-set / JSON-snapshot guardrail
could not, because every :class:`~cs2_analytics_agent.logging_config.
AuditEvent` field defaults to ``None`` -- a dumped record always has every
field NAME present whether or not the caller passed it.

Three earlier rounds of this test were built as an ``ast``-based scanner
over ``interfaces/*.py`` source, and each round found a NEW syntax shape the
scanner didn't understand (a dispatch-map ``event_type``, a runtime-mutated
dispatch dict, a reassigned local, ...). The scanner was enumerating
dispatch *syntaxes* instead of closing the class -- an unwinnable game
against arbitrarily convoluted future code. This version closes the class
structurally instead: :func:`~cs2_analytics_agent.logging_config.
check_audit_event_contract` compares ``AuditEvent.model_fields_set``
(pydantic's exact "which fields did this constructor call pass explicitly",
regardless of how convoluted the code path that computed them was) against
a checked-in, per-``event_type`` contract
(``logging_config._EVENT_FIELD_CONTRACTS``), with legitimate per-route
exceptions keyed on ``(event_type, route)`` -- ``route`` is a field ON the
record, so the key is DATA, immune to any future refactor moving code
between files or functions. See ``logging_config.py``'s module-level
comment above ``_EVENT_FIELD_CONTRACTS`` for the full design.

Enforcement routing: a first attempt scoped
enforcement via call-stack inspection inside ``log_audit_event`` itself
(checking whether the caller's module lived under
``cs2_analytics_agent.interfaces``). That silently skipped validation for
ANY caller shape that wasn't a direct synchronous call from such a module --
a decorator, thread-target, callback, or base-class method defined OUTSIDE
``interfaces/`` disabled the whole invariant with zero tripwire, exactly the
"silent gap" failure mode this whole feature exists to prevent, and it made
the leaf ``logging_config`` module hardcode a string naming its own
consumers. Deleted. Instead, ``interfaces/audit.py`` exposes an explicit
``emit_audit_event(event, settings)`` wrapper that calls
``check_audit_event_contract`` THEN ``log_audit_event`` -- every real
audit-event call site in ``interfaces/`` (api.py/mcp.py/audit.py) calls
THAT, never bare ``log_audit_event``. "Is this call site validated" is now
answerable by reading the call site itself, not by introspecting the call
stack at runtime. ``log_audit_event`` performs NO validation at all; the
handful of pre-existing, narrowly-scoped unit tests elsewhere that construct
a deliberately minimal ``AuditEvent`` directly to test ``log_audit_event``'s
OWN redaction/capping mechanics call it directly and stay unvalidated,
simply because they never call ``emit_audit_event``.

This module's own tests exercise ``check_audit_event_contract`` (the pure,
routing-agnostic validation function) directly for the core mechanism, the
real production builders end-to-end for the deferred-gap staleness checks
and the two previously-unexercised fall-through paths, and the explicit
``emit_audit_event`` vs. bare
``log_audit_event`` routing distinction.

Note on what changed and why: the
original design was "validated at the
``log_audit_event`` choke point" -- round 5 moved validation OFF that single
choke point onto an OPT-IN wrapper (``emit_audit_event``) instead, to fix
round 5's own MAJ-1 (call-stack-based scoping silently skipped validation
for out-of-pattern callers). That was a real, deliberate design drift from
the originally-recorded guarantee, and it reopened a DIFFERENT gap: nothing
stopped a caller from reaching bare ``log_audit_event`` instead of
``emit_audit_event`` (proven: mutating ``audit.log_query_refused`` to call
bare ``log_audit_event`` while dropping ``metric_ids=`` left the full suite
green). ``test_no_bare_log_audit_event_calls_outside_emit_audit_event``,
below, restores the "every real call site is validated" guarantee by
ENFORCEMENT (a checked call-name invariant) rather than by STRUCTURE (a
single choke-point function everything necessarily passes through) -- the
guarantee is the same; the mechanism holding it is not the original one,
and this docstring is the record of that.
"""

from __future__ import annotations

import ast
import asyncio
import json
import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, cast

import pytest

from cs2_analytics_agent.interfaces import audit
from cs2_analytics_agent.logging_config import (
    _EVENT_FIELD_CONTRACTS,
    _EVENT_FIELD_EXEMPTIONS,
    AuditContractViolationError,
    AuditEvent,
    check_audit_event_contract,
    log_audit_event,
    reset_audit_contract_diagnostic_dedupe,
)
from cs2_analytics_agent.settings import (
    ObservabilitySettings,
    SecuritySettings,
    Settings,
)
from cs2_metric_compiler.compiler_fingerprint import COMPILER_SOURCE_CHECKSUM


def _settings() -> ObservabilitySettings:
    return ObservabilitySettings()


def _parse_module(text: str, filename: str) -> ast.Module:
    return ast.parse(text, filename=filename)


class _LogAuditEventReferenceVisitor(ast.NodeVisitor):
    """Finds every REFERENCE to the name ``log_audit_event`` in one module,
    tracking the enclosing function name for each. A call-only check is
    defeated by ``from ... import log_audit_event as _emit_raw`` followed by
    ``_emit_raw(...)``, since the CALLEE at that point is a Name node whose
    id is ``_emit_raw``, not ``log_audit_event`` -- the only remaining
    textual trace of the rename is the ``ast.alias`` binding itself. Rules,
    per node kind:

    - ``Name``/``Attribute`` (a bare-name reference or an
      ``<expr>.log_audit_event`` attribute access): flagged everywhere,
      including inside ``interfaces/audit.py`` -- EXCEPT the single
      ``ast.Name``/``ast.Attribute`` node that is literally the callee of
      the one legitimate call inside ``emit_audit_event``. ``visit_Call``
      allow-lists that one CALLEE NODE by object identity (``id(func)``,
      recorded in ``_allowed_nodes``) before recursing into it; it does not
      exempt the whole file or the whole enclosing function -- a rebind
      (``_sink = log_audit_event``), a non-call reference passed as an
      argument (``threading.Thread(target=log_audit_event)``,
      ``functools.partial(log_audit_event)``, a dict value, a decorator
      argument, ...), or a second reference anywhere else in
      ``interfaces/audit.py`` is still flagged (an earlier version of this
      visitor exempted ALL such
      references inside ``audit.py`` via a blanket ``if self._is_audit_py:
      return`` in ``visit_Name``/``visit_Attribute``, which a reviewer
      proved defeatable by exactly this class of rebind/reference).
    - ``alias`` (an import binding) / ``Constant`` (a string literal): NOT
      excluded for audit.py -- audit.py legitimately has exactly one PLAIN,
      non-renamed import of ``log_audit_event`` (``asname is None``, always
      allowed, anywhere), but an ACTUAL rename (``asname`` differs from the
      real name) or the bare string ``"log_audit_event"`` (what a
      ``getattr(module, "log_audit_event")`` bypass leaves behind) has no
      legitimate use ANYWHERE, including inside audit.py itself -- that is
      precisely how the alias-based bypass (round 7) was smuggled in.

    Module-level (not nested inside a loop) specifically to avoid closing
    over a loop variable -- see
    ``test_no_bare_log_audit_event_calls_outside_emit_audit_event``.
    """

    _TARGET = "log_audit_event"

    def __init__(self, is_audit_py: bool, allowed_function: str) -> None:
        self._is_audit_py = is_audit_py
        self._allowed_function = allowed_function
        self._func_stack: list[str] = []
        self._allowed_nodes: set[int] = set()
        self.offenders: list[str] = []

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._func_stack.append(node.name)
        self.generic_visit(node)
        self._func_stack.pop()

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._func_stack.append(node.name)
        self.generic_visit(node)
        self._func_stack.pop()

    def _enclosing(self) -> str:
        return self._func_stack[-1] if self._func_stack else "<module>"

    def _flag(self, lineno: int, kind: str) -> None:
        self.offenders.append(f"{self._enclosing()} (line {lineno}, {kind})")

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        is_bare_name = isinstance(func, ast.Name) and func.id == self._TARGET
        is_attr = isinstance(func, ast.Attribute) and func.attr == self._TARGET
        at_the_one_allowed_site = (
            self._is_audit_py and self._func_stack == [self._allowed_function]
        )
        if (is_bare_name or is_attr) and at_the_one_allowed_site:
            self._allowed_nodes.add(id(func))
        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        self.generic_visit(node)
        if node.id == self._TARGET and id(node) not in self._allowed_nodes:
            self._flag(node.lineno, "name reference")

    def visit_Attribute(self, node: ast.Attribute) -> None:
        self.generic_visit(node)
        if node.attr == self._TARGET and id(node) not in self._allowed_nodes:
            self._flag(node.lineno, "attribute reference")

    def visit_alias(self, node: ast.alias) -> None:
        # Deliberately NOT excluded for audit.py, unlike visit_Name/
        # visit_Attribute above: audit.py legitimately has exactly one
        # PLAIN (non-renamed) import of log_audit_event (asname is None),
        # which this allows everywhere including audit.py -- but an ACTUAL
        # rename (``as X``, asname differs from the real name) has NO
        # legitimate use anywhere, including inside audit.py itself. This is
        # precisely what a `from ... import log_audit_event as _emit_raw`
        # bypass leaves behind even when the eventual CALL uses the alias
        # name (``_emit_raw(...)``), not ``log_audit_event`` -- the ONLY
        # textual trace of that bypass is at this import-alias binding.
        if node.name != self._TARGET:
            return
        if node.asname is None or node.asname == node.name:
            return  # plain import, not a rename -- legitimate anywhere it's needed
        self._flag(getattr(node, "lineno", 0), "import alias")

    def visit_Constant(self, node: ast.Constant) -> None:
        # Also NOT excluded for audit.py: it never legitimately contains the
        # bare string "log_audit_event" (its own import/call use the real
        # AST name/attribute forms, not a string), so this string appearing
        # ANYWHERE (e.g. a getattr(..., "log_audit_event") bypass written
        # inside a different function in audit.py) is suspicious too.
        if node.value == self._TARGET:
            self._flag(node.lineno, "string constant")


def _capture_checked_events(monkeypatch: pytest.MonkeyPatch) -> list[AuditEvent]:
    """Capture every ``AuditEvent`` that reaches contract validation, by
    wrapping ``interfaces.audit``'s OWN ``check_audit_event_contract``
    binding (the name ``emit_audit_event`` actually calls -- it was imported
    directly into ``audit.py``'s namespace via ``from
    cs2_analytics_agent.logging_config import check_audit_event_contract``,
    so patching it there, not on ``logging_config`` itself, is what
    ``emit_audit_event`` picks up).
    """
    captured: list[AuditEvent] = []
    original = audit.check_audit_event_contract

    def _wrapper(event: AuditEvent) -> None:
        captured.append(event)
        original(event)

    monkeypatch.setattr(audit, "check_audit_event_contract", _wrapper)
    return captured


class _NullExecutor:
    """Minimal stand-in satisfying ``MetricResultExecutor`` structurally --
    never actually invoked by ``suggest_clarification`` (a deterministic,
    query-free MCP tool; see its own docstring), so it needs no real
    behavior. Self-contained deliberately:
    importing fixtures from ``test_mcp_server`` at module scope relied on
    pytest's default rootdir ``sys.path`` insertion and would break under
    ``--import-mode=importlib``; this file now depends on nothing outside
    itself.
    """

    def execute(self, compiled: Any) -> Any:
        raise NotImplementedError("not exercised by suggest_clarification")


def _mcp_settings() -> Settings:
    return Settings(security=SecuritySettings(mcp_enabled=True))


def _call_mcp_tool(server: Any, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    result = asyncio.run(server.call_tool(name, arguments))
    if isinstance(result, dict):
        return result
    if isinstance(result, tuple) and len(result) == 2 and isinstance(result[1], dict):
        return cast("dict[str, Any]", result[1])
    return cast("dict[str, Any]", json.loads(result[0].text))


# ---------------------------------------------------------------------------
# Core mechanism: exercised directly against check_audit_event_contract, a
# pure function -- no routing decision involved here, that is a separate,
# explicitly-tested concern (see the bottom of this file).
# ---------------------------------------------------------------------------


def test_a_correctly_shaped_event_passes() -> None:
    check_audit_event_contract(
        AuditEvent(
            event_type="query_executed",
            status="ok",
            request_id="req_ok",
            route="query",
            metric_query_id="mq_1",
            sql_hash="sqlhash",
            compiler_checksum="compilerchecksum",
            query_engine_metadata=None,
            timing_ms=5,
            cache_status="hit",
            safety_classification="safe_metric_query",
            registry_checksum="regchecksum",
            registry_version="v1",
            metric_ids=["player.kd_ratio"],
        )
    )


def test_f1_reconstruction_is_caught() -> None:
    """Faithful reconstruction of the historical shape (see
    the earlier version of ``agent/src/cs2_analytics_agent/interfaces/cli.py``):
    cli's ``_log_ask_result`` derived ``event_type``/``status`` from a local
    ``_ASK_RESULT_STATUS_EVENTS = {"answered": ("answer_returned", "ok")}``
    dispatch dict and never passed ``cache_status`` at all, while api's
    sibling builder did. The exact dispatch MECHANISM is irrelevant here --
    only the FINAL explicit kwargs matter to ``model_fields_set`` -- which is
    exactly why this class of bug cannot recur regardless of how convoluted
    a future dispatch path is.
    """
    ask_result_status_events: dict[str, tuple[str, str]] = {"answered": ("answer_returned", "ok")}
    default_ask_result_event: tuple[str, str] = ("query_failed", "failed")
    event_type, status = ask_result_status_events.get("answered", default_ask_result_event)
    with pytest.raises(AuditContractViolationError, match="cache_status"):
        check_audit_event_contract(
            AuditEvent(
                event_type=event_type,
                status=status,
                request_id="req_f1",
                route="cli/ask",
                metric_query_id="mq_1",
                sql_hash="sqlhash",
                query_engine_metadata=None,
                timing_ms=5,
                refusal_reason=None,
                clarification_reason=None,
                safety_classification=None,
                registry_checksum="regchecksum",
                registry_version="v1",
                metric_ids=["player.kd_ratio"],
                extra={},
                # cache_status deliberately never passed here, exactly like
                # the historical _log_ask_result.
            )
        )


def test_single_site_non_vacuity_query_executed() -> None:
    """query_executed has exactly ONE
    construction site (``audit.log_query_executed``) after this task's own
    extraction -- proving the contract still catches an omission there even
    though a cross-site comparison would have nothing to compare against."""
    with pytest.raises(AuditContractViolationError, match="cache_status"):
        check_audit_event_contract(
            AuditEvent(
                event_type="query_executed",
                status="ok",
                request_id="req",
                route="query",
                metric_query_id="mq",
                sql_hash="h",
                compiler_checksum="c",
                query_engine_metadata=None,
                timing_ms=1,
                safety_classification="safe_metric_query",
                registry_checksum="r",
                registry_version="v",
                metric_ids=["player.kd_ratio"],
                # cache_status omitted
            )
        )


def test_a_different_site_and_field_is_also_caught() -> None:
    """A second, independently-chosen (event_type, route, field) triple --
    proves this isn't special-cased to query_executed/cache_status.
    ``request_refused`` at ``route="query"`` unconditionally has a
    MetricQuery in scope (Category (a)), so ``metric_ids`` is required."""
    with pytest.raises(AuditContractViolationError, match="metric_ids"):
        check_audit_event_contract(
            AuditEvent(
                event_type="request_refused",
                status="refused",
                request_id="req",
                route="query",
                metric_query_id="mq",
                compiler_checksum="c",
                refusal_reason="bad",
                timing_ms=1,
                safety_classification="unsafe",
                registry_checksum="r",
                registry_version="v",
                # metric_ids omitted
            )
        )


def test_unknown_event_type_fails_loudly() -> None:
    """A new event_type never registered in the contract must fail loudly,
    naming it -- never silently pass through unchecked."""
    with pytest.raises(AuditContractViolationError, match="totally_new_event_type"):
        check_audit_event_contract(
            AuditEvent(
                event_type="totally_new_event_type",
                status="ok",
                request_id="req",
                route="somewhere",
            )
        )


def test_contract_manifests_are_immutable() -> None:
    """The contract/exemption manifests are ``MappingProxyType``-wrapped -- a
    prior draft's positional allowlist could be (and was) mutated at
    runtime, defeating its purpose as a fixed, reviewed pin."""
    with pytest.raises(TypeError):
        _EVENT_FIELD_CONTRACTS["query_executed"] = frozenset()  # type: ignore[index]
    with pytest.raises(TypeError):
        _EVENT_FIELD_EXEMPTIONS[("query_executed", "query")] = frozenset()  # type: ignore[index]


@contextmanager
def _capture_contract_logger(caplog: pytest.LogCaptureFixture) -> Iterator[None]:
    """Attach caplog's OWN handler directly to the ``audit_contract`` logger,
    and force ``propagate = False`` for the duration.

    ``configure_logging`` now sets
    ``contract_logger.propagate = False`` (closing a root-configured-handler
    stderr leak) -- pytest's ``caplog`` fixture only ever attaches its
    capture handler at the ROOT logger, so relying on propagation to observe
    this logger's records no longer works once propagate is False.

    Attaching directly is necessary but NOT sufficient on its own: if
    ``propagate`` happens to still be ``True`` (its Python default, and this
    module's own tests never call ``configure_logging``, so its value here
    depends entirely on whatever some OTHER test in the same pytest process
    last set it to -- order-dependent, exactly the global-state trap this
    task's tests must not fall into), the record ALSO propagates to root,
    where pytest's own auto-attached capturing handler is the SAME object as
    ``caplog.handler`` -- so it fires a second time and every assertion
    counting records would see double. Explicitly forcing (and restoring)
    ``propagate`` here makes every test using this helper deterministic
    regardless of what ran before it or in isolation via ``pytest -k``.
    """
    contract_logger = logging.getLogger("cs2_analytics_agent.audit_contract")
    original_propagate = contract_logger.propagate
    contract_logger.propagate = False
    contract_logger.addHandler(caplog.handler)
    try:
        yield
    finally:
        contract_logger.removeHandler(caplog.handler)
        contract_logger.propagate = original_propagate


def test_non_strict_production_mode_logs_and_does_not_raise(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """With strict mode explicitly disabled
    (the production default when NOT running under pytest), a violation must
    be logged, never raised -- an audit-logging assertion must not be able
    to fail a real served request. Without this test the non-strict branch
    had zero coverage."""
    monkeypatch.setenv("CS2_AGENT_AUDIT_CONTRACT_STRICT", "0")
    caplog.set_level("WARNING", logger="cs2_analytics_agent.audit_contract")
    with _capture_contract_logger(caplog):
        check_audit_event_contract(
            AuditEvent(
                event_type="query_executed",
                status="ok",
                request_id="req_non_strict",
                route="query",
                # deliberately missing every other query_executed field
            )
        )
    assert any(
        "AuditEvent contract violation" in record.message and "cache_status" in record.message
        for record in caplog.records
    )


def test_extra_field_diagnostic_is_deduped_per_event_type_route_field(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """N violations of the SAME (event_type, route, field) must
    produce AT MOST ONE diagnostic record, not N -- e.g. a shared builder
    stamping a field not yet in one event_type's contract would otherwise
    log once PER REQUEST, unrate-limited (MOD-D). This is a
    GENERAL bound, independent of the answer_returned/
    clarification_requested/dashboard_design_completed source-fix in this
    same commit (which removes the specific compiler_checksum noise at its
    source) -- it must hold for any future extra field too.

    Non-vacuity: reverting check_audit_event_contract's dedupe call (this
    commit) reproduces 5 records for 5 identical calls here -- verified
    manually, recorded in COMPLETION_PACKET.md.

    Resets the process-lifetime dedupe cache first (see the module-level
    note in logging_config.py above ``_extra_field_diagnostics_seen``) so an
    earlier test hitting this exact (event_type, route, field) can't
    silently make this test pass for the wrong reason (zero NEW records
    because everything was already "seen", not because dedupe correctly
    collapsed 5 calls down to 1 within THIS test).
    """
    reset_audit_contract_diagnostic_dedupe()
    caplog.set_level("WARNING", logger="cs2_analytics_agent.audit_contract")
    event = AuditEvent(
        event_type="session_context_absent",
        status="ok",
        request_id="req_dedupe",
        route="ask",
        registry_checksum="rc",
        registry_version="v1",
        extra={},
        # session_context_absent's contract has no sql_hash -- a controlled,
        # minimal "extra field" violation, with every one of the contract's
        # OWN required fields present so nothing here ever raises.
        sql_hash="not-in-contract",
    )

    with _capture_contract_logger(caplog):
        for _ in range(5):
            check_audit_event_contract(event)

    extra_field_records = [
        record
        for record in caplog.records
        if "sql_hash" in record.message and "session_context_absent" in record.message
    ]
    assert len(extra_field_records) == 1, (
        "expected exactly one deduped diagnostic for 5 identical "
        f"(event_type, route, field) violations, got {len(extra_field_records)}"
    )

    # A genuinely DIFFERENT field for the SAME (event_type, route) is a NEW
    # violation and must still get its own first-occurrence record -- the
    # dedupe key is per-field, not a blanket "already warned once for this
    # route" suppression.
    caplog.clear()
    second_event = AuditEvent(
        event_type="session_context_absent",
        status="ok",
        request_id="req_dedupe_2",
        route="ask",
        registry_checksum="rc",
        registry_version="v1",
        extra={},
        cache_status="hit",
    )
    with _capture_contract_logger(caplog):
        check_audit_event_contract(second_event)
    assert any(
        "cache_status" in record.message and "session_context_absent" in record.message
        for record in caplog.records
    )


def test_missing_field_diagnostic_is_deduped_per_event_type_route_field(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The missing-field diagnostic --
    logged only in non-strict/production mode, since strict mode always
    RAISES instead -- must be deduped the same way as the extra-field
    diagnostic. The first cut only deduped "extra"; a live missing
    -field gap in a non-strict production process would otherwise log once
    PER CALL, unbounded -- within AC3's letter (which named only the "extra
    field" diagnostic) but not its intent.

    Non-vacuity: reverting the dedupe call on the missing-field branch of
    check_audit_event_contract reproduces 10 records for 10 identical calls
    here -- verified manually, recorded in COMPLETION_PACKET.md.
    """
    monkeypatch.setenv("CS2_AGENT_AUDIT_CONTRACT_STRICT", "0")
    reset_audit_contract_diagnostic_dedupe()
    caplog.set_level("WARNING", logger="cs2_analytics_agent.audit_contract")
    event = AuditEvent(
        event_type="query_executed",
        status="ok",
        request_id="req_missing_dedupe",
        route="query",
        # deliberately missing every other query_executed field
    )
    with _capture_contract_logger(caplog):
        for _ in range(10):
            check_audit_event_contract(event)

    missing_records = [
        record
        for record in caplog.records
        if "AuditEvent contract violation" in record.message and "cache_status" in record.message
    ]
    assert len(missing_records) == 1, (
        "expected exactly one deduped missing-field diagnostic for 10 identical "
        f"(event_type, route, field) violations, got {len(missing_records)}"
    )


def test_unregistered_event_type_diagnostic_is_deduped(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Same bound for the unregistered-
    event_type diagnostic (an event_type with no _EVENT_FIELD_CONTRACTS
    entry at all).

    Non-vacuity: reverting the dedupe call on this branch of
    check_audit_event_contract reproduces 10 records for 10 identical calls
    here -- verified manually, recorded in COMPLETION_PACKET.md.
    """
    monkeypatch.setenv("CS2_AGENT_AUDIT_CONTRACT_STRICT", "0")
    reset_audit_contract_diagnostic_dedupe()
    caplog.set_level("WARNING", logger="cs2_analytics_agent.audit_contract")
    event = AuditEvent(
        event_type="totally_unregistered_event_type_for_dedupe_test",
        status="ok",
        request_id="req_unregistered_dedupe",
        route="ask",
    )
    with _capture_contract_logger(caplog):
        for _ in range(10):
            check_audit_event_contract(event)

    unregistered_records = [
        record
        for record in caplog.records
        if "not registered in _EVENT_FIELD_CONTRACTS" in record.message
        and "totally_unregistered_event_type_for_dedupe_test" in record.message
    ]
    assert len(unregistered_records) == 1, (
        "expected exactly one deduped unregistered-event_type diagnostic for 10 "
        f"identical violations, got {len(unregistered_records)}"
    )


def test_strict_mode_raises_on_every_call_regardless_of_dedupe_state() -> None:
    """Regression guard: the AC3 dedupe cache governs ONLY
    whether a non-strict violation gets LOGGED more than once -- it must
    NEVER suppress a strict-mode RAISE. Every existing pytest.raises(...)
    test in this suite (test_f1_reconstruction_is_caught,
    test_single_site_non_vacuity_query_executed,
    test_a_different_site_and_field_is_also_caught,
    test_unknown_event_type_fails_loudly, ...) depends on this holding for a
    SINGLE call; this test proves it holds across REPEATED identical calls
    too, for both the missing-field and unregistered-event_type branches --
    the two branches MINOR-3 added dedupe to.
    """
    reset_audit_contract_diagnostic_dedupe()
    missing_field_event = AuditEvent(
        event_type="query_executed",
        status="ok",
        request_id="req_strict_repeat",
        route="query",
        # deliberately missing every other query_executed field
    )
    for _ in range(5):
        with pytest.raises(AuditContractViolationError, match="cache_status"):
            check_audit_event_contract(missing_field_event)

    unregistered_event = AuditEvent(
        event_type="totally_unregistered_event_type_for_strict_repeat_test",
        status="ok",
        request_id="req_strict_repeat_unregistered",
        route="ask",
    )
    for _ in range(5):
        with pytest.raises(
            AuditContractViolationError,
            match="totally_unregistered_event_type_for_strict_repeat_test",
        ):
            check_audit_event_contract(unregistered_event)


# ---------------------------------------------------------------------------
# Enforcement routing: emit_audit_event validates, bare log_audit_event does
# not. This is INTENTIONALLY the case for the low-level function itself
# (test_bare_log_audit_event_is_unvalidated_by_design, below) -- the
# pre-existing log_audit_event unit tests in test_settings_and_entrypoints.py
# rely on exactly that to stay unmodified. But "the low-level function is
# unvalidated by design" is NOT a blessing of PRODUCTION code calling it
# directly -- that is a live, untripwired bypass (a reviewer
# mutated audit.log_query_refused to call bare
# log_audit_event and drop metric_ids=query.metric_ids -- a real F1-shaped
# regression on /query and mcp/run_metric_query -- and the full suite stayed
# green, because nothing checked which callers actually reach
# log_audit_event). test_no_bare_log_audit_event_calls_outside_
# emit_audit_event, directly below, is what pins production callers; the
# test immediately after it documents the intentionally-unvalidated
# low-level function.
# ---------------------------------------------------------------------------


def test_no_bare_log_audit_event_calls_outside_emit_audit_event() -> None:
    """The ONLY reference to the name
    ``log_audit_event`` anywhere under ``agent/src/cs2_analytics_agent/``
    (outside ``interfaces/audit.py`` itself, where only the one CALL inside
    ``emit_audit_event`` is allowed) must not exist at all. A plain
    ``from cs2_analytics_agent.logging_config import log_audit_event`` +
    bare call in any new module, ``audit.log_audit_event(...)`` (one word
    away from the correct ``audit.emit_audit_event(...)`` at 14 sites in the
    very file that defines it), ``from ... import log_audit_event as
    _emit_raw`` followed by ``_emit_raw(...)`` (round 7's proof: this alias
    shape defeated a call-NAME-only check, since the CALLEE at the call site
    is ``_emit_raw``, not ``log_audit_event`` -- only the IMPORT BINDING
    still says the real name), ``getattr(logging_config, "log_audit_event")
    (...)``, or a cherry-pick/revert from before this routing existed would
    otherwise bypass contract validation completely and silently -- proven
    twice: routing ``audit.log_query_refused`` through bare
    ``log_audit_event`` (round 6) and through an ``as _emit_raw`` alias
    (round 7), each time also dropping ``metric_ids=query.metric_ids`` (the
    exact F1 shape, on /query and mcp/run_metric_query), left the full suite
    green with zero signal.

    See :class:`_LogAuditEventReferenceVisitor` for the exact detection
    rule. It is a pure NAME-REFERENCE check (never a dispatch/field
    resolver), and it is NOT a total ceiling. Two distinct, honestly
    different residuals remain (an earlier docstring here collapsed
    both into one overclaim,
    "adversarial-only and confined to the single reviewed file", which is
    false for the second one):

    1. A nested ``def``/method literally named ``emit_audit_event`` written
       INSIDE ``interfaces/audit.py`` (the one file this test deliberately
       trusts to contain the real wrapper) could shadow the real one. This
       residual genuinely IS confined to that single file.
    2. STRING-BUILT dynamic name resolution -- e.g.
       ``getattr(m, "log_" + "audit_event")``, ``vars(m)["log_"+"audit_event"]``,
       an f-string name, ``"_".join([...])``, ``bytes.decode()``, slicing, an
       ``importlib`` lookup, or a module-level ``__getattr__`` shim -- never
       produces an ``ast.Constant`` equal to the literal string
       ``"log_audit_event"``, so ``visit_Constant`` cannot see it. This is
       NOT confined to ``audit.py``; it evades in ANY file. It is
       deliberately NOT closed here: it is adversarial-only (no realistic
       refactor produces it) and, unlike the earlier AST-scanner rounds'
       enumerable syntax gaps, it is fundamentally out of a static-string
       check's reach -- closing it would mean re-implementing a general
       string-value analyzer, which is a different and disproportionate
       mechanism. It is recorded here, not chased.
    """
    import pathlib

    # Deriving src_root from an imported
    # module's __file__ trusts whatever editable-install .pth resolved at
    # import time -- under a stale .pth (a known footgun of editable installs
    # shared across worktrees) that can point
    # at a DIFFERENT checkout entirely, silently scanning branch-irrelevant
    # source and passing green without ever looking at the branch under
    # review. Anchor on this test file's own on-disk location instead, which
    # is always the checkout this test itself was loaded from.
    src_root = pathlib.Path(__file__).parents[1] / "src" / "cs2_analytics_agent"
    allowed_file = src_root / "interfaces" / "audit.py"
    allowed_function = "emit_audit_event"

    # If src_root ever mis-resolves (a
    # layout change, a typo'd parents[] index, ...), rglob silently yields 0
    # files -> 0 offenders -> this test passes green having scanned nothing
    # at all -- exactly the "silently skips" failure mode this whole task
    # exists to kill. Assert the scan actually reached the one file it must
    # always reach, not a magic file count.
    files = sorted(src_root.rglob("*.py"))
    assert allowed_file in files, (
        f"src_root resolved to {src_root!r}, which does not contain "
        f"{allowed_file!r} -- the scan found nothing meaningful; src_root "
        "derivation is broken"
    )

    offenders: list[str] = []
    for path in files:
        is_audit_py = path == allowed_file
        text = path.read_text(encoding="utf-8")
        visitor = _LogAuditEventReferenceVisitor(is_audit_py, allowed_function)
        visitor.visit(_parse_module(text, str(path)))
        offenders.extend(f"{path.relative_to(src_root)}::{loc}" for loc in visitor.offenders)

    assert not offenders, (
        "reference(s) to log_audit_event found outside "
        f"interfaces/audit.py::{allowed_function} -- route through "
        f"audit.emit_audit_event instead: {offenders}"
    )


def test_bare_log_audit_event_is_unvalidated_by_design() -> None:
    """The low-level ``log_audit_event`` function is intentionally
    unvalidated (exactly like the pre-existing redaction/capping unit tests
    in test_settings_and_entrypoints.py, which call it directly and must
    stay unmodified) -- this is NOT a blessing of production code calling it
    directly; production callers are pinned by
    ``test_no_bare_log_audit_event_calls_outside_emit_audit_event`` above."""
    log_audit_event(
        AuditEvent(
            event_type="query_executed",
            status="ok",
            request_id="req_bare",
            route="query",
            # deliberately missing every other query_executed field
        ),
        _settings(),
    )


def test_emit_audit_event_from_interfaces_layer_is_validated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The mirror image: a real interfaces-layer builder routes through
    ``emit_audit_event``, which DOES validate. ``audit.log_query_executed``
    passes every one of query_executed's contract fields unconditionally by
    construction (see interfaces/audit.py) so a valid call can never itself
    violate the contract -- the deferred-gap tests below are what
    demonstrate a REAL violation being caught through this same path."""
    captured = _capture_checked_events(monkeypatch)
    audit.log_query_executed(
        _settings(),
        request_id="req",
        query=cast(
            Any,
            SimpleNamespace(
                query_id="mq",
                safety_classification="safe_metric_query",
                registry_checksum="r",
                metric_ids=["player.kd_ratio"],
            ),
        ),
        compiled=cast(Any, SimpleNamespace(metadata=SimpleNamespace(compiler_checksum="c"))),
        result=cast(
            Any, SimpleNamespace(sql_hash="h", query_engine_metadata=None, cache_metadata=None)
        ),
        started=time.perf_counter(),
        route="query",
        registry=cast(Any, SimpleNamespace(version="v")),
    )
    assert captured
    assert captured[-1].event_type == "query_executed"


# ---------------------------------------------------------------------------
# PRIMARY GUARD: an ANSWERED /ask (log_planner_result, real compile,
# sql_hash populated) must carry the SAME compiler_checksum /query's
# query_executed emits for the equivalent compiled query. This is the
# original bug report's exact runtime shape (an answered /ask emitted
# compiler_checksum=None while /query emitted a real value for the same
# input) -- the deferred-gap flip below is a secondary signal, this is the
# non-vacuous positive guard.
# ---------------------------------------------------------------------------


def test_answered_ask_compiler_checksum_equals_query_executed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Drive log_query_executed (the /query analog) and log_planner_result
    with status="answered" (the /ask analog, real compile + sql_hash
    populated) for the "equivalent compiled query", and assert both emitted
    events carry the SAME compiler_checksum -- the exact runtime shape the
    original bug report demonstrated (an answered /ask emitted
    compiler_checksum=None while /query emitted a real value for the same
    input). The /query fixture's compiled.metadata.compiler_checksum is set
    to the real COMPILER_SOURCE_CHECKSUM (not an arbitrary stand-in), since
    that is what compiler.py always produces in production -- so this is a
    literal cross-surface equality check, not two independent constants that
    happen to match. Proven non-vacuous: reverting interfaces/audit.py::
    log_planner_result's `compiler_checksum=COMPILER_SOURCE_CHECKSUM` kwarg
    makes this test fail naming `compiler_checksum` (verified manually
    against pre-fix source).
    """
    captured = _capture_checked_events(monkeypatch)

    audit.log_query_executed(
        _settings(),
        request_id="req_query",
        query=cast(
            Any,
            SimpleNamespace(
                query_id="mq",
                safety_classification="safe_metric_query",
                registry_checksum="r",
                metric_ids=["player.kd_ratio"],
            ),
        ),
        compiled=cast(
            Any,
            SimpleNamespace(metadata=SimpleNamespace(compiler_checksum=COMPILER_SOURCE_CHECKSUM)),
        ),
        result=cast(
            Any, SimpleNamespace(sql_hash="h", query_engine_metadata=None, cache_metadata=None)
        ),
        started=time.perf_counter(),
        route="query",
        registry=cast(Any, SimpleNamespace(version="v")),
    )
    query_event = captured[-1]
    assert query_event.event_type == "query_executed"

    answered_result = SimpleNamespace(
        status="answered",
        request_id="req_ask",
        metric_query=SimpleNamespace(
            query_id="mq", metric_ids=["player.kd_ratio"], registry_checksum="r"
        ),
        result=SimpleNamespace(sql_hash="h", query_engine_metadata=None, cache_metadata=None),
        refusal=None,
        clarification=None,
        error=None,
    )
    audit.log_planner_result(_settings(), answered_result, time.perf_counter(), route="ask")
    ask_event = captured[-1]
    assert ask_event.event_type == "answer_returned"

    assert ask_event.compiler_checksum is not None, (
        "answered /ask emitted compiler_checksum=None -- the exact missing-compiler-attribution bug "
        "(zero compiler attribution on the success path)."
    )
    assert ask_event.compiler_checksum == query_event.compiler_checksum, (
        f"answered /ask emitted compiler_checksum={ask_event.compiler_checksum!r}, "
        f"but /query's query_executed for the equivalent compiled query "
        f"emitted compiler_checksum={query_event.compiler_checksum!r} -- these "
        "must be equal (AC2)."
    )


# ---------------------------------------------------------------------------
# The compiler_checksum deferred gap is now CLOSED --
# log_planner_result/log_dashboard_design_result stamp COMPILER_SOURCE_
# CHECKSUM unconditionally. These two tests used to pin the gap (asserting
# "not in"); they now assert the fix's presence (asserting "in" AND equal to
# the live constant), so a future regression that drops the field back out
# is caught immediately.
# ---------------------------------------------------------------------------


def test_compiler_checksum_present_via_log_planner_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """COMPILER_SOURCE_CHECKSUM is a zero-cost, always-available
    process-wide constant that log_query_failure/log_query_refused/api.py's
    /ask concurrency-reject site all stamp even on a failure path;
    log_planner_result now does too, for every status (not just "answered"
    -- see log_planner_result's docstring in interfaces/audit.py for why stamping the same
    constant unconditionally is correct, not a shortcut).
    """
    captured = _capture_checked_events(monkeypatch)
    fake_result = SimpleNamespace(
        status="refused",
        request_id="req_planner",
        metric_query=None,
        result=None,
        refusal=SimpleNamespace(reason="unsafe"),
        clarification=None,
        error=None,
    )
    audit.log_planner_result(_settings(), fake_result, time.perf_counter(), route="ask")
    assert captured
    event = captured[-1]
    assert event.event_type == "request_refused"
    assert "compiler_checksum" in event.model_fields_set, (
        "compiler_checksum is missing from log_planner_result's emitted "
        "event -- the fix threading COMPILER_SOURCE_CHECKSUM into "
        "interfaces/audit.py::log_planner_result has regressed."
    )
    assert event.compiler_checksum == COMPILER_SOURCE_CHECKSUM, (
        f"log_planner_result emitted compiler_checksum={event.compiler_checksum!r}, "
        f"expected the live process-wide COMPILER_SOURCE_CHECKSUM="
        f"{COMPILER_SOURCE_CHECKSUM!r}."
    )


def test_compiler_checksum_present_via_log_dashboard_design_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same fix as above, the log_dashboard_design_result sibling."""
    captured = _capture_checked_events(monkeypatch)
    fake_result = SimpleNamespace(
        status="refused",
        request_id="req_dashboard",
        refusal=SimpleNamespace(reason="unsafe"),
        clarification=None,
        error=None,
        prompt_context=SimpleNamespace(registry_checksum="regchecksum"),
    )
    audit.log_dashboard_design_result(_settings(), fake_result, time.perf_counter())
    assert captured
    event = captured[-1]
    assert event.event_type == "request_refused"
    assert "compiler_checksum" in event.model_fields_set, (
        "compiler_checksum is missing from log_dashboard_design_result's "
        "emitted event -- the fix threading COMPILER_SOURCE_CHECKSUM "
        "into interfaces/audit.py::log_dashboard_design_result has "
        "regressed."
    )
    assert event.compiler_checksum == COMPILER_SOURCE_CHECKSUM, (
        f"log_dashboard_design_result emitted compiler_checksum="
        f"{event.compiler_checksum!r}, expected the live process-wide "
        f"COMPILER_SOURCE_CHECKSUM={COMPILER_SOURCE_CHECKSUM!r}."
    )


def test_deferred_gap_clarification_reason_via_mcp_suggest_clarification_still_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The local ``ClarificationRequest.reason`` value IS constructed
    and in scope immediately before mcp.py's suggest_clarification
    success-path ``log_audit_event`` call, but is never threaded into the
    AuditEvent. Drives the REAL end-to-end MCP tool call rather than
    duck-typing, since the success path is inline in mcp.py, not a
    standalone builder.
    """
    pytest.importorskip("mcp.server.fastmcp")
    from cs2_analytics_agent.interfaces.mcp import create_mcp_server

    captured = _capture_checked_events(monkeypatch)
    server = create_mcp_server(_mcp_settings(), executor=_NullExecutor())
    payload = _call_mcp_tool(
        server, "suggest_clarification", {"request": {"question": "opening success rate"}}
    )
    assert payload["status"] == "clarification_requested"
    clarification_events = [e for e in captured if e.event_type == "clarification_requested"]
    assert clarification_events
    event = clarification_events[-1]
    assert "clarification_reason" not in event.model_fields_set, (
        "clarification_reason is now being passed by mcp.suggest_clarification's "
        "success path -- the deferred_gap exemption for "
        "('clarification_requested', 'mcp/suggest_clarification') in "
        "logging_config._EVENT_FIELD_EXEMPTIONS is STALE and must be removed "
        "in this commit."
    )


# ---------------------------------------------------------------------------
# Previously-unexercised fall-through
# statuses -- PlannerRunResult.status/DashboardDesignRunResult.status values
# NOT present in PLANNER_RESULT_STATUS_EVENTS/DASHBOARD_RESULT_STATUS_EVENTS
# (e.g. "provider_failed"/"execution_failed"/"validation_failed") reach the
# DEFAULT_*_EVENT fallback -> event_type="query_failed" -- a REAL,
# reachable-in-production (event_type, route) pair the suite never drove
# before this fix, on which the manifest was simply wrong (missing the
# exemption entries added alongside these tests).
# ---------------------------------------------------------------------------


def test_query_failed_fallback_via_log_planner_result_cli_ask(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """cli ask hitting ANY LLM/engine failure (provider_failed/
    execution_failed/validation_failed) falls through
    PLANNER_RESULT_STATUS_EVENTS to query_failed at route='cli/ask' -- a
    common, real error path. Must not raise."""
    captured = _capture_checked_events(monkeypatch)
    fake_result = SimpleNamespace(
        status="provider_failed",
        request_id="req_cli_fallback",
        metric_query=None,
        result=None,
        refusal=None,
        clarification=None,
        error=None,
    )
    audit.log_planner_result(_settings(), fake_result, time.perf_counter(), route="cli/ask")
    assert captured
    event = captured[-1]
    assert event.event_type == "query_failed"
    assert event.route == "cli/ask"


def test_query_failed_fallback_via_log_dashboard_design_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """/dashboards/design hitting a provider failure falls through
    DASHBOARD_RESULT_STATUS_EVENTS to query_failed at
    route='dashboards/design'. Must not raise."""
    captured = _capture_checked_events(monkeypatch)
    fake_result = SimpleNamespace(
        status="provider_failed",
        request_id="req_dashboard_fallback",
        refusal=None,
        clarification=None,
        error=None,
        prompt_context=SimpleNamespace(registry_checksum="regchecksum"),
    )
    audit.log_dashboard_design_result(_settings(), fake_result, time.perf_counter())
    assert captured
    event = captured[-1]
    assert event.event_type == "query_failed"
    assert event.route == "dashboards/design"


# ---------------------------------------------------------------------------
# Exemption minimality. An UNDER-broad
# exemption is already self-detecting -- driving a site whose real gap isn't
# fully covered by its exemption raises immediately via
# check_audit_event_contract (every test above is proof of that). An
# OVER-broad exemption (declaring MORE fields excused than a real site
# actually needs) is NOT self-detecting: nothing currently fails if an
# exempted field is genuinely always present. That is the same defect class
# as an under-broad exemption, one level down -- it would silently absorb a
# future regression that drops a field the REAL site always had, at exactly
# the field granularity this whole contract exists to protect.
# ---------------------------------------------------------------------------


def test_exemptions_are_minimal_at_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    """For every ``_EVENT_FIELD_EXEMPTIONS`` entry this test can drive, NONE
    of the exempted fields may actually be present in what gets emitted --
    if one is, the exemption is over-broad and must be narrowed.

    Honest note on HOW each site is driven: only the mcp.py inline
    site (``suggest_clarification``'s success path) is driven fully
    end-to-end through the real
    MCP tool-call machinery. The others call REAL production functions
    (``log_query_refused``/``log_query_failure``/``log_input_rejected``/
    ``log_planner_result``/``log_dashboard_design_result``/
    ``log_dashboard_preview`` -- the actual code that decides which fields
    to pass) but with ``cast(Any, SimpleNamespace(...))`` stand-ins in place
    of the real ``MetricQuery``/``PlannerRunResult``/
    ``DashboardDesignRunResult``/``WidgetPreviewResult`` inputs, since
    building fully-valid real instances of those models is out of proportion
    for this check. Coverage is asserted below, not hand-counted here:
    every non-union-blind
    ``_EVENT_FIELD_EXEMPTIONS`` key must be actually reached by a driven
    event, or the assertion fails naming the unreached key(s) -- a
    stale/rebound duck-typed input that quietly stops reaching a key can no
    longer hide behind an empty ``matching`` list. What a duck-typed input
    still cannot prove is that the STAND-IN's shape matches the real model
    closely enough to trigger every branch a real one could; the
    deferred-gap and fall-through tests above independently pin the specific
    branches that matter most.

    Partial-coverage caveat, consistent with the ``("query_failed", "ask")``
    entry's own documented union-blind limitation: that key's SECOND real
    emitter (api.py's inline ``/ask`` concurrency-limit-reached site) is not
    independently re-driven here (it requires saturating a real semaphore
    via the full HTTP app, out of proportion for this check) -- only
    ``log_planner_result``'s side of that union is verified minimal below.
    """
    captured = _capture_checked_events(monkeypatch)
    registry = cast(Any, SimpleNamespace(checksum="regchecksum", version="v1"))
    query = cast(
        Any,
        SimpleNamespace(
            query_id="mq",
            registry_checksum="regchecksum",
            metric_ids=["a"],
            safety_classification="safe_metric_query",
        ),
    )
    safety_error = cast(
        Any, SimpleNamespace(message_redacted="bad", safety_classification="unsafe")
    )

    # -- log_query_refused: request_refused @ "query" / "mcp/run_metric_query" --
    for route in ("query", "mcp/run_metric_query"):
        audit.log_query_refused(
            _settings(),
            request_id=f"req_refused_{route}",
            query=query,
            safety_error=safety_error,
            started=time.perf_counter(),
            route=route,
            registry=registry,
        )

    # -- log_query_failure: query_failed @ "query" / "mcp/run_metric_query" --
    for route in ("query", "mcp/run_metric_query"):
        audit.log_query_failure(
            _settings(),
            request_id=f"req_failed_{route}",
            query=query,
            started=time.perf_counter(),
            route=route,
            registry=registry,
            reason="bad",
        )

    # -- log_input_rejected: input_rejected @ "dashboards/design" / "mcp/suggest_clarification" --
    for route in ("dashboards/design", "mcp/suggest_clarification"):
        audit.log_input_rejected(
            _settings(),
            request_id=f"req_rejected_{route}",
            started=time.perf_counter(),
            route=route,
            registry=registry,
            hostile_input_reason="x",
        )

    # -- log_planner_result: request_refused/query_failed @ "ask" / "cli/ask" --
    refused_result = cast(
        Any,
        SimpleNamespace(
            status="refused",
            request_id="req_planner_refused",
            metric_query=None,
            result=None,
            refusal=SimpleNamespace(reason="x"),
            clarification=None,
            error=None,
        ),
    )
    failed_result = cast(
        Any,
        SimpleNamespace(
            status="provider_failed",
            request_id="req_planner_failed",
            metric_query=None,
            result=None,
            refusal=None,
            clarification=None,
            error=None,
        ),
    )
    for route in ("ask", "cli/ask"):
        audit.log_planner_result(_settings(), refused_result, time.perf_counter(), route=route)
        audit.log_planner_result(_settings(), failed_result, time.perf_counter(), route=route)

    # -- log_dashboard_design_result: request_refused/query_failed/
    # clarification_requested @ "dashboards/design" --
    for status in ("refused", "provider_failed", "clarification_requested"):
        dd_result = cast(
            Any,
            SimpleNamespace(
                status=status,
                request_id=f"req_dd_{status}",
                refusal=SimpleNamespace(reason="x") if status == "refused" else None,
                clarification=(
                    SimpleNamespace(reason="x") if status == "clarification_requested" else None
                ),
                error=None,
                prompt_context=SimpleNamespace(registry_checksum="regchecksum"),
            ),
        )
        audit.log_dashboard_design_result(_settings(), dd_result, time.perf_counter())

    # -- log_dashboard_preview: dashboard_widget_executed @ "dashboards/preview" --
    # (both branches driven by ONE call, matching the real code's per-widget loop)
    narrative_widget = cast(
        Any,
        SimpleNamespace(
            widget_id="w1",
            widget_kind="narrative",
            status=SimpleNamespace(value="ok"),
            sql_hash=None,
            query_engine_metadata=None,
            elapsed_ms=1,
            safety_classification=None,
            metric_provenance=None,
        ),
    )
    data_widget = cast(
        Any,
        SimpleNamespace(
            widget_id="w2",
            widget_kind="data",
            status=SimpleNamespace(value="ok"),
            sql_hash="h",
            query_engine_metadata=None,
            elapsed_ms=1,
            safety_classification=None,
            metric_provenance=SimpleNamespace(registry_checksum="regchecksum", metric_ids=["a"]),
        ),
    )
    preview_result = cast(
        Any,
        SimpleNamespace(
            status="ok",
            registry_checksum="regchecksum",
            safety_classification=None,
            widget_results=[narrative_widget, data_widget],
        ),
    )
    audit.log_dashboard_preview(
        _settings(), preview_result, time.perf_counter(), request_id="req_preview"
    )

    # -- mcp.py inline site: clarification_requested @
    # "mcp/suggest_clarification" --
    pytest.importorskip("mcp.server.fastmcp")
    from cs2_analytics_agent.interfaces.mcp import create_mcp_server

    server = create_mcp_server(_mcp_settings(), executor=_NullExecutor())
    _call_mcp_tool(
        server, "suggest_clarification", {"request": {"question": "opening success rate"}}
    )

    # The two DOCUMENTED union-blind keys (MOD-1 / MOD-A, see logging_config.py)
    # are exempt from this specific check by construction: their exemption is
    # the UNION of two heterogeneous emitters' gaps, so by design one emitter
    # genuinely DOES pass fields the OTHER doesn't -- driving either single
    # emitter alone will always show some exempted fields "present" on that
    # one side. That asymmetry is the documented, accepted limitation itself,
    # not a new over-broad exemption; presence-based minimality only applies
    # cleanly to single-emitter keys.
    known_union_blind_keys = {
        ("query_failed", "ask"),
        ("dashboard_widget_executed", "dashboards/preview"),
    }

    checked = {k for k in _EVENT_FIELD_EXEMPTIONS if k not in known_union_blind_keys}

    failures: list[str] = []
    for event_type, route in checked:
        exempt = _EVENT_FIELD_EXEMPTIONS[(event_type, route)]
        matching = [e for e in captured if e.event_type == event_type and e.route == route]
        for event in matching:
            overbroad = exempt & event.model_fields_set
            if overbroad:
                failures.append(
                    f"({event_type!r}, {route!r}): exempted field(s) {sorted(overbroad)} ARE "
                    "present in a real driven event -- over-broad exemption, narrow it"
                )
    assert not failures, "\n".join(failures)

    # The loop above degrades vacuously if a
    # checked key is simply never reached (an empty `matching` list produces
    # no failures at all) -- proven exploitable: rebinding log_query_refused
    # to bypass emit_audit_event and drop metric_ids= made
    # ("request_refused", "query") / ("request_refused", "mcp/run_metric_query")
    # silently vanish from `captured` while this test still PASSED. Assert
    # every checked key was actually driven, naming any that weren't.
    reached = {(e.event_type, e.route) for e in captured} & checked
    assert reached == checked, f"exemption key(s) never driven: {sorted(checked - reached)}"
