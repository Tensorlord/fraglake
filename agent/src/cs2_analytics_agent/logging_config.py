"""Structured logging helpers for operational audit events."""

from __future__ import annotations

import hashlib
import importlib
import json
import logging
import os
import re
import subprocess
import sys
import threading
from collections.abc import Set as AbstractSet
from functools import cache
from logging.handlers import RotatingFileHandler
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, NamedTuple

from pydantic import BaseModel, ConfigDict, Field

from cs2_analytics_agent.settings import ObservabilitySettings
from cs2_metric_compiler.compiler_fingerprint import COMPILER_VERSION
from cs2_metric_contracts.contracts import CacheStatus, QueryEngineMetadata, SafetyClassification

_DEFAULT_MESSAGE_CAP: int = 512
# ---------------------------------------------------------------------------
# Explicit decision on the settings-free caps in this module
# ---------------------------------------------------------------------------
# `cap_message_text` (below) and `redact_health_diagnostic` are deliberately
# SETTINGS-FREE. Both are called from module-level, side-effect-free error
# -response constructors (interfaces/responses.py's unsafe_request_error(),
# unsupported_request_error(), clarification_required_error(), etc., and
# query_engine.py's check_health() diagnostic builder) that run BEFORE any
# request-scoped Settings object is guaranteed to be in scope, and that are
# exercised directly by unit tests without constructing a full Settings tree.
# Threading ObservabilitySettings into them would coincidentally make these
# error-response caps track ObservabilitySettings.audit_free_text_max_len /
# health_diagnostic_max_len (the AUDIT-LOG caps) even though the two caps
# govern different concerns: error-response payload size vs. audit-log free
# -text size. That coupling is NOT wanted -- an operator raising the audit cap
# should not silently also raise (or lower) the client-facing error-message
# cap, and vice versa.
#
# Decision: leave these two caps as their own hardcoded, settings-free
# constants (512 / 256 respectively). The numeric overlap with
# ObservabilitySettings.audit_free_text_max_len (default 512) and
# health_diagnostic_max_len (default 256) is coincidental-by-design (same
# sensible default chosen independently for each concern), not a shared
# source of truth. If a real need to make error-response caps configurable
# emerges, add a DEDICATED settings field for that purpose rather than
# reusing the audit-log fields.
# ---------------------------------------------------------------------------


def cap_message_text(text: str, *, max_len: int = _DEFAULT_MESSAGE_CAP) -> str:
    """Truncate a free-text message to ``max_len`` characters.

    Use this in error-response helpers to ensure user/provider-derived text
    cannot produce unbounded payloads.  This is the stateless, settings-free
    variant of :func:`redact_free_text` — it only enforces length, not
    sensitive-key redaction.  Callers that have access to
    :class:`~cs2_analytics_agent.settings.ObservabilitySettings` should prefer
    :func:`redact_free_text` which also applies configured sensitive-key patterns.

    Intentionally settings-free (see module-level note above) -- do not thread
    ``ObservabilitySettings`` into this function.
    """
    if len(text) <= max_len:
        return text
    return text[:max_len] + "…"


_IDENTIFIER_RE = re.compile(r"\A[A-Za-z0-9_.:-]{1,128}\Z")
_INVALID_IDENTIFIER = "[invalid-identifier]"


def sanitize_identifier(value: str | None) -> str | None:
    """Emit an opaque identifier only if it is structurally an identifier.

    Audit records carry caller-supplied ids (``MetricQuery.query_id`` on the
    ``/query`` surface), on paths that run *before* registry validation. Those
    values are untrusted request data, so they are checked against a conservative
    ALLOWLIST and replaced wholesale on any mismatch.

    Allowlist rather than :func:`redact_free_text`'s sensitive-key blocklist
    because the blocklist demonstrably under-redacts here: its
    ``\\b{key}\\b[=:\\s]*\\S+`` pattern consumes the key plus a single token, so
    ``"authorization: Bearer <token>"`` is reduced to ``"[redacted] <token>"`` --
    the secret survives.

    WHAT THIS DOES AND DOES NOT STOP -- an earlier version of this docstring
    claimed an allowlist "has no such failure mode", which is FALSE. It has a
    different one, and the distinction matters:

    * STOPPED: log injection (newline, carriage return, ANSI escape, NUL,
      U+2028/U+2029), JSON/structure breakout, oversize payloads, and any
      secret carrying a separator outside the charset -- e.g.
      ``"authorization: Bearer <token>"`` is rejected whole, which is exactly
      the shape the blocklist leaked.
    * NOT STOPPED: a secret whose own charset is a SUBSET of the identifier
      charset. base64url plus ``.``/``-``/``_``/``:`` covers JWTs, GitHub PATs
      (``ghp_...``), Stripe keys (``sk_live_...``) and Slack tokens
      (``xoxb-...``); those pass through verbatim if <= 128 chars.

    The residual is accepted rather than closed: the value is the caller's own
    ``query_id`` on an authenticated request, so a token placed there is
    self-inflicted, it is bounded to 128 chars, and it cannot corrupt the log
    structure. Closing it would require entropy heuristics on an opaque
    identifier, which would reject legitimate ids. Do not restate this function
    as making audit records secret-free.

    The charset admits every id format in real use -- generated ``mq_<hex>``,
    Trino-style ``20260522_093749_00009_uyzig``, and hand-written
    ``query-smoke-1`` / ``tq_W23`` -- so no legitimate caller is affected. Note
    it is NOT wide enough for ``metric_ids``, which legitimately contain ``/``
    and spaces (``k/d``, ``Combat Rating``); those need their own wider
    allowlist, not this one.

    Returns ``None`` for ``None`` (an absent id is not an invalid one).
    """
    if value is None:
        return None
    return value if _IDENTIFIER_RE.match(value) else _INVALID_IDENTIFIER


# A SIBLING of sanitize_identifier above, not a reuse of it.
# sanitize_identifier's charset (`[A-Za-z0-9_.:-]`) cannot be reused for
# metric ids: legitimate ids contain `/` and spaces (`k/d`, `k/d/a`,
# `Combat Rating`, `opening success rate` -- all resolvable today via the
# synonym index), which sanitize_identifier's ALLOWLIST rejects outright.
# This allowlist is therefore wider (adds space and `/`, drops `:`) but the
# same defence: metric_ids is caller-supplied MetricQuery/DashboardDataQuery
# data logged on paths that run before registry validation, so it must NOT
# be routed through redact_free_text's sensitive-key BLOCKLIST -- that
# pattern (`\b{key}\b[=:\s]*\S+`) consumes the key plus exactly ONE token,
# so "authorization: Bearer <token>" survives as "[redacted] <token>" (the
# defect fixed earlier). An id containing a `:` (like that shape) falls
# outside this charset and is replaced WHOLESALE instead.
_METRIC_ID_RE = re.compile(r"\A[A-Za-z0-9_. /-]{1,128}\Z")
_INVALID_METRIC_ID = "[invalid-metric-id]"


def sanitize_metric_ids(metric_ids: list[str] | None) -> list[str] | None:
    """Sanitize each metric id individually for audit-event emission.

    Returns ``None`` for ``None`` (no query was in scope). Each id is checked
    against a conservative ALLOWLIST and replaced wholesale on any mismatch
    -- emitted as a LIST (never joined into one string): joining would cost
    per-id queryability, turning a blast-radius lookup into a
    ``LIKE '%player.kd_ratio%'`` scan that false-positives on any id sharing
    that prefix.
    """
    if metric_ids is None:
        return None
    return [
        metric_id if _METRIC_ID_RE.match(metric_id) else _INVALID_METRIC_ID
        for metric_id in metric_ids
    ]


_BUILD_SHA_ENV_VAR = "CS2_AGENT_BUILD_SHA"
_UNKNOWN_BUILD_SHA = "unknown"


def _resolve_stamped_build_sha() -> str | None:
    """Return the commit sha stamped into the wheel's ``_build_info.py``.

    The stamp is generated at build time by
    ``scripts/release/generate_release.py --write`` (CI publish job,
    Dockerfile.agent builder stage) and ships INSIDE the wheel, so it is the
    one source that cannot lie about which commit the installed code came
    from. The file is gitignored, so a bare source checkout has no stamp;
    that -- and any unreadable or placeholder stamp -- returns None so the
    caller falls through to the next resolution step.
    """
    try:
        stamp = importlib.import_module("cs2_analytics_agent._build_info")
    except ImportError:
        return None
    stamped = getattr(stamp, "__build_sha__", None)
    if isinstance(stamped, str) and stamped and stamped != _UNKNOWN_BUILD_SHA:
        return stamped
    return None


# Intentional process-global memo: build identity is immutable for the life
# of the process, so `@cache` on this zero-arg function is a deliberate
# lazy-load-then-cache, not accidental global state.
@cache
def resolve_build_sha() -> str:
    """Best-effort resolver for the commit the running process was built from.

    Resolution order (first hit wins):

    1. ``CS2_AGENT_BUILD_SHA`` -- a build-stamp env var set at build/deploy
       time (CI or the image build). This is the intended source of truth in
       any real deployment.
    2. The ``cs2_analytics_agent._build_info`` stamp baked into the wheel at
       build time -- present in every released wheel, absent in
       a bare source checkout.
    3. ``git rev-parse HEAD`` at runtime -- a dev/local fallback when no
       build stamp was baked in.
    4. The ``"unknown"`` sentinel -- none of the above was available (e.g. a
       stripped runtime image with no wheel stamp, no ``.git``, and no env
       var).

    The full build-stamp mechanism (baking a stamp file into
    the deployed image at build time) is separate work. This is a narrow, dependency-free
    interim seam that work can supersede without touching any
    ``log_audit_event`` call site -- every caller reads through this one
    function, never the env var / subprocess directly.

    Cached for the process lifetime via ``functools.cache``: the running
    binary's build identity cannot change without a restart, so re-resolving
    on every audit event would be wasted subprocess/env work. Tests that
    need to exercise a different branch should call
    ``resolve_build_sha.cache_clear()`` after adjusting the environment.
    """
    env_value = os.environ.get(_BUILD_SHA_ENV_VAR)
    if env_value:
        return env_value
    stamped = _resolve_stamped_build_sha()
    if stamped is not None:
        return stamped
    try:
        completed = subprocess.run(  # fixed argv, no shell, no user input
            ["git", "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=2,
            check=True,
            # Run from this module's own directory, not the process cwd,
            # so resolution works regardless of where the server/CLI was
            # launched from.
            cwd=Path(__file__).resolve().parent,
        )
    except (OSError, subprocess.SubprocessError):
        return _UNKNOWN_BUILD_SHA
    resolved = completed.stdout.strip()
    return resolved or _UNKNOWN_BUILD_SHA


# Provenance for a resolved app version. A binary present/absent
# flag cannot distinguish a real release from an ahead/dirty build -- the
# epic's highest-severity silent failure mode -- so this is modeled as three
# distinct states rather than a bool:
#   released -- `_build_info.py` stamp present AND the version is a bare
#               `x.y.z`.
#   dev      -- `_build_info.py` stamp present BUT the version carries a
#               `.dev` segment and/or a local (`+...`) segment (unreachable
#               under the generator, which always emits a bare
#               `x.y.z`; kept as the defensive non-released bucket).
#   unknown  -- no `_build_info.py` stamp at all: a plain source checkout, or
#               CI's source-tree test run with no build step.
AppVersionProvenance = Literal["released", "dev", "unknown"]

_UNKNOWN_APP_VERSION = "unknown"
# A bare PEP 440 release segment with no `.dev`/local part, e.g. "1.2.3".
# `git describe`-derived dev/dirty versions always carry a `.devN` and/or a
# `+g<sha>`/`+dirty` local segment, so this pattern can never match them --
# see the `test_resolve_app_version_negative_control_*` tests.
_RELEASED_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")


class AppVersion(NamedTuple):
    """The running process's own resolved semantic version, with provenance."""

    version: str
    provenance: AppVersionProvenance


# Intentional process-global memo, mirroring `resolve_build_sha` above: the
# running binary's own version cannot change without a restart, so this is a
# deliberate lazy-load-then-cache, never called at import time.
@cache
def resolve_app_version() -> AppVersion:
    """Best-effort resolver for the running process's own app version.

    Reads the ``cs2_analytics_agent._build_info`` stamp module
    (``__version__``), generated at build time by
    ``scripts/release/generate_release.py --write`` (CI publish
    job, Dockerfile.agent builder stage) and shipped inside the wheel. The
    stamp is gitignored, so a plain source checkout -- or CI's source-tree
    unit-test run (``agent-ci.yml``), which never runs the build step -- has
    no stamp; this resolver treats that as data, not an error.

    (Merge note: this resolver originally read the hatch-vcs-
    generated ``cs2_analytics_agent._version`` module. A later change
    replaced hatch-vcs with the four-distribution static-version scheme and
    turned ``_version.py`` into a COMMITTED hand-maintained ``VERSION_BASE``
    module with no ``__version__`` attribute; the ``_build_info.py`` stamp is
    the direct successor of the hatch-vcs stamp -- same "baked at build time,
    absent in a source checkout" shape -- so the resolver was re-pointed at
    it, mirroring ``resolve_build_sha``'s stamp step above.)

    Deliberately does NOT consult `importlib.metadata` as a "released"
    source, even as a fallback: a stale `cs2_analytics_agent` dist-info can
    exist in site-packages (e.g. from an old `pip install .`) independent of
    whatever commit is actually checked out, so it would happily return a
    plausible but FAKE released version for an ahead/dirty tree. The only
    trustworthy source is the version the build pipeline itself baked into
    this specific build.

    Cached for the process lifetime via `functools.cache`, exactly like
    `resolve_build_sha`. Tests that need to exercise a different branch
    should call `resolve_app_version.cache_clear()` after adjusting
    `sys.modules`/the environment.
    """
    try:
        # importlib form (mirroring `_resolve_stamped_build_sha` above) so a
        # genuinely-absent `_build_info.py` is a plain ImportError and mypy
        # never sees a static import of a gitignored module.
        _build_info = importlib.import_module("cs2_analytics_agent._build_info")
    except ImportError:
        return AppVersion(_UNKNOWN_APP_VERSION, "unknown")

    stamped = getattr(_build_info, "__version__", None)
    if not isinstance(stamped, str) or not stamped:
        return AppVersion(_UNKNOWN_APP_VERSION, "unknown")
    if _RELEASED_VERSION_RE.match(stamped):
        return AppVersion(stamped, "released")
    return AppVersion(stamped, "dev")


def enforce_release_boot_guard(app_version: AppVersion, *, enabled: bool) -> None:
    """Optionally refuse to proceed unless `app_version.provenance == "released"`.

    Gated by `ObservabilitySettings.require_released_app_version` (DEFAULT
    OFF -- see that field's docstring for why). This task plumbs
    the flag and this guard function only; it deliberately is not called
    from any real startup path yet (`interfaces/api.py`'s `create_app`,
    `interfaces/cli.py`, ...) to avoid bricking CI (which always builds past
    the tag, provenance "dev") or a plain dev checkout (provenance
    "unknown") before real deploy-time gating exists to actually benefit
    from it.
    """
    if not enabled:
        return
    if app_version.provenance != "released":
        raise RuntimeError(
            "Refusing to start: CS2_AGENT_OBSERVABILITY__REQUIRE_RELEASED_APP_VERSION "
            f"is set but the running build's app version is {app_version.version!r} "
            f"with provenance {app_version.provenance!r}, not 'released'."
        )


def redact_free_text(
    text: str | None,
    settings: ObservabilitySettings,
    *,
    max_len: int | None = None,
) -> str | None:
    """Redact sensitive patterns from a free-text string and cap its length.

    Applies the configured ``sensitive_key_patterns`` as case-insensitive word
    boundary checks against the text.  Any text that appears to contain a
    sensitive value (pattern followed by optional punctuation and a value) is
    replaced with ``[redacted]``.  The result is then truncated to ``max_len``
    (defaulting to ``settings.audit_free_text_max_len``) to prevent excessive
    payload sizes.

    Returns ``None`` if ``text`` is ``None``.

    Note on regex precision: the pattern ``\\b{key}\\b[=:\\s]*\\S+`` intentionally
    redacts both separator-delimited forms (``api_key=value``) and space-separated
    forms (``bearer eyJtoken``, ``token <value>``).  This may over-redact benign
    prose such as "secret is safe", but that is acceptable fail-safe behaviour —
    under-redaction is never acceptable.
    """
    if text is None:
        return None
    effective_max = max_len if max_len is not None else settings.audit_free_text_max_len
    redacted = text
    for pattern in settings.sensitive_key_patterns:
        # Match: the sensitive key word, optional separators (=, :, space), then a value token.
        # Replace the entire matched span with [redacted].
        # The [=:\s]* intentionally covers space-separated secrets (e.g. "bearer <token>")
        # as well as key=value and key:value forms.  Over-redaction of benign prose is
        # acceptable; under-redaction of real secrets is not.
        escaped = re.escape(pattern)
        redacted = re.sub(
            rf"(?i)\b{escaped}\b[=:\s]*\S+",
            "[redacted]",
            redacted,
        )
    return cap_message_text(redacted, max_len=effective_max)


def redact_health_diagnostic(
    exc: BaseException,
    *,
    label: str,
    max_len: int = 256,
) -> str:
    """Build a redacted health-check failure message for the ``failures`` list.

    Never includes ``str(exc)`` directly.  Instead, emits only the safe
    ``label``, the exception class name, and a short hash of the raw exception
    text so operators can correlate failures without leaking secrets or paths.
    The result is truncated to ``max_len`` characters.

    Intentionally settings-free (see the module-level note above
    ``cap_message_text``) -- callers that DO have access to
    ``ObservabilitySettings`` (e.g. ``query_engine.create_query_engine_executor``)
    pass ``health_diagnostic_max_len`` explicitly as ``max_len`` rather than this
    function reaching into settings itself; the 256 default here is a
    backward-compatible fallback only, not a settings-coupled value.
    """
    cause_class = type(exc).__name__
    raw_hash = hashlib.sha256(str(exc).encode("utf-8")).hexdigest()[:16]
    message = f"{label}: cause_class={cause_class} exc_hash={raw_hash}"
    if len(message) > max_len:
        message = message[:max_len] + "…"
    return message


def configure_logging(settings: ObservabilitySettings) -> None:
    audit_logger = logging.getLogger(_AUDIT_LOGGER_NAME)
    _remove_managed_handlers(audit_logger, _AUDIT_HANDLER_MARKER)
    audit_logger.setLevel(settings.log_level)
    audit_logger.propagate = False

    # Give the contract-diagnostic logger its own managed
    # handler too, in EVERY sink mode -- including "disabled". See
    # _build_audit_contract_handler's docstring for the per-sink-mode
    # destination choice. propagate=False (round-2 review MINOR-1): an
    # attached handler alone stops logging.lastResort (found_handler > 0),
    # but does NOT stop propagation to a handler some OTHER code attached at
    # root (e.g. logging.basicConfig(), a third-party library, or an
    # embedding application) -- that handler would still receive and print
    # this WARNING, reopening the leak AC1/AC2 exist to close. Mirrors the
    # sibling audit_logger's propagate=False immediately above, for the same
    # reason: this logger's own handler is the sole intended destination.
    contract_logger = logging.getLogger(_AUDIT_CONTRACT_LOGGER_NAME)
    _remove_managed_handlers(contract_logger, _AUDIT_CONTRACT_HANDLER_MARKER)
    contract_logger.setLevel(settings.log_level)
    contract_logger.propagate = False
    contract_logger.addHandler(_build_audit_contract_handler(settings))

    root = logging.getLogger()
    root.setLevel(settings.log_level)
    if settings.audit_sink == "disabled":
        return

    audit_logger.addHandler(_build_audit_handler(settings))


def _build_audit_handler(settings: ObservabilitySettings) -> logging.Handler:
    handler: logging.Handler
    if settings.audit_sink == "file":
        settings.log_dir.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(
            settings.log_dir / "agent-audit.log",
            maxBytes=settings.log_max_file_mb * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
        )
    else:
        # An argument-less StreamHandler() defaults to sys.stderr,
        # not sys.stdout, despite this branch existing for
        # audit_sink="stdout" -- a real, previously-shipped bug (8.5KB of
        # genuine audit records observed landing on stderr during an
        # end-to-end drive with audit_sink="stdout"). Pass sys.stdout
        # explicitly so this handler targets the stream its sink name
        # actually says -- matching _build_audit_contract_handler's sibling
        # handler below, which already did this correctly.
        handler = logging.StreamHandler(sys.stdout)
    if settings.structured_log_format == "json":
        handler.setFormatter(JsonLogFormatter())
    else:
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
        )
    handler.setLevel(settings.log_level)
    setattr(handler, _AUDIT_HANDLER_MARKER, True)
    return handler


def _build_audit_contract_handler(settings: ObservabilitySettings) -> logging.Handler:
    """Own, explicit destination for the audit-contract diagnostic logger --
    NEVER the real audit sink (see the non-goal
    documented on :data:`_AUDIT_CONTRACT_LOGGER_NAME` above; a
    contract-violation diagnostic is not an audit record).

    - ``audit_sink="disabled"``: a :class:`logging.NullHandler` -- the
      operator opted out of ALL audit-related output, so every contract
      diagnostic is discarded unconditionally (AC2: "not emitted anywhere",
      not merely "not on stderr").
    - ``audit_sink="file"``: a dedicated file, SEPARATE from
      ``agent-audit.log``, in the same ``log_dir``.
    - ``audit_sink="stdout"`` (production default): an explicit
      ``StreamHandler`` pointed at ``sys.stdout``. Historically this
      differed from :func:`_build_audit_handler`'s bare ``StreamHandler()``
      for this mode, which silently targeted ``sys.stderr`` instead (a
      pre-existing bug for REAL audit records, since fixed --
      :func:`_build_audit_handler` now also passes ``sys.stdout``
      explicitly, so the two handlers agree). AC1 requires this never be
      stderr, in ANY sink mode.

    Attaching ANY handler here -- even the disabled mode's NullHandler --
    is what stops Python's undocumented last-ditch fallback
    (``logging.lastResort``, a handler that writes to whatever
    ``sys.stderr`` currently is) from firing: it only fires when a record
    reaches a logger with ZERO handlers found anywhere along its
    propagation chain. That alone is NOT sufficient, though: a handler
    attached at ROOT by some OTHER code (``logging.basicConfig()``, a
    third-party library, an embedding application) still receives this
    record via propagation regardless of whether THIS logger has its own
    handler -- reproduced in round-2 review: ``logging.basicConfig()`` then
    ``configure_logging(audit_sink="disabled")`` still printed the full
    WARNING to stderr. :func:`configure_logging` therefore ALSO sets
    ``contract_logger.propagate = False`` (mirroring the sibling audit
    logger), so this handler is the sole destination regardless of what
    else the hosting process has configured at root. Tests that need to
    observe this logger's records must attach their own handler (e.g.
    ``caplog.handler``) directly to it -- pytest's ``caplog`` fixture only
    ever attaches at the ROOT logger, so relying on propagation no longer
    works once ``propagate`` is ``False``; see
    ``_capture_contract_logger`` in
    ``tests/test_audit_cross_surface_key_set.py``.
    """
    handler: logging.Handler
    if settings.audit_sink == "disabled":
        handler = logging.NullHandler()
        setattr(handler, _AUDIT_CONTRACT_HANDLER_MARKER, True)
        return handler
    if settings.audit_sink == "file":
        settings.log_dir.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(
            settings.log_dir / "agent-audit-contract.log",
            maxBytes=settings.log_max_file_mb * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
        )
    else:
        handler = logging.StreamHandler(sys.stdout)
    if settings.structured_log_format == "json":
        handler.setFormatter(JsonLogFormatter())
    else:
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
        )
    handler.setLevel(settings.log_level)
    setattr(handler, _AUDIT_CONTRACT_HANDLER_MARKER, True)
    return handler


def _remove_managed_handlers(logger: logging.Logger, marker: str) -> None:
    for handler in list(logger.handlers):
        if getattr(handler, marker, False):
            logger.removeHandler(handler)
            handler.close()


class JsonLogFormatter(logging.Formatter):
    """JSON formatter that preserves audit ``extra`` fields."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "created": record.created,
        }
        for key, value in record.__dict__.items():
            if key.startswith("_") or key in _STANDARD_LOG_RECORD_KEYS:
                continue
            payload[key] = value
        return json.dumps(payload, sort_keys=True, default=str)


class AuditEvent(BaseModel):
    """Immutable DATA envelope for one audit event.

    Holds only the event's DATA fields -- never sink/redaction settings (see
    :func:`log_audit_event`'s docstring for why ``ObservabilitySettings`` is
    always a SEPARATE, explicitly-injected argument rather than a field on
    this model or something resolved internally).

    ``registry_checksum``/``metric_ids`` are omitted (``None``)
    rather than defaulted to a fallback value by this model -- callers decide
    whether a fallback (the live registry's own checksum, no metric_ids)
    applies to their category; see ``interfaces.audit.query_attribution``.
    ``registry_version`` has no such ambiguity (it is not query-scoped) and
    callers always resolve it themselves. ``build_sha`` is NOT a field here:
    it is a process-wide constant, resolved once via :func:`resolve_build_sha`
    and attached to every event unconditionally by :func:`log_audit_event`.
    """

    model_config = ConfigDict(frozen=True)

    event_type: str
    status: str
    request_id: str
    route: str
    metric_query_id: str | None = None
    sql_hash: str | None = None
    compiler_checksum: str | None = None
    query_engine_metadata: QueryEngineMetadata | None = None
    refusal_reason: str | None = None
    clarification_reason: str | None = None
    timing_ms: int | None = None
    cache_status: CacheStatus | str | None = None
    safety_classification: SafetyClassification | str | None = None
    registry_checksum: str | None = None
    registry_version: str | None = None
    metric_ids: list[str] | None = None
    # Replaces the pre-refactor **extra_free_text kwargs. Each value is
    # emitted as a TOP-LEVEL record key (via redact_free_text), NOT nested
    # under an "extra" key -- see log_audit_event.
    extra: dict[str, str | None] = Field(default_factory=dict)


class AuditContractViolationError(AssertionError):
    """Raised (strict/test mode only -- never on the production path) when an
    emitted :class:`AuditEvent`'s explicit field set doesn't match its
    registered per-``(event_type, route)`` contract. See
    :func:`check_audit_event_contract`.
    """


# ---------------------------------------------------------------------------
# Runtime audit-event key-set contract
# ---------------------------------------------------------------------------
#
# Prevents the F1 divergence class found by the refactor: cli's
# `_log_ask_result` silently omitted `cache_status` while api's
# `_log_planner_result` set it, for the SAME event_type. This is a RUNTIME
# check, not a source-level (AST) one -- three earlier rounds of this
# invariant were built as AST scanners over interfaces/*.py and each round
# found a NEW class of source shape the scanner didn't understand (a
# dispatch-map event_type, a mutated dispatch dict, a reassigned local, ...).
# The AST approach was enumerating dispatch *syntaxes* instead of closing the
# class. This version closes it structurally instead: pydantic's
# `BaseModel.model_fields_set` is EXACTLY "which fields this specific
# constructor call passed explicitly" -- regardless of how convoluted the
# code path that computed the values was -- so there is no dispatch shape
# left to enumerate. (A `record.__dict__`/JSON key-set check would NOT work
# here: every AuditEvent field defaults to None, so a JSON dump always has
# every key present whether or not the caller passed it -- exactly the gap
# that let cli's bug through. `model_fields_set` has no such blind spot.)
#
# _EVENT_FIELD_CONTRACTS is the single source of truth for every event_type's
# FULL expected field set. _EVENT_FIELD_EXEMPTIONS lists, per
# (event_type, route), which of those fields are legitimately absent for
# THAT route -- keyed on DATA (route is a field ON the record) rather than
# source position, so a refactor that moves code around never invalidates a
# pin, and adding a new surface that reuses an existing event_type/route
# combination is validated automatically with zero manifest changes.
#
# Two categories of exemption, both documented inline below:
# - genuinely inapplicable fields (e.g. a refusal never executes, so it can
#   never carry sql_hash/cache_status);
# - REAL, deferred gaps this task's byte-equivalence-only scope does not fix
#   (tracked separately) -- `clarification_reason`
#   never threaded through `mcp.suggest_clarification`'s success path.
#   `compiler_checksum` WAS such a gap but is resolved: see the note
#   below `compiler_checksum` in the three contracts that carry it.
_EVENT_FIELD_CONTRACTS: MappingProxyType[str, frozenset[str]] = MappingProxyType(
    {
        "answer_returned": frozenset(
            {
                "cache_status",
                "clarification_reason",
                # log_planner_result stamps
                # compiler_checksum=COMPILER_SOURCE_CHECKSUM unconditionally
                # for every PlannerRunResult.status branch, so it is now
                # genuinely REQUIRED (not "extra") for this event_type's one
                # emitter. Widening this entry is what removes the unbounded
                # "extra field" diagnostic at its source, in addition to the
                # general dedupe bound in check_audit_event_contract (AC3).
                "compiler_checksum",
                "event_type",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "refusal_reason",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "sql_hash",
                "status",
                "timing_ms",
            }
        ),
        "clarification_requested": frozenset(
            {
                "cache_status",
                "clarification_reason",
                # All three emitters of this event_type now stamp
                # compiler_checksum unconditionally -- log_planner_result's
                # clarification branch and log_dashboard_design_result's
                # clarification branch already did; mcp.py's
                # suggest_clarification success path was threaded through in
                # this same commit (interfaces/mcp.py) specifically so this
                # entry could be widened safely. Verified via
                # test_exemptions_are_minimal_at_runtime and the deferred-gap
                # test in test_audit_cross_surface_key_set.py.
                "compiler_checksum",
                "event_type",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "refusal_reason",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "sql_hash",
                "status",
                "timing_ms",
            }
        ),
        "dashboard_design_completed": frozenset(
            {
                "clarification_reason",
                # log_dashboard_design_result (this event_type's ONE
                # emitter) stamps compiler_checksum unconditionally for every
                # DashboardDesignRunResult.status branch it covers --
                # required, not "extra".
                "compiler_checksum",
                "event_type",
                "refusal_reason",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "status",
                "timing_ms",
            }
        ),
        "dashboard_preview_completed": frozenset(
            {
                "event_type",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "status",
                "timing_ms",
            }
        ),
        "dashboard_widget_executed": frozenset(
            {
                "compiler_checksum",
                "event_type",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "sql_hash",
                "status",
                "timing_ms",
            }
        ),
        "dashboard_widget_failed": frozenset(
            {
                "compiler_checksum",
                "event_type",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "sql_hash",
                "status",
                "timing_ms",
            }
        ),
        "eval_suite_executed": frozenset(
            {
                "event_type",
                "extra",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "status",
                "timing_ms",
            }
        ),
        "input_rejected": frozenset(
            {
                "cache_status",
                "clarification_reason",
                "event_type",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "refusal_reason",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "sql_hash",
                "status",
                "timing_ms",
            }
        ),
        "query_executed": frozenset(
            {
                "cache_status",
                "compiler_checksum",
                "event_type",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "sql_hash",
                "status",
                "timing_ms",
            }
        ),
        "query_failed": frozenset(
            {
                "cache_status",
                "clarification_reason",
                "compiler_checksum",
                "event_type",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "refusal_reason",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "sql_hash",
                "status",
                "timing_ms",
            }
        ),
        "request_refused": frozenset(
            {
                "cache_status",
                "clarification_reason",
                "compiler_checksum",
                "event_type",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "refusal_reason",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "safety_classification",
                "sql_hash",
                "status",
                "timing_ms",
            }
        ),
        "session_context_absent": frozenset(
            {
                "event_type",
                "extra",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "status",
            }
        ),
        "session_context_present": frozenset(
            {
                "event_type",
                "extra",
                "registry_checksum",
                "registry_version",
                "request_id",
                "route",
                "status",
            }
        ),
    }
)

#: Per-(event_type, route) exemptions: fields legitimately absent from THAT
#: route's emission of that event_type, relative to
#: _EVENT_FIELD_CONTRACTS[event_type]. Populated EMPIRICALLY: ran the full
#: suite with this dict empty, observed every
#: violation, and pinned exactly what's genuinely legitimate here -- never a
#: blanket/positional pin. Two categories, both explained inline:
#:
#: - structurally INAPPLICABLE fields (a refusal never executes so it never
#:   has sql_hash/cache_status; a tool with no MetricQuery in scope never has
#:   metric_ids/metric_query_id; ...), matching the Category (a)/(b)/(c)
#:   distinction documented throughout interfaces/audit.py;
#: - REAL, DEFERRED gaps not yet fixed: `clarification_reason` never threaded
#:   through `mcp.suggest_clarification`'s success path (a deliberate
#:   non-goal -- ClarificationRequest.reason is a hardcoded
#:   constant string there, so threading it has near-zero operational
#:   value). See tests/test_audit_cross_surface_key_set.py's
#:   `test_deferred_gap_*_still_missing` tests, which pin the CURRENT gap and
#:   go red the moment a fix lands, forcing the now-stale entry to be removed
#:   in that same commit.
#:
#:   The sibling `compiler_checksum` deferred gap is CLOSED:
#:   `log_planner_result`/`log_dashboard_design_result` now stamp
#:   `COMPILER_SOURCE_CHECKSUM` unconditionally (see interfaces/audit.py),
#:   so every exemption entry that used to carry `compiler_checksum` as its
#:   ONLY reason (`("request_refused", "ask")`, `("request_refused",
#:   "cli/ask")`, `("query_failed", "cli/ask")`) has been deleted outright,
#:   and `compiler_checksum` has been dropped from the mixed entries below
#:   that also carry genuinely-inapplicable fields (`("request_refused",
#:   "dashboards/design")`, `("query_failed", "dashboards/design")`,
#:   `("query_failed", "ask")` -- the last one is `known_union_blind_keys`
#:   in the test, so nothing there would have flagged it; removed
#:   deliberately anyway, since a stale exemption no guard catches is
#:   exactly the silent-rot class this manifest exists to prevent).
_EVENT_FIELD_EXEMPTIONS: MappingProxyType[tuple[str, str], frozenset[str]] = MappingProxyType(
    {
        # -- request_refused --
        # api.py /query + mcp.py run_metric_query (audit.log_query_refused,
        # Category (a)): a refusal never executes, so no result/cache/sql
        # ever exists; clarification_reason/extra belong to other outcomes.
        ("request_refused", "query"): frozenset(
            {"cache_status", "clarification_reason", "extra", "query_engine_metadata", "sql_hash"}
        ),
        ("request_refused", "mcp/run_metric_query"): frozenset(
            {"cache_status", "clarification_reason", "extra", "query_engine_metadata", "sql_hash"}
        ),
        # api.py /ask + cli.py ask (audit.log_planner_result): the
        # compiler_checksum deferred gap is closed -- log_planner_result now
        # stamps it unconditionally, so no entry is needed here at all
        # (there is nothing left this route legitimately lacks).
        # api.py /dashboards/design (audit.log_dashboard_design_result):
        # inapplicable only (no single MetricQuery/compiled-result in scope
        # for a design run, per that function's own docstring) --
        # compiler_checksum removed: log_dashboard_design_result
        # now stamps it unconditionally too.
        ("request_refused", "dashboards/design"): frozenset(
            {
                "cache_status",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "sql_hash",
            }
        ),
        # -- query_failed --
        # api.py /query + mcp.py run_metric_query (audit.log_query_failure,
        # Category (a)): a failed query never produced a result.
        ("query_failed", "query"): frozenset(
            {"cache_status", "clarification_reason", "extra", "query_engine_metadata", "sql_hash"}
        ),
        ("query_failed", "mcp/run_metric_query"): frozenset(
            {"cache_status", "clarification_reason", "extra", "query_engine_metadata", "sql_hash"}
        ),
        # api.py /ask has TWO emitters for (query_failed, "ask"): the inline
        # concurrency-limit-reached site (Category (c), no MetricQuery ever)
        # and audit.log_planner_result's fallback (reached whenever
        # PlannerRunResult.status is NOT one of PLANNER_RESULT_STATUS_EVENTS'
        # keys -- e.g. "provider_failed"/"execution_failed"/
        # "validation_failed" -- see DEFAULT_PLANNER_RESULT_STATUS_EVENT in
        # interfaces/audit.py). The exemption must cover the UNION of both --
        # whichever fields EITHER site lacks must be excluded from
        # "expected", or the site lacking it fails. compiler_checksum
        # removed from this set -- both emitters now stamp
        # COMPILER_SOURCE_CHECKSUM unconditionally (the inline site already
        # did; log_planner_result's fallback now does too), so it is no
        # longer legitimately absent from either side of the union. This is
        # a `known_union_blind_keys` entry in
        # test_exemptions_are_minimal_at_runtime (see that test), so nothing
        # there would have flagged this staleness -- removed deliberately.
        #
        # KNOWN LIMIT: a union exemption
        # like this one BLINDS BOTH sites to a regression in the OTHER
        # site's own normally-present fields -- e.g. a future bug that drops
        # metric_ids/metric_query_id/sql_hash/cache_status/
        # safety_classification (the exact F1 shape) from the
        # concurrency-reject site would NOT be caught here, because those
        # fields are already excluded from "expected" on log_planner_result's
        # behalf. The SAME shape at a single-emitter (event_type, route) pair
        # (e.g. ("request_refused", "query")) is still caught correctly.
        # Splitting this union back into two independently-checked keys would
        # require keying on something OTHER than (event_type, route) for
        # this one pair -- reintroducing positional/source-identity keying,
        # which the whole redesign exists to avoid. Left as a
        # documented, accepted limitation rather than "fixed" with a
        # regression in keying design.
        ("query_failed", "ask"): frozenset(
            {
                "cache_status",
                "clarification_reason",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "safety_classification",
                "sql_hash",
            }
        ),
        # api.py /ask via cli.py ask (audit.log_planner_result's SAME
        # fallback as above, reached from the CLI route): single emitter --
        # the compiler_checksum deferred gap is closed here too, so no
        # entry is needed (nothing left this route legitimately lacks).
        # api.py /dashboards/design (audit.log_dashboard_design_result's
        # fallback, reached whenever DashboardDesignRunResult.status is NOT
        # one of DASHBOARD_RESULT_STATUS_EVENTS' keys -- e.g.
        # "provider_failed" -- see DEFAULT_DASHBOARD_RESULT_EVENT):
        # inapplicable only (no single MetricQuery/compiled-result in scope
        # for a design run) -- compiler_checksum removed: stamped
        # unconditionally now.
        ("query_failed", "dashboards/design"): frozenset(
            {
                "cache_status",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "sql_hash",
            }
        ),
        # -- clarification_requested --
        # api.py /dashboards/design (audit.log_dashboard_design_result):
        # inapplicable, same reasoning as request_refused's entry above.
        # compiler_checksum is NOT listed here (round-2 review LOW-2: an
        # earlier version of this comment claimed "no compiler_checksum
        # here -- neither site sharing THIS event_type's comparison carries
        # it", which was already false once log_dashboard_design_result
        # began stamping it unconditionally, and doubly
        # false now that clarification_requested's contract was widened
        # to require it -- compiler_checksum is genuinely present at every
        # emitter of this event_type, so it correctly has no exemption entry
        # anywhere, on any route).
        ("clarification_requested", "dashboards/design"): frozenset(
            {
                "cache_status",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "sql_hash",
            }
        ),
        # mcp.py suggest_clarification success path (inline): mixed --
        # clarification_reason is a REAL, DEFERRED GAP (the local
        # ClarificationRequest.reason value IS constructed and in scope right
        # before this log_audit_event call, but never threaded through --
        # log_planner_result's own clarification_requested DOES pass it for
        # the equivalent /ask outcome). The rest are inapplicable: this
        # deterministic local tool never executes a query or refuses on this
        # success path.
        ("clarification_requested", "mcp/suggest_clarification"): frozenset(
            {
                "cache_status",
                "clarification_reason",
                "extra",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "refusal_reason",
                "safety_classification",
                "sql_hash",
            }
        ),
        # -- input_rejected --
        # api.py /dashboards/design + mcp.py suggest_clarification
        # (audit.log_input_rejected, Category (c)): both admission-time
        # hostile-input-reject sites fire before ANY MetricQuery/
        # clarification/refusal exists.
        ("input_rejected", "dashboards/design"): frozenset(
            {
                "cache_status",
                "clarification_reason",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "refusal_reason",
                "sql_hash",
            }
        ),
        ("input_rejected", "mcp/suggest_clarification"): frozenset(
            {
                "cache_status",
                "clarification_reason",
                "metric_ids",
                "metric_query_id",
                "query_engine_metadata",
                "refusal_reason",
                "sql_hash",
            }
        ),
        # -- dashboard_widget_executed --
        # audit.log_dashboard_preview: narrative widgets never build a
        # MetricProvenance (DashboardPreviewService short-circuits them
        # before one exists), so metric_ids has no meaning there; the
        # data-widget branch (same route, same function) has one
        # unconditionally and reports it -- pre-existing design,
        # not part of this redesign's scope.
        #
        # SAME KNOWN LIMIT as ("query_failed", "ask") above: this key
        # is ALSO union-blinded across
        # two heterogeneous emitters sharing one (event_type, route) --
        # narrative widgets pass 12 fields, data widgets pass 13 (12 + the
        # metric_ids this exemption excuses). A future bug that drops
        # metric_ids from the DATA-widget branch specifically would be
        # silently accepted, because metric_ids is already excluded from
        # "expected" on the narrative branch's behalf. Splitting this key
        # would need a way to distinguish the two branches that is DATA on
        # the record itself (like route is for the other union-blinded
        # key) -- there isn't one (widget_kind is not an AuditEvent field)
        # -- so, consistent with MOD-1's resolution, this is documented as
        # an accepted limitation rather than "fixed" by reintroducing
        # positional/source-identity keying.
        ("dashboard_widget_executed", "dashboards/preview"): frozenset({"metric_ids"}),
    }
)


def _audit_contract_strict_mode() -> bool:
    """Whether an :class:`AuditContractViolationError` should be RAISED instead of
    merely logged.

    Defaults to ``True`` whenever pytest is genuinely loaded in THIS
    process (``"pytest" in sys.modules``), so every existing test in the
    suite gets this validation applied automatically, with zero conftest.py
    wiring and zero opt-in per test. Defaults to ``False`` otherwise: an
    audit-logging contract check must never be able to fail a REAL served
    request. ``CS2_AGENT_AUDIT_CONTRACT_STRICT`` overrides either default
    explicitly, for a script that wants the safety net without going
    through pytest, or a suite that needs to disable it for one session.

    Deliberately ``sys.modules``, NOT an
    environment variable like ``PYTEST_VERSION`` -- an env var is inherited
    by ANY child process (a CI wrapper that exports it broadly, or a test
    fixture that boots a REAL production server as a subprocess for
    integration testing), which would make that real server's served
    requests raise on a contract violation, directly contradicting the
    promise above. ``sys.modules`` reflects modules actually imported in
    THIS interpreter, not inherited environment state -- a real server
    process never imports ``pytest``, regardless of what env vars it
    inherited from whatever launched it.
    """
    override = os.environ.get("CS2_AGENT_AUDIT_CONTRACT_STRICT")
    if override is not None:
        return override.strip().lower() not in {"0", "false", ""}
    return "pytest" in sys.modules


#: Dedicated logger for contract-violation diagnostics -- deliberately NOT
#: ``_AUDIT_LOGGER_NAME`` ("cs2_analytics_agent.audit"). That logger has
#: ``propagate = False`` and a dedicated handler pointed at the real audit
#: sink (``agent-audit.log`` in production) -- a contract-violation
#: diagnostic is NOT an audit record (no ``event_type``, not the shape
#: operators/log-shippers expect) and must never be written there,
#: especially on the non-strict production path where it can fire on a
#: legitimate, unchanged error branch. This
#: name is a SIBLING of "cs2_analytics_agent.audit", not a dotted CHILD of
#: it, specifically so it never propagates into the audit logger's handler.
_AUDIT_CONTRACT_LOGGER_NAME = "cs2_analytics_agent.audit_contract"

#: Marker attribute (mirrors ``_AUDIT_HANDLER_MARKER`` below) identifying a
#: handler ``configure_logging`` attached to the audit-contract logger, so a
#: later ``configure_logging`` call can remove exactly that handler (and only
#: that one) before attaching a fresh one -- makes repeated calls idempotent
#: instead of accumulating duplicate handlers.
_AUDIT_CONTRACT_HANDLER_MARKER = "_cs2_agent_audit_contract_handler"

# ---------------------------------------------------------------------------
# Process-lifetime dedupe for the LOGGED (non-strict) contract
# diagnostics below -- extra fields, missing fields, AND unregistered
# event_types (round-2 review MINOR-3: the first cut only deduped the
# extra-field branch; a live `missing`-field gap in a non-strict production
# process was still unbounded, once per call).
# ---------------------------------------------------------------------------
#
# Deliberately NEVER applied to the RAISE path (strict/test mode): dedupe
# only governs whether a NON-strict violation gets a WARNING logged, never
# whether a strict-mode violation raises -- every existing pytest.raises(...)
# test in this suite depends on EVERY call under strict mode raising, not
# just the first. See check_audit_event_contract: the `_audit_contract_
# strict_mode()` check always comes before any dedupe lookup on the
# missing/unregistered branches.
#
# Deliberate process-global mutable state (like resolve_build_sha's `@cache`
# above, but a set we mutate rather than a memoized return value): a given
# diagnostic is only ever WARNING-logged once for the life of the process,
# no matter how many requests reproduce it -- e.g. a shared builder emitting
# a genuinely-available field not yet listed in one event_type's contract
# would otherwise log once PER REQUEST, unbounded.
#
# One shared cache, keyed by a (kind, ...) tuple so the three diagnostic
# kinds can never collide on the same key by coincidence (an "extra" field
# named X is a DIFFERENT key from a "missing" field named X):
#   - ("extra", event_type, route, field)
#   - ("missing", event_type, route, field)
#   - ("unregistered_event_type", event_type)
#
# Guarded by a lock because emit_audit_event can be called concurrently
# (uvicorn worker threads, MCP stdio handlers) -- without it, two threads
# racing on the same NEW key could both see "not seen yet" and both log,
# which would not violate correctness (still bounded, just not perfectly
# once) but the lock makes "at most one" exact rather than "usually one".
#
# TEST ISOLATION: this cache is a process-global `logging.Logger`-adjacent
# singleton exactly like the Logger objects `configure_logging` mutates --
# it persists across tests in the same pytest process. Any test asserting
# "N requests -> exactly one record" MUST call
# `reset_audit_contract_diagnostic_dedupe()` in its own setup, or an earlier
# test's violations silently poison it into a false pass (the assertion
# would see zero NEW records rather than the expected one, for the wrong
# reason). See tests/test_audit_cross_surface_key_set.py's dedupe tests.
_ContractDiagnosticKey = tuple[str, ...]
_contract_diagnostics_seen: set[_ContractDiagnosticKey] = set()
_contract_diagnostics_lock = threading.Lock()


def reset_audit_contract_diagnostic_dedupe() -> None:
    """Clear the process-lifetime contract-diagnostic dedupe cache (extra
    fields, missing fields, and unregistered event_types alike).

    Test-only reset hook. Call this before/after any test that asserts on
    the dedupe behavior in :func:`check_audit_event_contract` (AC3) so an
    earlier test's violations can't silently suppress the one this test
    expects to see.
    """
    with _contract_diagnostics_lock:
        _contract_diagnostics_seen.clear()


def _record_new_diagnostic_keys(
    candidate_keys: set[_ContractDiagnosticKey],
) -> set[_ContractDiagnosticKey]:
    """Return the subset of ``candidate_keys`` not yet recorded, and
    atomically mark them as seen -- the one shared engine behind all three
    dedupe wrappers below.
    """
    with _contract_diagnostics_lock:
        new_keys = candidate_keys - _contract_diagnostics_seen
        _contract_diagnostics_seen.update(new_keys)
        return new_keys


def _new_extra_field_diagnostics(
    event_type: str, route: str, fields: AbstractSet[str]
) -> list[str]:
    """Return the subset of extra ``fields`` not yet WARNING-logged for this
    ``(event_type, route)``.

    Dedupe key is per-FIELD, not per-event: an event with two never-before-
    seen extra fields logs both in one record (matching the earlier
    message shape), but a field already seen for this (event_type, route) is
    dropped even if its siblings are new.
    """
    candidates = {field: ("extra", event_type, route, field) for field in sorted(fields)}
    new_keys = _record_new_diagnostic_keys(set(candidates.values()))
    return [field for field, key in candidates.items() if key in new_keys]


def _new_missing_field_diagnostics(
    event_type: str, route: str, fields: AbstractSet[str]
) -> list[str]:
    """Same shape as :func:`_new_extra_field_diagnostics`, for the
    ``missing``-field diagnostic (MINOR-3, round-2 review). Only ever
    consulted on the non-strict (logged, not raised) path -- see the
    module-level note above.
    """
    candidates = {field: ("missing", event_type, route, field) for field in sorted(fields)}
    new_keys = _record_new_diagnostic_keys(set(candidates.values()))
    return [field for field, key in candidates.items() if key in new_keys]


def _is_new_unregistered_event_type_diagnostic(event_type: str) -> bool:
    """Whether ``event_type`` has not yet had its "not registered in
    _EVENT_FIELD_CONTRACTS" diagnostic WARNING-logged (MINOR-3, round-2
    review). Only ever consulted on the non-strict (logged, not raised)
    path -- see the module-level note above.
    """
    return bool(
        _record_new_diagnostic_keys({("unregistered_event_type", event_type)})
    )


def check_audit_event_contract(event: AuditEvent) -> None:
    """Validate ``event``'s explicit field set against its registered
    contract (see the module-level comment above
    :data:`_EVENT_FIELD_CONTRACTS`). Raises :class:`AuditContractViolationError`
    under strict/test mode; otherwise logs a diagnostic (never to the real
    audit sink -- see :data:`_AUDIT_CONTRACT_LOGGER_NAME`) and returns.

    Deliberately PURE and caller-agnostic: this module has no knowledge of
    which package(s) actually construct ``AuditEvent`` objects for real
    (a prior draft had ``log_audit_event``
    itself decide, via call-stack inspection, whether the caller "looked
    like" the interfaces layer; that silently skipped validation for any
    caller shape that wasn't a direct synchronous call from a module
    literally under ``cs2_analytics_agent.interfaces`` -- a decorator,
    thread-target, callback, or base-class method defined OUTSIDE
    interfaces/ disabled the whole invariant with zero tripwire, and a
    logging leaf module hardcoding a string naming its own consumers is
    itself a smell). Instead, ``interfaces/audit.py``'s ``emit_audit_event``
    is the EXPLICIT, single required entry point for every real audit-event
    call site -- "is this call site validated" is answerable by reading the
    call site itself (does it call ``emit_audit_event`` or bare
    ``log_audit_event``), never by introspecting who happens to be calling
    at runtime. This function stays importable and callable standalone
    specifically so it can be unit-tested directly, bypassing both that
    routing decision and ``log_audit_event``'s own redaction/logging side
    effects -- see ``tests/test_audit_cross_surface_key_set.py``.

    Known ceiling (recorded not fixed -- out of this
    task's scope): this check is a MENTION check, not a VALUE/provenance
    check. ``event.model_fields_set`` records only that a field was
    *explicitly passed as a keyword argument*, not that the value passed is
    the *correct* one. A call site that regresses from
    ``metric_ids=query.metric_ids`` to ``metric_ids=None`` (silently dropping
    the real value while still naming the keyword) is therefore
    indistinguishable, to this contract, from the correct call -- both leave
    ``"metric_ids"`` in ``model_fields_set``. Closing that gap would require
    per-field value/provenance assertions per event_type, which is a
    materially different (and materially more expensive) mechanism than the
    field-presence contract implemented here.
    """
    contract = _EVENT_FIELD_CONTRACTS.get(event.event_type)
    if contract is None:
        message = (
            f"AuditEvent contract violation: event_type={event.event_type!r} is not "
            "registered in _EVENT_FIELD_CONTRACTS (logging_config.py) -- add a pinned "
            "entry (deliberately, reviewed) before emitting a new event_type."
        )
        if _audit_contract_strict_mode():
            raise AuditContractViolationError(message)
        # Deduped per event_type, same
        # rationale as the extra/missing branches below -- an unregistered
        # event_type emitted repeatedly by a live (non-strict) process would
        # otherwise log once PER CALL, unbounded. Dedupe is consulted only
        # AFTER the strict-mode raise above, so it never affects whether a
        # test-mode violation raises -- only whether a production violation
        # is logged more than once.
        if _is_new_unregistered_event_type_diagnostic(event.event_type):
            logging.getLogger(_AUDIT_CONTRACT_LOGGER_NAME).warning(message)
        return

    exempt = _EVENT_FIELD_EXEMPTIONS.get((event.event_type, event.route), frozenset())
    expected = contract - exempt
    actual = event.model_fields_set
    missing = expected - actual
    extra = actual - contract
    # `extra` (a field passed that isn't even in the contract at all) is
    # NEVER a hard failure, only logged (at WARNING -- the audit logger's
    # effective level is WARNING by default, so INFO here would silently
    # never emit): it is, definitionally,
    # a call site providing MORE information than the contract currently
    # expects -- almost always the SAFE direction for an audit trail (a
    # fix threading a genuinely-available field like
    # compiler_checksum through a shared multi-status builder makes it
    # "extra" for every OTHER event_type that builder also emits, until
    # each contract is deliberately widened too; that widening is real
    # follow-up work, not something the fix itself must block on in the
    # same commit -- a later change did exactly that widening for
    # answer_returned/clarification_requested/dashboard_design_completed,
    # closing that specific gap at its source). `missing`
    # (the F1 shape: a field the contract expects but this call site
    # silently never passes) is the ONLY thing that raises.
    #
    # Bounded via _new_extra_field_diagnostics below -- a call
    # site emitting the SAME (event_type, route, field) violation on every
    # request (e.g. a shared builder stamping a field not yet in that
    # event_type's contract) previously logged once PER REQUEST,
    # unrate-limited. Deduped per (event_type, route, field) for the
    # process lifetime instead: real, in-production noise from a live
    # contract gap is now bounded regardless of request volume, while a
    # genuinely NEW violation (a different field, event_type, or route)
    # still gets its own first-occurrence WARNING. See
    # reset_audit_contract_diagnostic_dedupe for the test-only reset hook.
    if extra:
        new_fields = _new_extra_field_diagnostics(event.event_type, event.route, extra)
        if new_fields:
            logging.getLogger(_AUDIT_CONTRACT_LOGGER_NAME).warning(
                f"AuditEvent field(s) {new_fields} present for event_type="
                f"{event.event_type!r} route={event.route!r} but not yet in "
                "_EVENT_FIELD_CONTRACTS -- consider widening that contract "
                "entry deliberately (informational only, never fails a build; "
                "logged once per (event_type, route, field) for the process "
                "lifetime, not once per occurrence)."
            )
    if not missing:
        return
    message = (
        f"AuditEvent contract violation: event_type={event.event_type!r} "
        f"route={event.route!r} is missing field(s) {sorted(missing)} the contract "
        "expects but this call site didn't pass."
    )
    if _audit_contract_strict_mode():
        raise AuditContractViolationError(message)
    # Same dedupe treatment as the
    # extra-field branch above, applied only on the non-strict (logged, not
    # raised) path -- the strict-mode raise above always fires, every call,
    # regardless of dedupe state.
    if _new_missing_field_diagnostics(event.event_type, event.route, missing):
        logging.getLogger(_AUDIT_CONTRACT_LOGGER_NAME).warning(message)


def log_audit_event(event: AuditEvent, settings: ObservabilitySettings) -> None:
    """Emit one redaction-safe audit event with stable field names.

    ``settings`` is a SEPARATE, explicitly-injected argument -- never a field
    on :class:`AuditEvent` and never resolved internally (e.g. via a cached
    ``get_settings()``). There is no request-scoped active-settings accessor
    in this codebase: ``get_settings()`` is an ``lru_cache`` DEFAULT that
    would silently ignore ``create_app(settings=...)``'s injected settings,
    MCP's ``self.settings``, and tests' bespoke ``ObservabilitySettings`` --
    breaking the disabled-sink short-circuit below and the redaction/length
    -cap tests, which all depend on exactly the settings the caller has in
    scope being the ones applied here.

    Free-text fields (``refusal_reason``, ``clarification_reason``, and any
    ``event.extra`` values) are passed through :func:`redact_free_text`
    before being emitted so that sensitive values, paths, and bearer tokens
    cannot appear in audit logs regardless of their origin.

    ``event.metric_ids`` is sanitized per-element via
    :func:`sanitize_metric_ids`, NOT routed through ``event.extra`` /
    :func:`redact_free_text` -- the blocklist there under-redacts a
    "authorization: Bearer <token>" shape (see :func:`sanitize_metric_ids`
    docstring), which is exactly the defect fixed for other
    identifier fields.

    ``event.compiler_checksum`` is an ADDITIVE scalar field --
    like ``sql_hash`` it is always compiler-generated
    (``compiler_fingerprint.COMPILER_SOURCE_CHECKSUM``), never caller-supplied,
    so it is emitted verbatim and never routed through :func:`redact_free_text`.
    It is a server-side/operator-audit value only: never surface it on
    any client-facing response contract.

    This function performs NO contract validation itself
    (see :func:`check_audit_event_contract`'s
    docstring for why). Every real interfaces-layer call site goes through
    ``interfaces/audit.py``'s ``emit_audit_event`` instead, which validates
    THEN calls this function; a handful of pre-existing, narrowly-scoped
    unit tests elsewhere call this function directly to test its OWN
    redaction/capping mechanics in isolation, and are intentionally never
    validated.

    The app version (with its provenance) and ``COMPILER_VERSION``
    are, like ``build_sha`` above, NOT fields on :class:`AuditEvent` -- they
    are attached HERE, unconditionally, by this function. See the inline
    comment at the emission site below for why this deliberately diverges
    from ``compiler_checksum`` just above, which IS an ``AuditEvent`` field.
    """
    if settings.audit_sink == "disabled":
        return
    metadata = (
        event.query_engine_metadata.model_dump(mode="json")
        if event.query_engine_metadata
        else None
    )
    # Resolved once per call (resolve_app_version is itself
    # @cache-d, so this is cheap regardless) -- see the extras comment below
    # for why these are attached here rather than as AuditEvent fields.
    app_version = resolve_app_version()
    redacted_extras: dict[str, str | None] = {
        key: redact_free_text(value, settings) for key, value in event.extra.items()
    }
    logging.getLogger(_AUDIT_LOGGER_NAME).info(
        "audit_event",
        extra={
            "event_type": event.event_type,
            "status": event.status,
            "request_id": event.request_id,
            "route": event.route,
            # metric_query_id is CALLER-SUPPLIED on the /query surface
            # (MetricQuery.query_id) and is logged on paths that run BEFORE
            # registry validation -- api.py emits a `request_refused` event for an
            # unclassified query while its ids are still raw request data. It must
            # therefore be treated as untrusted free text, not as a trusted
            # internal identifier: without this, an authenticated caller could
            # write arbitrary content (including secret-shaped strings) verbatim
            # into audit records. MetricQuery.query_id is separately bounded by
            # max_length; this is the defence-in-depth layer that also covers
            # non-HTTP callers (MCP, CLI, direct construction).
            #
            # An ALLOWLIST is used rather than redact_free_text's sensitive-key
            # blocklist, because the blocklist under-redacts on exactly this
            # shape: its `\b{key}\b[=:\s]*\S+` pattern consumes the key plus ONE
            # token, so "authorization: Bearer <token>" loses "Bearer" and leaves
            # the token in the record. For an identifier we can do strictly
            # better -- ids are opaque but structurally narrow, so anything
            # outside the charset is replaced wholesale rather than patched.
            # This also removes newlines, i.e. the log-injection vector.
            #
            # sql_hash is deliberately NOT sanitized: it is always compiler-
            # generated (CompiledMetricQuery), never caller-supplied.
            "metric_query_id": sanitize_identifier(event.metric_query_id),
            "sql_hash": event.sql_hash,
            # compiler_checksum is likewise never sanitized/redacted:
            # it is always the process-wide, compiler-generated
            # compiler_fingerprint.COMPILER_SOURCE_CHECKSUM constant, never
            # caller-supplied text -- a scalar field exactly like sql_hash, so
            # it never passes through redact_free_text's free-text path.
            "compiler_checksum": event.compiler_checksum,
            "query_engine_metadata": metadata,
            "refusal_reason": redact_free_text(event.refusal_reason, settings),
            "clarification_reason": redact_free_text(event.clarification_reason, settings),
            "timing_ms": event.timing_ms,
            "cache_status": (
                event.cache_status.value
                if isinstance(event.cache_status, CacheStatus)
                else event.cache_status
            ),
            "safety_classification": (
                event.safety_classification.value
                if isinstance(event.safety_classification, SafetyClassification)
                else event.safety_classification
            ),
            # Definition-set attribution, present on every audit
            # record. metric_ids uses the same allowlist-and-replace-wholesale
            # defence as metric_query_id above, via its own SIBLING sanitizer
            # (metric ids legitimately contain `/` and spaces, which
            # sanitize_identifier's narrower charset would reject).
            "registry_checksum": event.registry_checksum,
            "registry_version": event.registry_version,
            "metric_ids": sanitize_metric_ids(event.metric_ids),
            "build_sha": resolve_build_sha(),
            # app_version/app_version_provenance/compiler_version
            # are, exactly like build_sha immediately above, PROCESS-WIDE
            # CONSTANTS attached to every event unconditionally BY THIS
            # FUNCTION -- never AuditEvent fields, never routed through
            # event.extra (which passes through redact_free_text, a
            # sensitive-KEY blocklist that is known to under-redact and has
            # no business inspecting a version string in the first place).
            #
            # This deliberately DIVERGES from the adjacent compiler_checksum
            # just above, which IS an AuditEvent field: compiler_
            # checksum is PER-COMPILE data -- it is threaded in by whichever
            # caller compiled a query at that moment (compiler.py's
            # COMPILER_SOURCE_CHECKSUM read at compile time), so it varies
            # by construction site and belongs on the event as an explicit,
            # caller-supplied value, the same way sql_hash does. app_version
            # and COMPILER_VERSION never vary per-event: the running
            # binary's own resolved version and its compiler's declared
            # label are fixed for the life of the process, so there is
            # nothing for a caller to supply -- resolving them here once,
            # like build_sha, is both correct and cheap (resolve_app_version
            # is itself @cache-d) without adding a field to a FROZEN model
            # across its 22 construction sites for no behavioral benefit.
            "app_version": app_version.version,
            "app_version_provenance": app_version.provenance,
            "compiler_version": COMPILER_VERSION,
            **redacted_extras,
        },
    )


_STANDARD_LOG_RECORD_KEYS = {
    "args",
    "asctime",
    "created",
    "exc_info",
    "exc_text",
    "filename",
    "funcName",
    "levelname",
    "levelno",
    "lineno",
    "message",
    "module",
    "msecs",
    "msg",
    "name",
    "pathname",
    "process",
    "processName",
    "relativeCreated",
    "stack_info",
    "thread",
    "threadName",
}

_AUDIT_LOGGER_NAME = "cs2_analytics_agent.audit"
_AUDIT_HANDLER_MARKER = "_cs2_agent_audit_handler"
