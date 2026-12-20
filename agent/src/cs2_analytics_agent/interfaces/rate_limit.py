"""Per-identity inbound request-rate limiting (epic, T2).

The missing control behind unbounded LLM-route consumption / cost-DoS
(OWASP LLM10 "Unbounded Consumption"): without a per-identity cap, one
caller -- with a valid credential, or with none at all on a route whose
schema carries no session identity -- can drive unlimited ``/ask`` or
``/dashboards/design`` calls, each of which fans out to a real LLM provider
call and/or query-engine execution.

This module is deliberately framework/route-agnostic (stdlib only) so
``interfaces.api`` (and any future governed surface) can wire it
identically. It sits *below* ``interfaces.api`` in the import graph, the
same "leaf module" convention documented in ``input_gate.py``'s docstring.

Algorithm: fixed-window counting per identity. Thread-safety mirrors the
``BoundedSemaphore`` concurrency guard already used in ``interfaces.api``
(api.py:151) -- one ``threading.Lock`` guards a plain ``dict``, held only
for the O(1) check-and-increment/reset, never across I/O.

Eviction is LAZY, not a background sweep thread: a stale window (age >=
``window_seconds``) is discovered and replaced the next time that SAME
identity is checked -- no timer, no extra thread. To bound memory when many
distinct identities each make one request and never return (e.g. per-host
fallback identities from a wide scan), ``check()`` also opportunistically
purges every stale entry, but only once the table has grown past
``_SWEEP_THRESHOLD`` checks since the last purge -- an O(n) sweep amortized
across many O(1) checks, still lock-guarded.
"""

from __future__ import annotations

import hashlib
import hmac
import math
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

#: Number of check() calls (not table size) between opportunistic full
#: stale-entry sweeps. Keeps the common case O(1); the sweep only runs once
#: enough single-shot identities could plausibly have accumulated. This is
#: the byte-for-byte fallback default for any caller that constructs
#: ``FixedWindowRateLimiter`` without an explicit ``sweep_threshold`` --
#: ``interfaces.api.create_app`` threads
#: ``SecuritySettings.rate_limit_sweep_threshold`` in explicitly instead
#: (resolved once at composition, not read as a
#: global deep inside the hot ``_maybe_sweep`` path).
_SWEEP_THRESHOLD = 10_000

#: Namespace + default version for the fixed HMAC key used ONLY to derive a
#: rate-limit IDENTITY token from a caller-supplied credential (API key /
#: bearer token) -- never to authenticate anything. Keeps the raw secret out
#: of the limiter's dict keys (and out of any future diagnostic dump of
#: them) without adding a settings-configurable secret nobody would rotate
#: independently of the API key itself.
#:
#: The VERSION suffix (``"v1"``) is no longer baked
#: unconditionally into this module constant -- it is now the injectable
#: ``SecuritySettings.rate_limit_identity_hmac_key_version`` (default
#: ``"v1"``, reproducing this exact key byte-for-byte). Rotate the version to
#: mint a brand-new key without a code change; every existing identity token
#: derived from a credential changes immediately on rotation.
_IDENTITY_HMAC_KEY_NAMESPACE = b"cs2_analytics_agent.interfaces.rate_limit.identity"
_DEFAULT_IDENTITY_HMAC_KEY_VERSION = "v1"


def identity_hmac_key(version: str = _DEFAULT_IDENTITY_HMAC_KEY_VERSION) -> bytes:
    """Build the fixed identity-derivation HMAC key for ``version``.

    ``identity_hmac_key()`` (no argument) reproduces the earlier hardcoded
    ``_IDENTITY_HMAC_KEY`` byte-for-byte. Callers resolve this ONCE at
    composition (``interfaces.api.create_app``, from
    ``SecuritySettings.rate_limit_identity_hmac_key_version``) and pass the
    resulting bytes down -- never re-derived per request.
    """
    return _IDENTITY_HMAC_KEY_NAMESPACE + b"_" + version.encode("utf-8")


#: Legacy default key, kept importable for any caller relying on the bare
#: module constant. Byte-identical to ``identity_hmac_key()``.
_IDENTITY_HMAC_KEY = identity_hmac_key()


@dataclass(frozen=True)
class RateLimitDecision:
    """Outcome of a single ``FixedWindowRateLimiter.check()`` call."""

    allowed: bool
    #: Seconds until the caller's window resets. 0 when ``allowed`` is True.
    retry_after_seconds: int


class FixedWindowRateLimiter:
    """Thread-safe in-process fixed-window rate limiter, keyed by identity.

    One window per identity: the window opens on that identity's first
    request in a fresh period and holds up to ``max_requests`` before
    ``window_seconds`` elapse; it resets automatically the next time
    ``check()`` is called for that identity at or after expiry (no
    background timer -- lazy eviction only).
    """

    def __init__(
        self,
        *,
        max_requests: int,
        window_seconds: int,
        sweep_threshold: int | None = None,
    ) -> None:
        if max_requests < 1:
            raise ValueError("max_requests must be >= 1")
        if window_seconds < 1:
            raise ValueError("window_seconds must be >= 1")
        self._max_requests = max_requests
        self._window_seconds = float(window_seconds)
        self._lock = threading.Lock()
        # identity -> (window_start_monotonic, count_in_window)
        self._windows: dict[str, tuple[float, int]] = {}
        self._checks_since_sweep = 0
        # Resolved ONCE here (construction), not
        # read as a module global deep inside ``_maybe_sweep`` on every
        # check(). ``None`` (the default) falls back to the module constant
        # ``_SWEEP_THRESHOLD`` -- callers that construct this limiter
        # directly (tests, scripts) keep the earlier behavior unchanged;
        # ``interfaces.api.create_app`` passes
        # ``SecuritySettings.rate_limit_sweep_threshold`` explicitly.
        self._sweep_threshold = _SWEEP_THRESHOLD if sweep_threshold is None else sweep_threshold

    def check(self, identity: str, *, now: float | None = None) -> RateLimitDecision:
        """Record one request for ``identity`` and return the decision.

        ``now`` is exposed only so tests can drive window expiry
        deterministically without real sleeps; callers in production code
        should never pass it (defaults to ``time.monotonic()``).
        """
        current = time.monotonic() if now is None else now
        with self._lock:
            self._maybe_sweep(current)
            window_start, count = self._windows.get(identity, (current, 0))
            elapsed = current - window_start
            if elapsed >= self._window_seconds:
                # Lazy eviction: this identity's window has expired -- start
                # a fresh one instead of carrying the stale count forward.
                window_start, count, elapsed = current, 0, 0.0
            if count >= self._max_requests:
                retry_after = math.ceil(self._window_seconds - elapsed)
                return RateLimitDecision(allowed=False, retry_after_seconds=max(1, retry_after))
            self._windows[identity] = (window_start, count + 1)
            return RateLimitDecision(allowed=True, retry_after_seconds=0)

    def _maybe_sweep(self, current: float) -> None:
        """Evict every stale (expired) window. Caller already holds ``_lock``."""
        self._checks_since_sweep += 1
        if self._checks_since_sweep < self._sweep_threshold:
            return
        self._checks_since_sweep = 0
        stale = [
            identity
            for identity, (window_start, _count) in self._windows.items()
            if current - window_start >= self._window_seconds
        ]
        for identity in stale:
            del self._windows[identity]


def hash_identity_secret(secret: str, *, hmac_key: bytes = _IDENTITY_HMAC_KEY) -> str:
    """One-way HMAC token identifying a caller-supplied credential.

    Never store or key a dict on ``secret`` itself -- only this hash. HMAC
    (not a bare digest) so the derivation is bound to a fixed, code-owned
    key distinct from any secret an operator configures, and is not
    reducible to a lookup against a public hash table of common values.

    ``hmac_key`` defaults to the legacy hardcoded key (byte-identical); pass
    ``identity_hmac_key(settings.security.rate_limit_identity_hmac_key_version)``
    to use an operator-rotated version instead.
    """
    return hmac.new(hmac_key, secret.encode("utf-8"), hashlib.sha256).hexdigest()


# ---------------------------------------------------------------------------
# identity_for_request: ordered strategy list.
#
# Route-aware rate-limit identity precedence -- hashed credential > actor >
# session > host -- is semantically load-bearing (a supplied api_key must
# ALWAYS win; see ``identity_for_request``'s docstring for why). Expressed as
# an ordered tuple of ``_IdentityStrategy`` entries (name + prefix +
# extractor), iterated in the same order the earlier ``if/elif`` chain
# checked them, rather than growing that chain further. ``test_rate_limit.py``
# asserts this exact order directly.
@dataclass(frozen=True)
class _IdentityLookup:
    """The raw, per-request inputs an ``_IdentityStrategy`` extractor may read."""

    api_key: str | None
    actor_id: str | None
    session_id: str | None
    hmac_key: bytes


@dataclass(frozen=True)
class _IdentityStrategy:
    """One precedence tier: ``name`` for diagnostics, ``prefix`` for the
    returned identity string, ``extract`` returning the raw token for this
    tier or ``None`` if this tier does not apply to the current request."""

    name: str
    prefix: str
    extract: Callable[[_IdentityLookup], str | None]


def _extract_api_key(lookup: _IdentityLookup) -> str | None:
    if not lookup.api_key:
        return None
    return hash_identity_secret(lookup.api_key, hmac_key=lookup.hmac_key)


def _extract_actor_id(lookup: _IdentityLookup) -> str | None:
    return lookup.actor_id or None


def _extract_session_id(lookup: _IdentityLookup) -> str | None:
    return lookup.session_id or None


#: Ordered highest-to-lowest precedence. ``host`` is NOT in this table -- it
#: is the unconditional final fallback (always present, unlike the other
#: three, which may be absent/empty) and is appended directly in
#: ``identity_for_request`` below.
_IDENTITY_STRATEGIES: tuple[_IdentityStrategy, ...] = (
    _IdentityStrategy("api_key", "key", _extract_api_key),
    _IdentityStrategy("actor_id", "actor", _extract_actor_id),
    _IdentityStrategy("session_id", "session", _extract_session_id),
)


def identity_for_request(
    *,
    api_key: str | None,
    actor_id: str | None = None,
    session_id: str | None = None,
    host: str,
    hmac_key: bytes = _IDENTITY_HMAC_KEY,
) -> str:
    """Route-aware rate-limit identity: hashed credential > actor/session > host.

    - A supplied ``api_key`` (the raw x-api-key header value or bearer
      token -- whichever credential the caller authenticated with) always
      wins: two different hosts sharing one key are the same caller, and
      one host issuing requests under many keys is many callers.
    - Falling back to ``actor_id``/``session_id`` (only present on request
      schemas that carry them, e.g. ``/ask``'s ``AskRequest``) keeps
      distinct callers behind the same host from sharing one window when no
      credential was supplied (e.g. ``auth_mode='local'``).
    - ``host`` is the final fallback for an unauthenticated/local-only
      deployment, or for a route whose request schema has neither field
      (e.g. ``/dashboards/design``'s ``DashboardDesignRequest``), where it
      collapses straight from hashed-credential to host.

    ``hmac_key`` defaults to the legacy hardcoded key; ``interfaces.api
    .create_app`` resolves it once from
    ``SecuritySettings.rate_limit_identity_hmac_key_version`` via
    ``identity_hmac_key()`` and threads it down explicitly.
    """
    lookup = _IdentityLookup(
        api_key=api_key, actor_id=actor_id, session_id=session_id, hmac_key=hmac_key
    )
    for strategy in _IDENTITY_STRATEGIES:
        token = strategy.extract(lookup)
        if token is not None:
            return f"{strategy.prefix}:{token}"
    return f"host:{host}"
