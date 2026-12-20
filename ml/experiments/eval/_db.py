"""Centralized platform database (PostgreSQL `cs_platform`) connection factory for experiments/eval.

Single source of truth for the platform database connection used across the eval
harnesses.  The settings come from ``cs_platform_common.platform_pg``: the five
``PLATFORM_PG_*`` variables are all required (no defaults) and the env var ``PLATFORM_PG_DB``
maps to the psycopg2 kwarg ``dbname``.

sslmode
-------
Derived from ``PLATFORM_PG_HOST`` by the shared rule: ``disable`` for a loopback host
(127.0.0.1, localhost, ::1 -- the SSH forward to the VPS, whose listener has no
TLS and which psycopg2's implicit ``sslmode="prefer"`` can drop mid-flight),
``require`` for any other host.  The rule cannot be overridden: ``sslmode`` is not an
accepted argument (``platform_pg_conn(sslmode=...)`` raises ``TypeError``), and neither is ``host``: the rule
is derived from ``PLATFORM_PG_HOST``, so a different host could not be checked against it.
"""
from __future__ import annotations

import functools
import time

import psycopg2
from cs_platform_common.platform_pg import PlatformPgSettings

# ---------------------------------------------------------------------------
# Bounded transient retry for the connect attempt (plan-07 2.4)
# ---------------------------------------------------------------------------
# platform_pg_conn() used to be single-attempt: one momentary connection reset/refusal
# aborted the whole eval run. We wrap ONLY the `psycopg2.connect(...)` call in a
# tiny bounded retry with exponential backoff. We deliberately do NOT add a new
# dependency (tenacity is not a declared dependency of the ml package, even
# though it happens to be importable transitively via unrelated packages in
# this environment) -- this mirrors the existing hand-rolled ~15-line decorator
# in player_strength_rating/publish.py (finding 7).
#
# ONLY transient connection-level errors are retried (psycopg2.OperationalError
# and the builtin ConnectionError). Everything else (e.g. ProgrammingError,
# ValueError) propagates immediately on the first attempt so a genuine
# config/programming bug fails fast instead of being retried and masked.
# Module-level constants are read at call time so tests can shrink the backoff.
_PLATFORM_PG_CONNECT_RETRY_ATTEMPTS = 3
_PLATFORM_PG_CONNECT_RETRY_BASE_DELAY_S = 0.5
_TRANSIENT_CONNECT_EXC_TYPES = (psycopg2.OperationalError, ConnectionError)


def _retry_transient_connect(func):
    """Retry ``func`` (a connect-style callable) on transient connection errors.

    Up to ``_PLATFORM_PG_CONNECT_RETRY_ATTEMPTS`` total attempts with exponential
    backoff (``base_delay * 2**attempt``). Re-raises the ORIGINAL exception
    unchanged once the retry budget is exhausted; non-transient exceptions
    propagate immediately after exactly one attempt.
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        attempts = max(int(_PLATFORM_PG_CONNECT_RETRY_ATTEMPTS), 1)
        base_delay = float(_PLATFORM_PG_CONNECT_RETRY_BASE_DELAY_S)
        for attempt in range(attempts):
            try:
                return func(*args, **kwargs)
            except _TRANSIENT_CONNECT_EXC_TYPES:
                if attempt + 1 >= attempts:
                    raise
                time.sleep(base_delay * (2**attempt))
        raise AssertionError("retry loop exhausted without returning or raising")  # pragma: no cover -- Defensive: unreachable unless attempts < 1 (regression guard)

    return wrapper


@_retry_transient_connect
def _connect(**kwargs):
    """Thin wrapper around ``psycopg2.connect`` -- the sole retried call site."""
    return psycopg2.connect(**kwargs)


def platform_pg_conn(**overrides):
    """Open a psycopg2 connection to the platform database from the ``PLATFORM_PG_*`` environment variables.

    All five variables are required (no defaults); a missing one raises
    ``PlatformPgSettingsError`` naming it.

    Parameters
    ----------
    **overrides
        Additional psycopg2.connect kwargs, which override the corresponding
        values (e.g. ``dbname=...`` to hit a different database).  ``sslmode`` and
        ``host`` are rejected: the shared TLS rule (``disable`` for a loopback
        ``PLATFORM_PG_HOST``, the SSH forward; ``require`` for any other host) is derived from
        ``PLATFORM_PG_HOST`` and is not overridable.

    Raises
    ------
    TypeError
        If ``sslmode`` or ``host`` is passed.

    Notes
    -----
    The env var ``PLATFORM_PG_DB`` maps to the psycopg2 kwarg ``dbname``.
    """
    for forbidden in ("sslmode", "host"):
        if forbidden in overrides:
            raise TypeError(f"platform_pg_conn() does not accept {forbidden}: the TLS rule is derived from PLATFORM_PG_HOST")
    kwargs = PlatformPgSettings.from_environment().libpq_options()
    kwargs.update(overrides)
    return _connect(**kwargs)
