"""Bounded retry + jittered backoff for SAFE, idempotent network READS.

This module INTENTIONALLY ADDS BEHAVIOR (a small bounded retry)
around the retry-safe network *reads* only. It is not a pure refactor.

Contract
--------
- Explicit, small ``max_attempts`` (default 3): the wrapped callable runs at
  most ``max_attempts`` times *total*.
- Jittered exponential backoff between attempts (tenacity
  ``wait_exponential_jitter``); there is NO sleep after the final attempt.
- Retries ONLY when the callable raises one of the caller-supplied ``retry_on``
  transient network exception types (e.g. requests
  ``ConnectionError``/``Timeout``; ClickHouse ``OperationalError``). Any other
  exception propagates immediately with no retry.
- On exhaustion the LAST exception is re-raised UNCHANGED (``reraise=True``), so
  behavior when the network is genuinely down is identical to today's: the same
  exception type reaches the caller. Callers keep their existing ``except``
  handlers.
- First-attempt success returns immediately: no sleep, no extra call, same
  return value.
- ``sleep`` is injectable so unit tests pass a fake clock and never block on a
  real backoff delay.

Why tenacity (and not a hand-rolled decorator): tenacity is ALREADY a project
dependency (``cs_data_pipeline/requirements.txt``), so this adds NO new
third-party dependency.

IDEMPOTENCY IS THE CALLER'S RESPONSIBILITY. This helper does not itself know
whether a call is safe to re-issue -- it will faithfully retry whatever it is
given. Callers MUST wrap only idempotent reads:

- minio download: the read-only ``requests.get`` (the streaming upload is NOT
  wrapped).
- ClickHouse ``execute``: only when ``is_retryable_read_query(query)`` is True.
  Writes (INSERT/CREATE/ALTER/DROP/TRUNCATE/RENAME/OPTIMIZE/...) run exactly
  once, because a retry could double-write.
- The Airflow DAG-trigger POST is NEVER wrapped (a retry could double-trigger a
  non-idempotent DAG run).
"""

from __future__ import annotations

import logging
import re
import time
from typing import Callable, Optional, Tuple, Type, TypeVar

import requests
from tenacity import (
    Retrying,
    before_sleep_log,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

logger = logging.getLogger(__name__)

T = TypeVar("T")

# --- Explicit bounds --------------------------------------------------------
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_INITIAL_BACKOFF = 0.5  # seconds -- base of the first backoff
DEFAULT_MAX_BACKOFF = 8.0  # seconds -- backoff cap

# Transient, retry-safe errors from the ``requests`` library. A GET that fails
# to connect or times out can be safely re-issued (it is read-only). Note that
# ``requests.exceptions.HTTPError`` (a non-2xx status surfaced by
# ``raise_for_status``) is deliberately NOT here: it is not a transport-level
# transient failure.
REQUESTS_TRANSIENT_EXCEPTIONS: Tuple[Type[BaseException], ...] = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
)


def call_with_retry(
    func: Callable[[], T],
    *,
    retry_on: Tuple[Type[BaseException], ...],
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    initial_backoff: float = DEFAULT_INITIAL_BACKOFF,
    max_backoff: float = DEFAULT_MAX_BACKOFF,
    sleep: Optional[Callable[[float], None]] = None,
    description: str = "network read",
) -> T:
    """Run zero-arg ``func`` with a bounded retry + jittered exponential backoff.

    Retries ONLY on the exception types in ``retry_on``; every other exception
    propagates immediately. Once ``max_attempts`` is exhausted the last
    exception is re-raised unchanged.

    Args:
        func: zero-argument callable performing the idempotent read.
        retry_on: transient exception types that trigger a retry. If empty,
            ``func`` runs exactly once (preserving today's single-shot behavior).
        max_attempts: maximum total attempts (>= 1).
        initial_backoff: base backoff (seconds) for the exponential schedule.
        max_backoff: cap (seconds) on any single backoff.
        sleep: sleep callable, injectable for tests (defaults to ``time.sleep``,
            resolved at call time so tests can patch it out).
        description: short label used in retry log lines.

    Returns:
        Whatever ``func`` returns on its first successful attempt.
    """
    if not retry_on:
        # Nothing is classified transient -> run exactly once (today's behavior).
        return func()

    effective_sleep = sleep if sleep is not None else time.sleep
    retryer = Retrying(
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential_jitter(initial=initial_backoff, max=max_backoff),
        retry=retry_if_exception_type(tuple(retry_on)),
        reraise=True,
        sleep=effective_sleep,
        before_sleep=before_sleep_log(logger, logging.WARNING),
    )
    logger.debug("call_with_retry(%s): up to %d attempt(s)", description, max_attempts)
    return retryer(func)


# ===========================================================================
# ClickHouse read/write GUARD
# ===========================================================================
#
# ``ClickHouseClient.execute`` runs ARBITRARY SQL, so it must NOT be blanket
# retried -- re-issuing an INSERT/DDL could double-write. We therefore only
# retry statements we can positively recognize as READ-only. Anything we cannot
# positively classify as a read defaults to NOT retryable (run once, as today).

# Statements whose FIRST keyword makes them read-only in ClickHouse SQL. A
# statement starting with one of these cannot mutate data, so re-issuing it is
# idempotent.
_READ_LEADING_KEYWORDS = frozenset({"SELECT", "SHOW", "DESCRIBE", "DESC", "EXISTS"})

# Write/DDL/session verbs. Used only to reject a ``WITH`` (CTE) statement that
# turns out to feed a write (e.g. ``WITH ... INSERT INTO ... SELECT``).
_WRITE_KEYWORDS = frozenset(
    {
        "INSERT",
        "CREATE",
        "ALTER",
        "DROP",
        "TRUNCATE",
        "RENAME",
        "OPTIMIZE",
        "ATTACH",
        "DETACH",
        "DELETE",
        "UPDATE",
        "REPLACE",
        "GRANT",
        "REVOKE",
        "SET",
        "SYSTEM",
        "KILL",
        "MOVE",
        "EXCHANGE",
    }
)

_LEADING_WS_RE = re.compile(r"^\s+")
# Strip a single leading line comment (``-- ...`` or ``# ...``) up to EOL.
_LINE_COMMENT_RE = re.compile(r"^\s*(?:--|#)[^\n]*")
# Strip a single leading block comment (``/* ... */``), spanning newlines.
_BLOCK_COMMENT_RE = re.compile(r"^\s*/\*.*?\*/", re.DOTALL)
_WORD_RE = re.compile(r"[A-Za-z_]+")


def _strip_leading_noise(query: str) -> str:
    """Remove leading whitespace and leading SQL comments from ``query``.

    Loops until the head stops changing, so multiple stacked comments /
    whitespace runs are all peeled off before the first keyword is read.
    """
    prev = None
    text = query
    while text != prev:
        prev = text
        text = _LEADING_WS_RE.sub("", text, count=1)
        text = _LINE_COMMENT_RE.sub("", text, count=1)
        text = _BLOCK_COMMENT_RE.sub("", text, count=1)
    return text


def is_retryable_read_query(query: str) -> bool:
    """Return True only if ``query`` is a recognized READ-only statement.

    The guard is intentionally CONSERVATIVE: it errs toward False (do NOT retry)
    for anything ambiguous or unrecognized, so a write is never retried.

    Classification (case-insensitive, after stripping leading whitespace and
    leading ``--``/``#``/``/* */`` comments):
      - first keyword in {SELECT, SHOW, DESCRIBE, DESC, EXISTS} -> read (retry).
      - first keyword ``WITH`` (a CTE) -> read ONLY if no write verb appears
        anywhere in the statement (guards against ``WITH ... INSERT ...``).
      - anything else (INSERT/CREATE/ALTER/DROP/TRUNCATE/RENAME/OPTIMIZE/...,
        empty, or non-str) -> NOT a read (run once).
    """
    if not query or not isinstance(query, str):
        return False

    stripped = _strip_leading_noise(query)
    match = _WORD_RE.match(stripped)
    if not match:
        return False

    leading = match.group(0).upper()
    if leading in _READ_LEADING_KEYWORDS:
        return True
    if leading == "WITH":
        tokens = {tok.upper() for tok in _WORD_RE.findall(stripped)}
        return tokens.isdisjoint(_WRITE_KEYWORDS)
    return False
