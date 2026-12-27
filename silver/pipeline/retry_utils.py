"""Bounded retry-with-backoff for idempotent silver writes / DB connects.

The DuckDB silver pipeline issues delta-rs writes (``write_deltalake`` /
``DeltaTable.is_deltatable``) and opens psycopg2 connections. Against a
single-node MinIO / Postgres these occasionally fail *transiently* (a dropped
S3 connection surfacing as ``OSError``, a concurrent-commit conflict surfacing
as ``deltalake.exceptions.CommitFailedError``, a momentary DB unavailability
surfacing as ``psycopg2.OperationalError``). Without a bounded retry a single
transient blip aborts the whole entity for the window.

``retry_with_backoff`` wraps exactly those sites with a small, dependency-free
retry loop (no ``tenacity`` — it is not a dependency of silver). Contract:

  * SUCCESS is an identical pass-through — the wrapped callable is invoked once,
    its return value/side effects are returned unchanged (the happy path is a
    no-op wrapper).
  * A *transient* error (one of ``exceptions``) is retried up to
    ``max_attempts`` total attempts with exponential backoff, then the LAST
    transient error is RE-RAISED. There is no fail-open / swallowing.
  * A *non-transient* error (anything not in ``exceptions``, e.g. a
    ``SchemaMismatchError`` / ``ValueError``) propagates immediately, unretried.

IDEMPOTENCY NOTE (why this is safe to retry): only the match_date
partition-OVERWRITE silver writes and the (side-effect-free) ``connect`` /
``is_deltatable`` metadata calls are wrapped. Re-running an overwrite write or
re-opening a connection yields the same end state. Append-mode writes are NOT
idempotent: one is wrapped only where a retry first reads the stored keys and
appends only the rows still missing (``held_match_marking``).

READS are NOT retried here: bronze reads go through DuckDB ``delta_scan``, which
is already retried by the httpfs knobs configured in ``duckdb_runner`` (see
``_configure_httpfs_resilience``: ``http_retries`` / ``http_retry_wait_ms``).
"""

from __future__ import annotations

import functools
import logging
import time
from typing import Any, Callable, Tuple, Type

logger = logging.getLogger(__name__)


def _default_transient_exceptions() -> Tuple[Type[BaseException], ...]:
    """Build the default transient-exception tuple, lazily and defensively.

    deltalake and psycopg2 are silver runtime deps but importing this module
    must never hard-fail if one is absent (identity_resolution guards psycopg2
    the same way). Missing optionals are simply omitted from the tuple.

    ``OSError`` (== ``IOError`` in Python 3) covers transient object-store / S3
    flush errors surfaced by delta-rs writes. ``CommitFailedError`` is the
    transient concurrent-commit conflict (a subclass of ``DeltaError``; the
    permanent ``SchemaMismatchError`` is a *sibling*, not a subclass, so it is
    correctly excluded). ``OperationalError`` is the transient psycopg2 connect
    failure.
    """
    # IOError is an alias of OSError in Python 3, so listing OSError once covers
    # both; the acceptance criterion names (OSError, IOError, ...) — identical here.
    excs: list[Type[BaseException]] = [OSError]
    try:
        from deltalake.exceptions import CommitFailedError

        excs.append(CommitFailedError)
    except Exception:  # pragma: no cover - deltalake always present in silver runtime
        pass
    try:
        from psycopg2 import OperationalError

        excs.append(OperationalError)
    except Exception:  # pragma: no cover - psycopg2 optional (guarded like identity_resolution)
        pass
    return tuple(excs)


# Default transient set for the wrapped write/connect sites. Callers may pass a
# narrower/explicit ``exceptions`` tuple (the T0.5 harness does).
TRANSIENT_WRITE_EXCEPTIONS: Tuple[Type[BaseException], ...] = _default_transient_exceptions()


def retry_with_backoff(
    max_attempts: int = 3,
    base_delay: float = 0.5,
    exceptions: Tuple[Type[BaseException], ...] = TRANSIENT_WRITE_EXCEPTIONS,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator factory: retry ``func`` on transient ``exceptions`` with backoff.

    Args:
        max_attempts: total attempts (including the first). ``3`` -> up to two
            retries after the initial call.
        base_delay: seconds for the first backoff; attempt *n* sleeps
            ``base_delay * 2**(n-1)`` before the next try. ``0.0`` -> instant
            (used by the T0.5 unit test).
        exceptions: exception types treated as transient (retried). Anything
            else propagates immediately, unretried.
        sleep: injectable sleep (kw-only) so tests need not wall-clock wait.

    Returns:
        A decorator that preserves the wrapped callable's return value/side
        effects on success (identical pass-through) and re-raises the last
        transient error once ``max_attempts`` is exhausted.
    """
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts}")

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            attempt = 1
            while True:
                try:
                    return func(*args, **kwargs)
                except exceptions as exc:
                    if attempt >= max_attempts:
                        # Exhausted: re-raise the last transient error. No swallow.
                        raise
                    delay = base_delay * (2 ** (attempt - 1))
                    logger.warning(
                        "Transient error on %s (attempt %d/%d): %s — retrying in %.2fs",
                        getattr(func, "__name__", repr(func)),
                        attempt,
                        max_attempts,
                        exc,
                        delay,
                    )
                    if delay > 0:
                        sleep(delay)
                    attempt += 1

        return wrapper

    return decorator
