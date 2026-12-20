"""Shared retry-with-backoff helper for MLflow/registry/HTTP boundary calls.

Mirrors the bounded-attempts + exponential-backoff pattern already used for
database access in ``predict_match_maps.py`` (see ``fetch_scoring_features`` /
``_retry_sleep`` around predict_match_maps.py:1229-1265), but factored out so
it can be reused at other outbound-call boundaries (MLflow registry client,
MLflow tracking client, v2 inference HTTP client) without duplicating the
attempt/backoff/reraise bookkeeping.

Semantics:
- Bounded attempts: at most ``policy.max_attempts`` calls to ``op``.
- Exponential backoff: sleep ``policy.backoff_seconds * 2 ** (attempt - 1)``
  seconds between a failed attempt and the next retry (no sleep after the
  final attempt).
- Reraise-on-exhaustion: once the attempt budget is exhausted, the *original*
  exception from the last attempt is re-raised unchanged (same type, same
  message, same traceback) -- callers that wrap the exception in a typed
  error (e.g. ``RegistryLoadError``) keep doing so unmodified.
- Retry decision: callers choose exactly one of two ways to say which
  failures are worth retrying:
    - ``retryable_exceptions``: a type-based allowlist (a failure retries iff
      ``isinstance(exc, retryable_exceptions)``). This is the original,
      simplest form -- still the right fit when "retryable" is fully
      captured by exception type (e.g. ``v2_inference_client._post``, which
      retries on ``httpx.TimeoutException``/``httpx.RequestError`` only).
    - ``should_retry``: a predicate ``exc -> bool`` for boundaries where
      "retryable" depends on more than the exception type (e.g. an
      ``MlflowException`` whose ``.error_code`` distinguishes a transient
      server hiccup from a deterministic contract error). When provided, it
      alone governs the retry decision.
  A non-retryable failure (per whichever mechanism is in use) propagates
  immediately on the first occurrence -- no backoff, no ``on_attempt`` call.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Callable, Optional, Sequence, Tuple, Type, TypeVar

T = TypeVar("T")

OnAttempt = Callable[[int, int, BaseException], None]


def env_int(name: str, default: int) -> int:
    """Read an int env var, falling back to ``default`` if unset/unparseable."""
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def env_float(name: str, default: float) -> float:
    """Read a float env var, falling back to ``default`` if unset/unparseable."""
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


@dataclass(frozen=True)
class RetryPolicy:
    """Bounded-attempts exponential-backoff policy shared across boundaries."""

    max_attempts: int = 3
    backoff_seconds: float = 0.1

    def __post_init__(self) -> None:
        if self.max_attempts <= 0:
            raise ValueError("max_attempts must be > 0.")
        if self.backoff_seconds < 0.0:
            raise ValueError("backoff_seconds must be >= 0.")


ShouldRetry = Callable[[BaseException], bool]


def retry_call(
    op: Callable[[], T],
    *,
    policy: RetryPolicy,
    retryable_exceptions: Optional[Sequence[Type[BaseException]]] = None,
    should_retry: Optional[ShouldRetry] = None,
    on_attempt: Optional[OnAttempt] = None,
) -> T:
    """Call ``op`` with bounded attempts and exponential backoff.

    Args:
        op: A zero-argument callable to invoke. Wrap the real call (and its
            arguments) in a small lambda/closure at the call site.
        policy: Attempt budget + backoff base.
        retryable_exceptions: Exception types that should trigger a retry
            (a failure retries iff ``isinstance(exc, retryable_exceptions)``).
            Mutually exclusive with ``should_retry`` -- provide exactly one.
            Backward-compatible with existing callers (e.g.
            ``v2_inference_client._post``): unchanged, still type-based only.
        should_retry: A predicate ``exc -> bool`` deciding whether a given
            failure should be retried. Use this when "retryable" isn't fully
            captured by exception type alone (e.g. distinguishing a
            transient MLflow server hiccup from a deterministic contract
            error that happens to raise the same exception type). When
            provided, it alone governs the retry decision and
            ``retryable_exceptions`` must be omitted.
        on_attempt: Optional callback invoked as
            ``on_attempt(attempt, max_attempts, exc)`` after a retryable
            failure (including the final, exhausted attempt), e.g. for
            logging a warning. Never called for a non-retryable failure
            (which propagates immediately on the first attempt, with no
            backoff). Must not raise.

    Returns:
        The return value of ``op`` on the first successful attempt.

    Raises:
        The original exception raised by ``op`` on the final attempt (or any
        non-retryable exception on any attempt), unchanged.
    """
    if should_retry is not None and retryable_exceptions is not None:
        raise ValueError("Provide only one of retryable_exceptions or should_retry, not both.")

    catch_types: Tuple[Type[BaseException], ...]
    predicate: ShouldRetry
    if should_retry is not None:
        predicate = should_retry
        # Catch broadly so the predicate gets a chance to look at any
        # exception; the predicate itself decides retry-vs-fail-fast.
        catch_types = (Exception,)
    else:
        if not retryable_exceptions:
            raise ValueError("retryable_exceptions must be non-empty.")
        retryable: Tuple[Type[BaseException], ...] = tuple(retryable_exceptions)
        catch_types = retryable
        predicate = lambda exc: isinstance(exc, retryable)  # noqa: E731

    for attempt in range(1, policy.max_attempts + 1):
        try:
            return op()
        except catch_types as exc:
            if not predicate(exc):
                raise
            if on_attempt is not None:
                on_attempt(attempt, policy.max_attempts, exc)
            if attempt < policy.max_attempts:
                delay = policy.backoff_seconds * (2 ** (attempt - 1))
                if delay > 0:
                    time.sleep(delay)
                continue
            raise

    # Unreachable: the loop above always either returns or raises on the
    # final attempt.
    raise AssertionError("retry_call exhausted attempts without raising.")
