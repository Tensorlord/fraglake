"""Tests for the per-identity inbound rate limiter (epic, T2).

Two layers:
1. Pure unit tests against ``FixedWindowRateLimiter`` / ``identity_for_request``
   / ``hash_identity_secret`` in isolation (no FastAPI, no network).
2. Route-level integration tests through ``TestClient`` covering the AC list:
   Nth request -> 429 + Retry-After, window reset, per-identity isolation,
   disabled bypass, and the local host-key fallback on a route whose schema
   carries no actor_id/session_id.

Both governed routes have a fast, network-free path so these tests never
reach a real LLM provider:
- ``/ask`` through a planner whose provider declines every question returns
  400 without any model call -- only the STATUS CODE (400 vs 429) matters
  here, not the refusal itself.
- ``/dashboards/design`` with a question that matches no approved metric
  returns a fast local "clarification_requested" (200) without a provider
  call (see the analogous test in test_settings_and_entrypoints.py).
"""

from __future__ import annotations

import time

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cs2_analytics_agent.interfaces import rate_limit as rate_limit_module
from cs2_analytics_agent.interfaces.api import create_app
from cs2_analytics_agent.interfaces.rate_limit import (
    FixedWindowRateLimiter,
    hash_identity_secret,
    identity_for_request,
)
from cs2_analytics_agent.planner import (
    MetricPlanner,
    PlannerRequest,
    ProviderPlanResponse,
)
from cs2_analytics_agent.settings import SecuritySettings, Settings
from cs2_metric_contracts.contracts import ProviderUsage

_ASK_REFUSAL_QUESTION = "Which stock should I buy?"
_DASHBOARD_NO_MATCH_PAYLOAD = {
    "question": "Build a dashboard for cafeteria satisfaction survey trends.",
    "audience": "Operations",
    "use_case": "Monthly facilities review",
}


# ---------------------------------------------------------------------------
# Unit tests: FixedWindowRateLimiter
# ---------------------------------------------------------------------------


def test_limiter_allows_up_to_max_requests_then_blocks() -> None:
    limiter = FixedWindowRateLimiter(max_requests=3, window_seconds=60)

    decisions = [limiter.check("caller-a", now=0.0) for _ in range(3)]
    blocked = limiter.check("caller-a", now=0.0)

    assert all(d.allowed for d in decisions)
    assert blocked.allowed is False
    assert blocked.retry_after_seconds >= 1


def test_limiter_retry_after_seconds_is_bounded_by_window() -> None:
    limiter = FixedWindowRateLimiter(max_requests=1, window_seconds=60)

    limiter.check("caller-a", now=0.0)
    blocked = limiter.check("caller-a", now=10.0)

    # 60 - 10 elapsed = 50 seconds remaining.
    assert blocked.retry_after_seconds == 50


def test_limiter_window_resets_after_expiry() -> None:
    limiter = FixedWindowRateLimiter(max_requests=1, window_seconds=10)

    first = limiter.check("caller-a", now=0.0)
    still_blocked = limiter.check("caller-a", now=5.0)
    after_reset = limiter.check("caller-a", now=10.0)

    assert first.allowed is True
    assert still_blocked.allowed is False
    assert after_reset.allowed is True


def test_limiter_per_identity_isolation() -> None:
    limiter = FixedWindowRateLimiter(max_requests=1, window_seconds=60)

    a1 = limiter.check("caller-a", now=0.0)
    a2 = limiter.check("caller-a", now=0.0)
    b1 = limiter.check("caller-b", now=0.0)

    assert a1.allowed is True
    assert a2.allowed is False
    assert b1.allowed is True


def test_limiter_rejects_invalid_construction_params() -> None:
    with pytest.raises(ValueError):
        FixedWindowRateLimiter(max_requests=0, window_seconds=60)
    with pytest.raises(ValueError):
        FixedWindowRateLimiter(max_requests=1, window_seconds=0)


def test_limiter_thread_safety_under_concurrent_checks() -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    limiter = FixedWindowRateLimiter(max_requests=50, window_seconds=60)
    worker_count = 20
    start = Barrier(worker_count)

    def check_once(_: int) -> bool:
        start.wait()
        return limiter.check("shared-caller").allowed

    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        results = list(pool.map(check_once, range(worker_count)))

    # Exactly 20 concurrent callers under a limit of 50: every one must be
    # admitted, and the internal count must never double-count or lose an
    # increment under concurrent access.
    assert all(results)
    decision = limiter.check("shared-caller")
    assert decision.allowed is True  # 21st of 50 -- still well under limit


def test_limiter_lazy_sweep_evicts_stale_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rate_limit_module, "_SWEEP_THRESHOLD", 3)
    limiter = FixedWindowRateLimiter(max_requests=100, window_seconds=10)

    # Two distinct one-shot identities at t=0, both stale by t=100.
    limiter.check("one-shot-a", now=0.0)
    limiter.check("one-shot-b", now=0.0)
    assert len(limiter._windows) == 2

    # The 3rd check() call crosses _SWEEP_THRESHOLD and triggers a sweep;
    # "one-shot-a"/"one-shot-b" are stale at now=100 and get evicted, leaving
    # only the identity just checked.
    limiter.check("one-shot-c", now=100.0)
    assert "one-shot-a" not in limiter._windows
    assert "one-shot-b" not in limiter._windows
    assert "one-shot-c" in limiter._windows


# ---------------------------------------------------------------------------
# Unit tests: identity_for_request / hash_identity_secret
# ---------------------------------------------------------------------------


def test_hash_identity_secret_is_one_way_and_deterministic() -> None:
    digest = hash_identity_secret("super-secret-key")

    assert digest != "super-secret-key"
    assert "super-secret-key" not in digest
    assert digest == hash_identity_secret("super-secret-key")
    assert digest != hash_identity_secret("different-secret-key")


def test_identity_for_request_prefers_hashed_key_over_actor_and_host() -> None:
    key = "the-key"
    identity = identity_for_request(
        api_key=key,
        actor_id="analyst",
        session_id="ses_1",
        host="198.51.100.10",
    )

    assert identity == "key:" + hash_identity_secret(key)
    assert "the-key" not in identity


def test_identity_for_request_falls_back_to_actor_then_session_then_host() -> None:
    assert identity_for_request(api_key=None, actor_id="analyst", host="h") == "actor:analyst"
    assert identity_for_request(api_key=None, session_id="ses_1", host="h") == "session:ses_1"
    assert identity_for_request(api_key=None, host="203.0.113.5") == "host:203.0.113.5"


# ---------------------------------------------------------------------------
# identity_for_request as an ORDERED STRATEGY LIST.
# Order is semantically load-bearing (api_key must always win); assert it
# directly against the strategy table, not just observed output.
# ---------------------------------------------------------------------------


def test_identity_strategies_table_order_is_api_key_actor_session() -> None:
    """Precedence is api_key > actor_id > session_id (host is the
    unconditional final fallback, not a table entry -- see
    rate_limit._IDENTITY_STRATEGIES's module comment)."""
    assert tuple(s.name for s in rate_limit_module._IDENTITY_STRATEGIES) == (
        "api_key",
        "actor_id",
        "session_id",
    )
    assert tuple(s.prefix for s in rate_limit_module._IDENTITY_STRATEGIES) == (
        "key",
        "actor",
        "session",
    )


def test_identity_for_request_precedence_with_all_four_inputs_present() -> None:
    """When every input is simultaneously present, api_key wins over
    actor_id, session_id, AND host -- the full precedence chain in one call,
    not just pairwise fallbacks."""
    key = "the-key"
    identity = identity_for_request(
        api_key=key,
        actor_id="analyst",
        session_id="ses_1",
        host="198.51.100.10",
    )

    assert identity == "key:" + hash_identity_secret(key)


def test_identity_for_request_empty_string_credentials_fall_through() -> None:
    """An empty-string api_key/actor_id/session_id is treated as absent
    (falsy), matching the earlier ``if api_key:`` truthy checks -- not a
    behavior change introduced by the ordered-strategy refactor."""
    assert (
        identity_for_request(api_key="", actor_id="", session_id="ses_1", host="h")
        == "session:ses_1"
    )
    assert identity_for_request(api_key="", actor_id="", session_id="", host="h") == "host:h"


def test_identity_for_request_custom_hmac_key_changes_hashed_identity() -> None:
    """``hmac_key`` (threaded from SecuritySettings.rate_limit_identity_hmac_key_version
    via interfaces.api.create_app) is actually consulted for the api_key tier."""
    from cs2_analytics_agent.interfaces.rate_limit import identity_hmac_key

    key = "the-key"
    default_identity = identity_for_request(api_key=key, host="h")
    rotated_identity = identity_for_request(
        api_key=key, host="h", hmac_key=identity_hmac_key("v2")
    )

    assert default_identity != rotated_identity
    assert default_identity == "key:" + hash_identity_secret(key)
    assert rotated_identity == "key:" + hash_identity_secret(key, hmac_key=identity_hmac_key("v2"))


# ---------------------------------------------------------------------------
# Route-level integration tests
# ---------------------------------------------------------------------------


def _settings(
    *,
    rate_limit_enabled: bool = True,
    rate_limit_max_requests: int = 2,
    rate_limit_window_seconds: int = 60,
    rate_limit_scope: str = "ask_and_dashboard",
) -> Settings:
    return Settings(
        security=SecuritySettings(
            rate_limit_enabled=rate_limit_enabled,
            rate_limit_max_requests=rate_limit_max_requests,
            rate_limit_window_seconds=rate_limit_window_seconds,
            rate_limit_scope=rate_limit_scope,  # type: ignore[arg-type]
        )
    )


class _DecliningProvider:
    """Declines every question, so an /ask request is a fast 400 with no
    model call."""

    def generate_plan(self, request: PlannerRequest) -> ProviderPlanResponse:
        return ProviderPlanResponse(
            raw_outcome={
                "kind": "refusal",
                "reason": "Outside the approved metric interface.",
                "safety_classification": "unsupported",
            },
            usage=ProviderUsage(provider="ollama_cloud", model="gpt-oss:120b"),
        )


def _app(settings: Settings) -> FastAPI:
    planner = MetricPlanner(
        provider=_DecliningProvider(),
        provider_settings=settings.provider,
    )
    return create_app(settings, planner=planner)


def test_ask_nth_request_returns_429_with_retry_after() -> None:
    client = TestClient(_app(_settings(rate_limit_max_requests=2)))

    first = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})
    second = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})
    third = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})

    assert first.status_code == 400
    assert second.status_code == 400
    assert third.status_code == 429
    assert third.json()["error"]["kind"] == "rate_limited"
    retry_after = third.headers.get("retry-after")
    assert retry_after is not None
    assert int(retry_after) >= 1


def test_ask_rate_limit_window_resets_after_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_now = {"value": 0.0}
    # Patch the real stdlib ``time`` module (the same singleton object
    # ``rate_limit_module`` looked up via its own ``import time``), rather
    # than reaching through ``rate_limit_module.time`` -- a plain
    # module-level `import` is not an explicit re-export under strict
    # mypy, so external code should never treat it as a public attribute.
    monkeypatch.setattr(time, "monotonic", lambda: fake_now["value"])
    client = TestClient(
        _app(_settings(rate_limit_max_requests=1, rate_limit_window_seconds=10))
    )

    first = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})
    fake_now["value"] = 5.0
    still_blocked = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})
    fake_now["value"] = 10.0
    after_reset = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})

    assert first.status_code == 400
    assert still_blocked.status_code == 429
    assert after_reset.status_code == 400


def test_ask_rate_limit_per_identity_isolation_via_actor_id() -> None:
    client = TestClient(_app(_settings(rate_limit_max_requests=1)))

    first_caller = client.post(
        "/ask",
        json={"question": _ASK_REFUSAL_QUESTION, "actor_id": "analyst-one"},
    )
    first_caller_again = client.post(
        "/ask",
        json={"question": _ASK_REFUSAL_QUESTION, "actor_id": "analyst-one"},
    )
    second_caller = client.post(
        "/ask",
        json={"question": _ASK_REFUSAL_QUESTION, "actor_id": "analyst-two"},
    )

    assert first_caller.status_code == 400
    assert first_caller_again.status_code == 429
    assert second_caller.status_code == 400  # distinct identity, own window


def test_rate_limit_disabled_bypasses_check_exactly() -> None:
    client = TestClient(
        _app(_settings(rate_limit_enabled=False, rate_limit_max_requests=1))
    )

    results = [
        client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION}).status_code
        for _ in range(5)
    ]

    # Every request reaches the same (refusal) outcome -- never 429.
    assert results == [400] * 5


def test_dashboard_design_local_host_key_fallback_shares_one_window() -> None:
    """AC: DashboardDesignRequest has no actor_id/session_id, so with no
    supplied credential the identity collapses straight to host -- two
    unauthenticated dashboard requests from the same client share ONE
    window."""
    client = TestClient(_app(_settings(rate_limit_max_requests=1)))

    first = client.post("/dashboards/design", json=_DASHBOARD_NO_MATCH_PAYLOAD)
    second = client.post("/dashboards/design", json=_DASHBOARD_NO_MATCH_PAYLOAD)

    assert first.status_code == 200
    assert second.status_code == 429
    assert second.json()["error"]["kind"] == "rate_limited"


def test_dashboard_design_exempt_when_scope_is_ask_only() -> None:
    client = TestClient(
        _app(_settings(rate_limit_max_requests=1, rate_limit_scope="ask_only"))
    )

    results = [
        client.post("/dashboards/design", json=_DASHBOARD_NO_MATCH_PAYLOAD).status_code
        for _ in range(5)
    ]

    assert results == [200] * 5


def test_ask_still_limited_when_scope_is_ask_only() -> None:
    client = TestClient(
        _app(_settings(rate_limit_max_requests=1, rate_limit_scope="ask_only"))
    )

    first = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})
    second = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})

    assert first.status_code == 400
    assert second.status_code == 429


def test_ask_rate_limit_precedes_semaphore_acquire(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC: on /ask the rate-limit check precedes the concurrency-semaphore
    acquire -- a rate-limited caller must never consume a concurrency slot,
    so the semaphore acquire() must not be called again on the blocking
    request."""
    from threading import BoundedSemaphore

    acquire_calls: list[bool] = []
    original_acquire = BoundedSemaphore.acquire

    def counting_acquire(
        self: BoundedSemaphore, blocking: bool = True, timeout: float | None = None
    ) -> bool:
        acquire_calls.append(True)
        return original_acquire(self, blocking, timeout)

    monkeypatch.setattr(BoundedSemaphore, "acquire", counting_acquire)
    client = TestClient(_app(_settings(rate_limit_max_requests=1)))

    client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})
    calls_after_first = len(acquire_calls)
    blocked = client.post("/ask", json={"question": _ASK_REFUSAL_QUESTION})

    assert blocked.status_code == 429
    # The semaphore was acquired for the FIRST (allowed) request but not
    # again for the rate-limited second request.
    assert len(acquire_calls) == calls_after_first
