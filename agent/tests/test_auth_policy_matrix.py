"""Behavior-identity matrix for the auth-mode policy refactor.

The refactor moved the scattered ``if security.auth_mode == ...`` branching in
``_authorization_error`` / ``_requires_api_key`` into a per-mode strategy
(``_AuthPolicy`` + registry dispatch).  This is a PURE refactor: every
authorize/deny decision must be byte-identical to the pre-refactor logic.

These tests pin that identity two ways:

1. An oracle (``_reference_authorization_status`` / ``_reference_requires_api_key``)
   that is a verbatim replica of the PRE-REFACTOR control flow.  A full matrix of
   {local, api_key, disabled, trusted_local} x {local, remote request}
   x {valid key, valid bearer, wrong key, session cookie, no credential}
   x {local, test, staging, production} x {local_only True/False}
   asserts the refactored ``_authorization_error`` returns the SAME status code
   (or None) as the oracle for every *constructible* combination — combos that
   Settings rejects at construction are unreachable and skipped.

2. A TestClient-level test that the web browser-shell path (POST /web/login,
   /app/, the HttpOnly session cookie, /health) still behaves identically.

The refactored and reference paths share the same leaf helpers
(``_secret_matches``, ``_bearer_token``, ``_request_has_valid_session_cookie``,
``_is_local_request``); the oracle comparison therefore isolates exactly the
control-flow/dispatch that the refactor changed.
"""

from __future__ import annotations

import secrets
from typing import cast

import pytest
from fastapi import HTTPException, Request
from fastapi.testclient import TestClient
from pydantic import SecretStr

from cs2_analytics_agent.interfaces import api as api_interface
from cs2_analytics_agent.interfaces.api import create_app
from cs2_analytics_agent.settings import _DEV_ENVIRONMENTS, SecuritySettings, Settings

_STRONG_KEY = secrets.token_urlsafe(32)

_AUTH_MODES = ("local", "api_key", "disabled", "trusted_local")
_ENVIRONMENTS = ("local", "test", "staging", "production")


# ---------------------------------------------------------------------------
# Minimal request doubles — the auth helpers only read ``client.host`` and
# ``cookies``, so a full Starlette Request is unnecessary.
# ---------------------------------------------------------------------------


class _FakeClient:
    def __init__(self, host: str) -> None:
        self.host = host


class _FakeRequest:
    def __init__(self, host: str | None, cookies: dict[str, str] | None = None) -> None:
        self.client = None if host is None else _FakeClient(host)
        self.cookies = cookies or {}


# ---------------------------------------------------------------------------
# Oracle — a verbatim replica of the PRE-REFACTOR _authorization_error and
# _requires_api_key control flow.  DO NOT refactor these to call the policy
# code; their whole purpose is to be an independent reference.
# ---------------------------------------------------------------------------


def _reference_requires_api_key(settings: Settings) -> bool:
    if settings.security.auth_mode == "api_key":
        return True
    if settings.environment not in _DEV_ENVIRONMENTS:
        return settings.security.auth_mode != "trusted_local"
    return False


def _reference_authorization_status(
    settings: Settings,
    request: Request,
    x_api_key: str | None,
    authorization: str | None,
) -> int | None:
    """Return the status code the ORIGINAL guard would raise, or None if allowed."""
    if _reference_requires_api_key(settings):
        configured = settings.security.api_key
        if configured is None:
            return 500
        supplied = x_api_key or api_interface._bearer_token(authorization)
        if supplied is not None and api_interface._secret_matches(configured, supplied):
            return None
        if api_interface._request_has_valid_session_cookie(settings, request):
            return None
        return 401
    if settings.security.local_only and not api_interface._is_local_request(request):
        return 403
    if settings.security.auth_mode == "disabled":
        return None
    return None


def _refactored_status(
    settings: Settings,
    request: Request,
    x_api_key: str | None,
    authorization: str | None,
) -> int | None:
    error = api_interface._authorization_error(settings, request, x_api_key, authorization)
    if error is None:
        return None
    assert isinstance(error, HTTPException)
    return error.status_code


def _try_build_settings(
    auth_mode: str,
    environment: str,
    local_only: bool,
    key_present: bool,
) -> Settings | None:
    """Construct Settings for the combo, or None when Settings rejects it.

    Combos rejected at construction (e.g. disabled/trusted_local in production,
    or a missing key where one is required) are unreachable by the auth guard,
    so there is no behavior to compare for them.
    """
    api_key = SecretStr(_STRONG_KEY) if key_present else None
    try:
        return Settings(
            environment=environment,  # type: ignore[arg-type]
            security=SecuritySettings(
                auth_mode=auth_mode,  # type: ignore[arg-type]
                api_key=api_key,
                local_only=local_only,
            ),
        )
    except Exception:
        return None


_SETTINGS_COMBOS = [
    (auth_mode, environment, local_only, key_present)
    for auth_mode in _AUTH_MODES
    for environment in _ENVIRONMENTS
    for local_only in (True, False)
    for key_present in (True, False)
]


@pytest.mark.parametrize(
    ("auth_mode", "environment", "local_only", "key_present"),
    _SETTINGS_COMBOS,
    ids=[
        f"{m}-{e}-localonly{int(lo)}-key{int(kp)}"
        for (m, e, lo, kp) in _SETTINGS_COMBOS
    ],
)
def test_authorization_matrix_matches_prerefactor_oracle(
    auth_mode: str,
    environment: str,
    local_only: bool,
    key_present: bool,
) -> None:
    """The refactored guard's decision == the pre-refactor oracle for every combo."""
    settings = _try_build_settings(auth_mode, environment, local_only, key_present)
    if settings is None:
        pytest.skip(
            f"unconstructible: {auth_mode}/{environment}/local_only={local_only}/key={key_present}"
        )

    # _requires_api_key semantics preserved (single source of truth via policy).
    assert api_interface._requires_api_key(settings) == _reference_requires_api_key(settings)

    cookie_name = settings.security.web_session_cookie_name
    valid_cookie: str | None = None
    if settings.security.api_key is not None:
        valid_cookie = api_interface._create_session_cookie(settings)

    # (label, x_api_key, authorization, cookies)
    credentials: list[tuple[str, str | None, str | None, dict[str, str]]] = [
        ("no_credential", None, None, {}),
        ("valid_x_api_key", _STRONG_KEY, None, {}),
        ("valid_bearer", None, f"Bearer {_STRONG_KEY}", {}),
        ("wrong_x_api_key", "not-the-configured-key", None, {}),
    ]
    if valid_cookie is not None:
        credentials.append(("valid_session_cookie", None, None, {cookie_name: valid_cookie}))

    # local host ("testclient" is in _LOCAL_HOSTS) vs a routable remote host.
    hosts = {"local": "testclient", "remote": "198.51.100.10"}

    checked = 0
    for host_label, host in hosts.items():
        for cred_label, x_api_key, authorization, cookies in credentials:
            request = cast(Request, _FakeRequest(host, cookies))
            expected = _reference_authorization_status(settings, request, x_api_key, authorization)
            actual = _refactored_status(settings, request, x_api_key, authorization)
            assert actual == expected, (
                f"MISMATCH mode={auth_mode} env={environment} local_only={local_only} "
                f"key_present={key_present} host={host_label} cred={cred_label}: "
                f"refactored={actual} oracle={expected}"
            )
            checked += 1

    assert checked >= 1


def test_matrix_actually_exercises_reachable_combos() -> None:
    """Guard against the whole matrix silently skipping (all-unconstructible)."""
    constructible = [
        combo for combo in _SETTINGS_COMBOS if _try_build_settings(*combo) is not None
    ]
    modes_seen = {combo[0] for combo in constructible}
    envs_seen = {combo[1] for combo in constructible}
    # Every auth mode must be reachable in at least one environment, and both dev
    # and non-dev environments must be represented (so both the api-key branch and
    # the local-only gate branch are covered).
    assert modes_seen == set(_AUTH_MODES)
    assert {"local", "test"} & envs_seen
    assert {"staging", "production"} & envs_seen


def test_web_login_session_cookie_flow_unchanged_under_api_key_mode() -> None:
    """AC3: POST /web/login validates the API key, sets the HttpOnly cookie, and the
    cookie authorizes /app/ and protected API routes — identical to pre-refactor."""
    key = secrets.token_urlsafe(32)
    settings = Settings(
        environment="local",
        security=SecuritySettings(
            auth_mode="api_key",
            api_key=SecretStr(key),
            local_only=True,
        ),
    )
    client = TestClient(create_app(settings), follow_redirects=False)

    # Unauthenticated shell redirects to the login page.
    pre = client.get("/app/")
    assert pre.status_code == 303
    assert pre.headers["location"] == "/"

    # Wrong key is rejected with 401 and sets no session.
    bad = client.post("/web/login", json={"api_key": "wrong"})
    assert bad.status_code == 401
    assert client.get("/web/session").json()["authenticated"] is False

    # Correct key sets an HttpOnly session cookie.
    login = client.post("/web/login", json={"api_key": key})
    assert login.status_code == 200
    assert login.json()["authenticated"] is True
    set_cookie = login.headers["set-cookie"]
    assert settings.security.web_session_cookie_name in set_cookie
    assert "HttpOnly" in set_cookie

    # The session cookie now authorizes the shell and a protected API route.
    assert client.get("/web/session").json()["authenticated"] is True
    assert client.get("/app/").status_code == 200
    assert client.get("/health").status_code == 200

    # Logout clears the cookie; the protected API returns 401 again.
    assert client.post("/web/logout").status_code == 200
    assert client.get("/web/session").json()["authenticated"] is False
    assert client.get("/health").status_code == 401


def test_auth_guard_precedes_rate_limit_check_on_ask(monkeypatch: pytest.MonkeyPatch) -> None:
    """Row: auth_guard is resolved BEFORE the /ask rate-limit
    dependency. A caller supplying the WRONG credential gets 401 every time
    (never counted toward any rate-limit window), and once the CORRECT
    credential is supplied that identity starts a fresh, independent
    window -- bad-credential noise cannot pre-exhaust a legitimate caller's
    rate-limit budget."""
    key = secrets.token_urlsafe(32)
    settings = Settings(
        environment="local",
        security=SecuritySettings(
            auth_mode="api_key",
            api_key=SecretStr(key),
            local_only=False,
            rate_limit_enabled=True,
            rate_limit_max_requests=1,
            rate_limit_window_seconds=60,
        ),
    )
    client = TestClient(create_app(settings))
    # Rejected at admission (marker run), so no model provider is called.
    payload = {"question": "help me ---- please"}

    bad_first = client.post("/ask", json=payload, headers={"x-api-key": "wrong"})
    bad_second = client.post("/ask", json=payload, headers={"x-api-key": "wrong"})
    assert bad_first.status_code == 401
    assert bad_second.status_code == 401

    good_first = client.post("/ask", json=payload, headers={"x-api-key": key})
    good_second = client.post("/ask", json=payload, headers={"x-api-key": key})
    assert good_first.status_code == 500  # admission reject, not rate-limited
    assert good_second.status_code == 429  # 2nd request under max_requests=1


def test_auth_policy_matrix_unaffected_by_default_rate_limit_enabled() -> None:
    """Row: rate_limit_enabled defaults to True on every Settings
    instance built in this matrix (SecuritySettings() default), yet no
    combo above ever sent enough /ask or /dashboards/design traffic to
    trip a rate-limit window -- confirming the default rate-limit config
    (30 req / 60s) does not interfere with the pre-existing auth-decision
    matrix at the volumes that matrix exercises."""
    settings = Settings(
        environment="local",
        security=SecuritySettings(auth_mode="local", local_only=False),
    )
    assert settings.security.rate_limit_enabled is True
    client = TestClient(create_app(settings))

    result = client.post(
        "/dashboards/design",
        json={
            "question": "Build a dashboard for cafeteria satisfaction survey trends.",
            "audience": "Operations",
            "use_case": "Monthly facilities review",
        },
    )

    assert result.status_code == 200
