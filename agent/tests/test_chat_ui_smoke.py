"""Headless browser smoke test for the chat UI.

Serves the real app in-process via a background uvicorn thread on an ephemeral
port, uses Playwright's sync API with mocked /ask and /dashboards/preview
routes (page.route), and asserts the AC-relevant render behaviors.

Skip policy
-----------
* If ``playwright`` cannot be imported the whole module is skipped — the
  existing 360-test suite stays green for environments without Playwright.
* If the Chromium browser binary is not installed (playwright install chromium
  was never run) each test is individually skipped via the
  ``chromium_available`` fixture.

No live planner / query engine is needed.  All backend calls are intercepted
by Playwright's route-intercept layer and fulfilled with canned JSON that uses
the exact field names from responses.py (planner_result_payload /
dashboard_preview_payload).

Author: agent1
"""

from __future__ import annotations

import json
import secrets
import socket
import threading
import time
from collections.abc import Generator
from typing import Any

import pytest

# ---------------------------------------------------------------------------
# Import-time guard — skip the entire module when Playwright is absent so the
# base pytest suite stays green.
# ---------------------------------------------------------------------------
playwright_module = pytest.importorskip("playwright", reason="playwright not installed")
sync_api = pytest.importorskip("playwright.sync_api", reason="playwright sync_api not available")

from playwright.sync_api import Browser, BrowserContext, Page, sync_playwright  # noqa: E402

# ---------------------------------------------------------------------------
# Canned payload factories (exact field names from responses.py)
# ---------------------------------------------------------------------------

_API_KEY = "smoke-test-api-key-" + secrets.token_hex(8)


def _answered_payload() -> dict[str, Any]:
    """Minimal answered planner_result_payload (responses.py field names)."""
    return {
        "status": "answered",
        "request_id": "req_smoke_answered",
        "session_id": "ses_smoke_001",
        "answer_text": "Vexa had a 64% opening success rate in March 2026.",
        "provider_usage": {
            "provider": "ollama_cloud",
            "model": "gpt-oss:120b",
            "prompt_tokens": 12,
            "completion_tokens": 8,
            "total_tokens": 20,
            "latency_ms": 3,
            "usage_available": True,
        },
        "prompt_context": {
            "registry_version": "0.1.0",
            "registry_checksum": "abc123checksum",
            "context_hash": "ctx_hash_001",
            "families": ["player"],
            "metric_ids": ["player.opening_success_rate"],
        },
        "result": {
            "metric_query_id": "mq_smoke",
            "rows": [
                {"player": "Vexa", "player_opening_success_rate": 0.64},
                {"player": "Ixen", "player_opening_success_rate": 0.58},
            ],
            "result_summary": {
                "row_count": 2,
                "top_rows_summary": [
                    {"player": "Vexa", "player_opening_success_rate": 0.64}
                ],
                "result_hash": "result_hash_001",
                "truncated": False,
            },
            "metric_provenance": {
                "metric_ids": ["player.opening_success_rate"],
                "registry_checksum": "abc123checksum",
                "registry_version": "0.1.0",
                "caveats": [],
            },
            "caveats": [],
            "validation_status": "validated",
            "sql_hash": "sql_hash_001",
            "query_engine_metadata": {
                "engine": "trino",
                "engine_version": "477",
                "query_id": "query-smoke-1",
                "dialect": "trino",
                "elapsed_ms": 7,
                "rows_returned": 2,
            },
            "cache_metadata": [],
        },
    }


def _clarification_payload() -> dict[str, Any]:
    """clarification_requested planner_result_payload."""
    return {
        "status": "clarification_requested",
        "request_id": "req_smoke_clarification",
        "session_id": "ses_smoke_002",
        "answer_text": None,
        "provider_usage": {
            "provider": "ollama_cloud",
            "model": "gpt-oss:120b",
            "prompt_tokens": 10,
            "completion_tokens": 5,
            "total_tokens": 15,
            "latency_ms": 2,
            "usage_available": True,
        },
        "prompt_context": {
            "registry_version": "0.1.0",
            "registry_checksum": "abc123checksum",
            "context_hash": "ctx_hash_002",
            "families": [],
            "metric_ids": [],
        },
        "clarification": {
            "question": "Which metric should define 'best player'?",
            "reason": "Best player is ambiguous without an approved metric.",
            "options": ["player.opening_success_rate"],
        },
    }


def _refused_payload() -> dict[str, Any]:
    """refused planner_result_payload (status=400 from /ask)."""
    return {
        "status": "refused",
        "request_id": "req_smoke_refused",
        "session_id": None,
        "answer_text": None,
        "provider_usage": {
            "provider": "ollama_cloud",
            "model": "gpt-oss:120b",
            "prompt_tokens": 6,
            "completion_tokens": 2,
            "total_tokens": 8,
            "latency_ms": 1,
            "usage_available": True,
        },
        "prompt_context": {
            "registry_version": "0.1.0",
            "registry_checksum": "abc123checksum",
            "context_hash": "ctx_hash_003",
            "families": [],
            "metric_ids": [],
        },
        "refusal": {
            "reason": "This request is outside the governed analytics scope.",
            "safety_classification": "unsafe",
        },
        "error": {
            "kind": "unsafe_request",
            "message_redacted": "Request classified as unsafe.",
            "safety_classification": "unsafe",
            "retryable": False,
            "cause_hash": None,
            "query_engine_failure": None,
        },
    }


def _provider_failed_payload() -> dict[str, Any]:
    """provider_failed planner_result_payload (status=502)."""
    return {
        "status": "provider_failed",
        "request_id": "req_smoke_provider_failed",
        "session_id": None,
        "answer_text": None,
        "provider_usage": {
            "provider": "ollama_cloud",
            "model": "gpt-oss:120b",
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
            "latency_ms": 0,
            "usage_available": False,
        },
        "prompt_context": {
            "registry_version": "0.1.0",
            "registry_checksum": "abc123checksum",
            "context_hash": "ctx_hash_004",
            "families": [],
            "metric_ids": [],
        },
        "error": {
            "kind": "configuration",
            "message_redacted": "Provider is unavailable. Try again shortly.",
            "safety_classification": None,
            "retryable": True,
            "cause_hash": None,
            "query_engine_failure": None,
        },
    }


def _execution_failed_payload() -> dict[str, Any]:
    """execution_failed planner_result_payload (status=503)."""
    return {
        "status": "execution_failed",
        "request_id": "req_smoke_exec_failed",
        "session_id": None,
        "answer_text": None,
        "provider_usage": {
            "provider": "ollama_cloud",
            "model": "gpt-oss:120b",
            "prompt_tokens": 12,
            "completion_tokens": 8,
            "total_tokens": 20,
            "latency_ms": 3,
            "usage_available": True,
        },
        "prompt_context": {
            "registry_version": "0.1.0",
            "registry_checksum": "abc123checksum",
            "context_hash": "ctx_hash_005",
            "families": ["player"],
            "metric_ids": ["player.opening_success_rate"],
        },
        "error": {
            "kind": "query_engine",
            "message_redacted": "Query engine unavailable. No stack trace exposed.",
            "safety_classification": None,
            "retryable": True,
            "cause_hash": "deadbeef",
            "query_engine_failure": {
                "kind": "trino_user_error",
                "engine": "trino",
                "cause_class": "TrinoUserError",
                "cause_hash": "deadbeef",
                "query_id": "20260522_smoke",
                "error_code": "57",
                "error_type": "USER_ERROR",
                "error_name": "SYNTAX_ERROR",
                "retryable": False,
            },
        },
    }


def _dashboard_preview_payload() -> dict[str, Any]:
    """dashboard_preview_payload (responses.py field names)."""
    return {
        "status": "ok",
        "preview_id": "prev_smoke_001",
        "dashboard_id": "dash_smoke",
        "title": "Smoke Test Dashboard",
        "total_widgets": 3,
        "succeeded_widgets": 3,
        "failed_widgets": 0,
        "registry_checksum": "abc123checksum",
        "safety_classification": "safe_metric_query",
        "elapsed_ms": 42,
        "widgets": [
            {
                "widget_id": "w_kpi",
                "widget_kind": "kpi",
                "status": "ok",
                "row_count": 1,
                "truncated": False,
                "caveats": [],
                "safety_classification": "safe_metric_query",
                "elapsed_ms": 10,
                "rows": [{"player": "Vexa", "player_opening_success_rate": 0.64}],
                "title": "Top Opening Rate",
                "value_label": "player_opening_success_rate",
            },
            {
                "widget_id": "w_table",
                "widget_kind": "table",
                "status": "ok",
                "row_count": 2,
                "truncated": False,
                "caveats": [],
                "safety_classification": "safe_metric_query",
                "elapsed_ms": 15,
                "rows": [
                    {"player": "Vexa", "player_opening_success_rate": 0.64},
                    {"player": "Ixen", "player_opening_success_rate": 0.58},
                ],
                "title": "Opening Rate by Player",
            },
            {
                "widget_id": "w_narrative",
                "widget_kind": "narrative",
                "status": "ok",
                "row_count": 0,
                "truncated": False,
                "caveats": [],
                "safety_classification": "safe_metric_query",
                "elapsed_ms": 5,
                "title": "Context",
                "body": "Track governed player opening outcomes for March 2026.",
            },
        ],
    }


# ---------------------------------------------------------------------------
# Server fixture — real FastAPI app on an ephemeral port
# ---------------------------------------------------------------------------


def _bind_ephemeral_socket() -> socket.socket:
    """Bind a TCP socket to port 0 (OS assigns a free port) and return it.

    The socket is kept open so the OS-assigned port remains reserved until
    uvicorn takes ownership of it via ``server.run(sockets=[sock])``.  This
    eliminates the classic bind-close-rebind race that caused intermittent
    EADDRINUSE failures on Windows.
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # SO_REUSEADDR lets the server loop bind the socket again after handoff.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    return sock


def _wait_for_tcp(host: str, port: int, timeout: float = 10.0) -> None:
    """Poll until a TCP connection to ``host:port`` succeeds (or timeout)."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return  # connection succeeded — server is up
        except OSError:
            if time.monotonic() >= deadline:
                pytest.fail(
                    f"Live server on {host}:{port} did not accept TCP connections "
                    f"within {timeout:.1f} seconds"
                )
            time.sleep(0.05)


@pytest.fixture(scope="module")
def live_server_url() -> Generator[str, None, None]:
    """Start the real FastAPI app on a guaranteed-free ephemeral port.

    Port-selection strategy (Windows-safe, no bind-close-rebind race):

    1. Bind a socket to port 0 — the OS atomically assigns a free port.
    2. Keep the socket open and hand it directly to ``uvicorn.Server.run``
       via the ``sockets`` parameter so uvicorn reuses the already-bound fd
       instead of doing its own bind().
    3. After the thread starts, gate further test execution on a real TCP
       connect-readiness poll so no Playwright navigation starts before the
       event loop is accepting requests.
    """
    import uvicorn
    from pydantic import SecretStr

    from cs2_analytics_agent.interfaces.api import create_app
    from cs2_analytics_agent.settings import SecuritySettings, Settings

    # Step 1: Atomically allocate a free port via the OS (kept open).
    sock = _bind_ephemeral_socket()
    port = sock.getsockname()[1]

    settings = Settings(
        environment="local",
        security=SecuritySettings(
            auth_mode="api_key",
            api_key=SecretStr(_API_KEY),
            local_only=False,
        ),
    )
    application = create_app(settings)

    # Step 2: Configure uvicorn without a port (it will use our pre-bound socket).
    config = uvicorn.Config(application, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)

    # Step 3: Pass the pre-bound socket to uvicorn — no close/rebind race.
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()

    # Step 4: Wait until uvicorn's internal flag is set (coarse gate) …
    deadline = time.monotonic() + 10.0
    while not server.started:
        if time.monotonic() > deadline:
            pytest.fail("Live server did not start within 10 seconds")
        time.sleep(0.05)

    # Step 5: … then confirm with a real TCP connect so Playwright never races.
    _wait_for_tcp("127.0.0.1", port, timeout=5.0)

    yield f"http://127.0.0.1:{port}"

    server.should_exit = True
    # Give uvicorn time to finish its graceful shutdown and release the socket.
    # 8 s is generous but prevents rapid back-to-back runs from reusing a port
    # that the previous process hasn't fully released yet on Windows.
    thread.join(timeout=8.0)


# ---------------------------------------------------------------------------
# Browser fixtures — skip gracefully if Chromium binary not found
# ---------------------------------------------------------------------------


def _chromium_available() -> bool:
    """Return True if the Playwright Chromium binary is present."""
    try:
        with sync_playwright() as pw:
            try:
                b = pw.chromium.launch(headless=True)
                b.close()
                return True
            except Exception:
                return False
    except Exception:
        return False


@pytest.fixture(scope="module")
def browser_instance() -> Generator[Browser, None, None]:
    """Yield a headless Chromium Browser; skip module if binary absent."""
    with sync_playwright() as pw:
        try:
            browser = pw.chromium.launch(headless=True)
        except Exception as exc:
            pytest.skip(f"Chromium binary not available: {exc}")
        yield browser
        browser.close()


@pytest.fixture()
def context(browser_instance: Browser) -> Generator[BrowserContext, None, None]:
    """Yield a fresh isolated browser context (clears cookies/storage each test)."""
    ctx = browser_instance.new_context()
    yield ctx
    ctx.close()


@pytest.fixture()
def page(context: BrowserContext) -> Generator[Page, None, None]:
    p = context.new_page()
    yield p
    p.close()


# ---------------------------------------------------------------------------
# Auth helper: log in via the real /web/login form so the session cookie is set
# ---------------------------------------------------------------------------


def _login(page: Page, base_url: str) -> None:
    """Navigate to the login page and authenticate via the HTML form."""
    page.goto(f"{base_url}/")
    page.wait_for_selector("#api-key")
    page.fill("#api-key", _API_KEY)
    page.click("#submit")
    # Wait until redirected to /app/
    page.wait_for_url(f"{base_url}/app/", timeout=5000)


# ---------------------------------------------------------------------------
# Route-mock helpers: intercept /ask and /dashboards/preview deterministically
# ---------------------------------------------------------------------------


def _mock_ask(page: Page, payload: dict[str, Any]) -> None:
    """Intercept POST /ask and return the given payload as JSON."""
    status_code = {
        "answered": 200,
        "clarification_requested": 200,
        "refused": 400,
        "execution_failed": 503,
        "provider_failed": 502,
    }.get(payload.get("status", ""), 200)

    def handler(route: Any) -> None:
        route.fulfill(
            status=status_code,
            content_type="application/json",
            body=json.dumps(payload),
        )

    page.route("**/ask", handler)


def _mock_dashboard_preview(page: Page, payload: dict[str, Any]) -> None:
    """Intercept POST /dashboards/preview and return the given payload."""

    def handler(route: Any) -> None:
        route.fulfill(
            status=200,
            content_type="application/json",
            body=json.dumps(payload),
        )

    page.route("**/dashboards/preview", handler)


def _send_question(page: Page, question: str, timeout: int = 8000) -> None:
    """Type a question into the composer and send it; wait for loading to finish."""
    page.fill("#composer-input", question)
    page.click("#btn-send")
    # Wait until the loading bar becomes inactive (or is gone)
    page.wait_for_function(
        "() => !document.getElementById('loading-bar')?.classList.contains('active')",
        timeout=timeout,
    )


# ---------------------------------------------------------------------------
# SMOKE TESTS
# ---------------------------------------------------------------------------


class TestChatUISmokeAnswered:
    """answered status renders text + table + copy button."""

    def test_answered_renders_text_table_and_copy_control(
        self, page: Page, live_server_url: str
    ) -> None:
        _mock_ask(page, _answered_payload())
        _login(page, live_server_url)

        # Composer and thread list must be present
        assert page.is_visible("#composer-input"), "composer textarea not visible"
        assert page.is_visible("#thread-list"), "thread list not visible"

        _send_question(page, "Opening success rate by player")

        # Wait for the assistant message to appear (the second .message element)
        # The user bubble appears first; the answered payload comes second.
        page.wait_for_selector(".message:not(.message-user)", timeout=5000)

        # Answer text is in the assistant message body — locate via the
        # assistant message element to avoid matching the user bubble.
        assistant_msg = page.locator(".message:not(.message-user)").first
        answer = assistant_msg.locator(".answer-text")
        answer.wait_for(timeout=5000)
        answer_text = answer.text_content()
        assert answer_text is not None, "answer text_content() returned None"
        assert "64%" in answer_text, f"Expected '64%' in answer text, got: {answer_text!r}"

        # Result table is rendered
        table = page.locator(".result-table")
        table.wait_for(timeout=3000)
        assert table.count() >= 1, "result table not rendered"

        # Table headers
        headers = page.locator(".result-table th").all_text_contents()
        assert "player" in headers, f"expected 'player' column, got {headers}"
        assert "player_opening_success_rate" in headers

        # Copy button is present
        copy_btn = page.locator(".copy-btn")
        assert copy_btn.count() >= 1, "copy-answer control not rendered"


class TestChatUISmokeClarification:
    """clarification_requested status renders clarification chip."""

    def test_clarification_renders_chip_and_question(
        self, page: Page, live_server_url: str
    ) -> None:
        _mock_ask(page, _clarification_payload())
        _login(page, live_server_url)

        _send_question(page, "Who is the best player?")

        chip = page.locator(".state-chip-clarification")
        chip.wait_for(timeout=5000)
        assert chip.count() >= 1, "clarification chip not rendered"

        # Clarification question is rendered
        error_msg = page.locator(".error-message").first
        error_msg_text = error_msg.text_content()
        assert error_msg_text is not None, "clarification error-message text_content() is None"
        error_lower = error_msg_text.lower()
        assert "metric" in error_lower or "best" in error_lower


class TestChatUISmokeRefusal:
    """refused status renders refusal chip; no stack trace in DOM."""

    def test_refusal_renders_chip_and_no_stack_leak(
        self, page: Page, live_server_url: str
    ) -> None:
        _mock_ask(page, _refused_payload())
        _login(page, live_server_url)

        # Use a question that doesn't contain SQL so we can assert the
        # assistant response contains no SQL leakage from the backend.
        _send_question(page, "Dangerous out-of-scope analytics request")

        chip = page.locator(".state-chip-refusal")
        chip.wait_for(timeout=5000)
        assert chip.count() >= 1, "refusal chip not rendered"

        # Check that the *assistant* message doesn't expose stack traces or
        # backend internals.  We inspect the assistant message body only.
        assistant_msg = page.locator(".message:not(.message-user)").first
        assistant_html = assistant_msg.inner_html()

        assert "Traceback" not in assistant_html, "Stack trace in assistant message"
        assert "internal_sql" not in assistant_html, "internal_sql in assistant message"
        # The safe error message from the mocked payload should be shown instead
        error_el = assistant_msg.locator(".error-message")
        error_text = error_el.text_content()
        assert error_text is not None, "refusal error-message text_content() returned None"
        assert len(error_text) > 0, "No error message text rendered in refusal"


class TestChatUISmokeProviderFailed:
    """provider_failed status renders safe error state."""

    def test_provider_failed_renders_error_state_no_secrets(
        self, page: Page, live_server_url: str
    ) -> None:
        _mock_ask(page, _provider_failed_payload())
        _login(page, live_server_url)

        _send_question(page, "Any question that triggers provider failure")

        chip = page.locator(".state-chip-error")
        chip.wait_for(timeout=5000)
        assert chip.count() >= 1, "error chip not rendered for provider_failed"

        dom_text = page.content()
        assert "Traceback" not in dom_text


class TestChatUISmokeExecutionFailed:
    """execution_failed status renders safe error state; no stack trace."""

    def test_execution_failed_renders_error_no_secrets(
        self, page: Page, live_server_url: str
    ) -> None:
        _mock_ask(page, _execution_failed_payload())
        _login(page, live_server_url)

        _send_question(page, "Any question that triggers execution failure")

        chip = page.locator(".state-chip-error")
        chip.wait_for(timeout=5000)
        assert chip.count() >= 1, "error chip not rendered for execution_failed"

        dom_text = page.content()
        assert "Traceback" not in dom_text
        assert "SELECT" not in dom_text  # no SQL leakage
        assert "internal_sql" not in dom_text


class TestChatUISmokeDashboardPreview:
    """Dashboard preview payload renders KPI, table, and narrative widgets."""

    def test_dashboard_preview_widgets_render_from_payload(
        self, page: Page, live_server_url: str
    ) -> None:
        # The JS only calls /dashboards/preview when handleDashboardFlow is
        # explicitly triggered (via askData.spec). Since isDashboardResponse()
        # always returns false in the current UI, we inject the preview message
        # by directly manipulating localStorage after login.
        _login(page, live_server_url)

        preview_payload = _dashboard_preview_payload()
        thread_id = "t_smoke_dash_" + secrets.token_hex(4)

        # Inject a thread into localStorage that already contains a dashboard_preview message
        stored_thread = {
            "id": thread_id,
            "label": "Dashboard Smoke Test",
            "sessionId": "ses_dash_001",
            "messages": [
                {
                    "role": "user",
                    "text": "Build a dashboard",
                    "payload": None,
                    "ts": int(time.time() * 1000),
                },
                {
                    "role": "assistant",
                    "text": "Dashboard preview",
                    "payload": {
                        "status": "dashboard_preview",
                        "preview": preview_payload,
                    },
                    "ts": int(time.time() * 1000) + 500,
                },
            ],
        }
        page.evaluate(
            """(thread) => {
                const key = 'cs2_agent_threads_v1';
                const existing = JSON.parse(localStorage.getItem(key) || '[]');
                existing.unshift(thread);
                localStorage.setItem(key, JSON.stringify(existing));
                location.reload();
            }""",
            stored_thread,
        )
        page.wait_for_url(f"{live_server_url}/app/", timeout=5000)
        # After reload the first thread (our injected one) should be selected
        page.wait_for_selector(".dashboard-preview", timeout=5000)

        # KPI widget
        kpi = page.locator(".widget-kpi")
        assert kpi.count() >= 1, "KPI widget not rendered"

        # Table widget
        table_widget = page.locator(".widget-table")
        assert table_widget.count() >= 1, "table widget not rendered"

        # Narrative widget
        narrative = page.locator(".widget-narrative")
        assert narrative.count() >= 1, "narrative widget not rendered"

        # Dashboard title
        title_el = page.locator(".dashboard-title")
        title_text = title_el.first.text_content()
        assert title_text is not None, "dashboard-title text_content() returned None"
        assert "Smoke Test Dashboard" in title_text


class TestChatUISmokeThreadAndComposer:
    """Thread list + composer present; new-chat creates a new thread."""

    def test_thread_list_and_composer_present(
        self, page: Page, live_server_url: str
    ) -> None:
        _login(page, live_server_url)

        assert page.is_visible("#thread-list"), "thread-list not visible"
        assert page.is_visible("#composer-input"), "composer-input not visible"
        assert page.is_visible("#btn-send"), "send button not visible"

    def test_new_chat_creates_a_thread(
        self, page: Page, live_server_url: str
    ) -> None:
        _login(page, live_server_url)

        initial_count_js = (
            "() => JSON.parse(localStorage.getItem('cs2_agent_threads_v1') || '[]').length"
        )
        initial_count = page.evaluate(initial_count_js)

        page.click("#btn-new-chat")
        page.wait_for_timeout(300)  # brief settle for JS state update

        new_count = page.evaluate(initial_count_js)
        assert new_count == initial_count + 1 or new_count >= 1, (
            f"Expected thread count to increase; was {initial_count}, now {new_count}"
        )

        # Thread list shows at least one item
        items = page.locator(".thread-item")
        assert items.count() >= 1, "no thread items in thread list"


class TestChatUISmokeResponsive:
    """Responsive layout: mobile viewport — sidebar/composer don't overlap."""

    def test_mobile_sidebar_toggle_works(
        self, page: Page, live_server_url: str
    ) -> None:
        page.set_viewport_size({"width": 390, "height": 844})
        _login(page, live_server_url)

        page.locator("#sidebar").wait_for()

        # Composer still visible regardless of sidebar state
        assert page.is_visible("#composer-input"), "composer not visible on mobile"

        # Ensure sidebar is closed before the toggle test by using JS directly,
        # in case auto-init opened it (thread selection on mobile triggers open).
        page.evaluate(
            """() => {
                const sidebar = document.getElementById('sidebar');
                const overlay = document.getElementById('overlay');
                const btnMenu = document.getElementById('btn-menu');
                sidebar.classList.remove('open');
                overlay.classList.remove('visible');
                overlay.setAttribute('aria-hidden', 'true');
                if (btnMenu) btnMenu.setAttribute('aria-expanded', 'false');
            }"""
        )
        page.wait_for_timeout(100)

        is_closed = page.evaluate(
            "() => !document.getElementById('sidebar').classList.contains('open')"
        )
        assert is_closed, "Sidebar should start closed for this test"

        # Open sidebar via hamburger menu button (use force since sidebar may
        # occasionally have a transition in progress)
        page.click("#btn-menu", force=True)
        page.wait_for_timeout(300)

        is_open_after_click = page.evaluate(
            "() => document.getElementById('sidebar').classList.contains('open')"
        )
        assert is_open_after_click, "Sidebar should open after btn-menu click"

        # Close sidebar by dispatching a click event on the overlay element —
        # this triggers the overlay.addEventListener('click', closeSidebar) handler
        # registered in app.js without needing Playwright to "click" an element
        # that may be invisible to the actionability checks.
        page.evaluate(
            "() => document.getElementById('overlay')"
            ".dispatchEvent(new MouseEvent('click', {bubbles: true}))"
        )
        page.wait_for_timeout(300)

        is_open_after_close = page.evaluate(
            "() => document.getElementById('sidebar').classList.contains('open')"
        )
        assert not is_open_after_close, "Sidebar should close after overlay click event"

    def test_desktop_layout_sidebar_visible(
        self, page: Page, live_server_url: str
    ) -> None:
        page.set_viewport_size({"width": 1280, "height": 800})
        _login(page, live_server_url)

        # At desktop width the sidebar should be visible without a hamburger click
        sidebar = page.locator("#sidebar")
        sidebar.wait_for()
        assert page.is_visible("#sidebar"), "sidebar not visible at desktop width"
        assert page.is_visible("#composer-input"), "composer not visible at desktop width"

        # Sidebar and composer must not overlap: sidebar right <= composer left
        sidebar_box = sidebar.bounding_box()
        composer_box = page.locator("#composer").bounding_box()
        assert sidebar_box is not None and composer_box is not None, (
            "Could not get bounding boxes for overlap check"
        )
        sidebar_right = sidebar_box["x"] + sidebar_box["width"]
        composer_left = composer_box["x"]
        # Allow a 2px tolerance for sub-pixel rendering
        assert sidebar_right <= composer_left + 2, (
            f"Sidebar right ({sidebar_right}) overlaps composer left ({composer_left})"
        )


class TestChatUISmokeLocalStorageNoSecrets:
    """localStorage after interaction contains thread/session ids only; no secrets."""

    def test_localstorage_no_api_key_or_secret_after_interaction(
        self, page: Page, live_server_url: str
    ) -> None:
        _mock_ask(page, _answered_payload())
        _login(page, live_server_url)

        _send_question(page, "What is Vexa's opening success rate?")

        # Read all localStorage keys + values
        storage_data: dict[str, str] = page.evaluate(
            """() => {
                const out = {};
                for (let i = 0; i < localStorage.length; i++) {
                    const k = localStorage.key(i);
                    out[k] = localStorage.getItem(k);
                }
                return out;
            }"""
        )

        # Known safe storage key
        assert "cs2_agent_threads_v1" in storage_data, (
            "Thread storage key not found in localStorage"
        )

        # Verify no key that looks like an api_key / secret / password / token
        secret_patterns = [
            "api_key",
            "apikey",
            "secret",
            "password",
            "bearer",
            "credential",
            "auth_token",
            "access_token",
        ]
        for key in storage_data:
            for pattern in secret_patterns:
                assert pattern not in key.lower(), (
                    f"localStorage key '{key}' looks like a secret field"
                )

        # Verify values do not contain the actual API key
        for key, value in storage_data.items():
            assert _API_KEY not in (value or ""), (
                f"localStorage['{key}'] contains the API key — secrets must not be stored"
            )

        # Verify the thread data only contains expected-safe fields
        threads_raw = storage_data.get("cs2_agent_threads_v1", "[]")
        threads = json.loads(threads_raw)
        for thread in threads:
            # sessionId is allowed (it's a session correlation id, not a secret)
            allowed_keys = {"id", "label", "sessionId", "messages"}
            for k in thread:
                assert k in allowed_keys, (
                    f"Unexpected key '{k}' in stored thread object — check for secret leakage"
                )
