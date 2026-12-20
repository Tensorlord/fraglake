"""Unit tests for tasks.shared.slack_alerts (no Airflow, no network)."""

import logging
import sys
from pathlib import Path

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dags"))

from tasks.shared import slack_alerts  # noqa: E402


@pytest.fixture(autouse=True)
def _no_webhook_env(monkeypatch):
    """Tests never reach a real webhook; each test sets its own env."""
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    monkeypatch.delenv("SLACK_ALERT_MENTION", raising=False)


def _fake_ok_post(captured: dict):
    def _post(url, json, timeout):
        captured["url"] = url
        captured["json"] = json
        captured["timeout"] = timeout
        return type("R", (), {"raise_for_status": lambda self: None})()

    return _post


def test_send_slack_message_posts_json_text(monkeypatch):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T/CHANNEL")
    captured = {}
    monkeypatch.setattr(requests, "post", _fake_ok_post(captured))

    slack_alerts.send_slack_message("hello")

    assert captured == {
        "url": "https://hooks.slack.com/services/T/CHANNEL",
        "json": {"text": "hello"},
        "timeout": 10,
    }


def test_send_slack_message_prepends_mention(monkeypatch):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T/CHANNEL")
    monkeypatch.setenv("SLACK_ALERT_MENTION", "<@U0123ABC>")
    captured = {}
    monkeypatch.setattr(requests, "post", _fake_ok_post(captured))

    slack_alerts.send_slack_message("hello")

    assert captured["json"]["text"] == "<@U0123ABC> hello"


def test_send_slack_message_noop_without_webhook_env(monkeypatch, caplog):
    def _post(*args, **kwargs):
        raise AssertionError("must not POST without a webhook URL")

    monkeypatch.setattr(requests, "post", _post)

    with caplog.at_level(logging.WARNING):
        slack_alerts.send_slack_message("hello")

    assert "SLACK_WEBHOOK_URL is not set" in caplog.text


def test_send_slack_message_request_failure_is_logged_not_raised(monkeypatch, caplog):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T/CHANNEL")

    def _post(*args, **kwargs):
        raise requests.RequestException("boom")

    monkeypatch.setattr(requests, "post", _post)

    with caplog.at_level(logging.ERROR):
        slack_alerts.send_slack_message("hello")  # must not raise

    assert "Failed to send Slack alert" in caplog.text


_SECRET_WEBHOOK_PATH = "/services/T000/B000/secret-token"
_SECRET_WEBHOOK_URL = "https://hooks.slack.com" + _SECRET_WEBHOOK_PATH


def _rejected_post(url, json, timeout):
    """A real response: ``raise_for_status`` puts the URL into its error."""
    response = requests.Response()
    response.status_code = 404
    response.url = url
    return response


def _unreachable_post(url, json, timeout):
    raise requests.ConnectionError(f"Max retries exceeded with url: {_SECRET_WEBHOOK_PATH}")


def _unwrapped_error_post(url, json, timeout):
    raise ValueError(f"not a requests exception: {url}")


@pytest.mark.parametrize(
    ("post", "logged"),
    [
        (_rejected_post, "HTTPError (HTTP status 404)"),
        (_unreachable_post, "ConnectionError (HTTP status None)"),
        (_unwrapped_error_post, "ValueError (HTTP status None)"),
    ],
)
def test_send_slack_message_failure_log_has_no_webhook_url(monkeypatch, caplog, post, logged):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", _SECRET_WEBHOOK_URL)
    monkeypatch.setattr(requests, "post", post)

    with caplog.at_level(logging.DEBUG, logger=slack_alerts.__name__):
        slack_alerts.send_slack_message("hello")  # must not raise

    assert f"Failed to send Slack alert: {logged}" in caplog.text
    assert _SECRET_WEBHOOK_PATH not in caplog.text


class _Dag:
    dag_id = "test_dag"


class _Ti:
    task_id = "test_task"


class _DagRun:
    run_id = "scheduled__2026-08-16T00:00:00+00:00"
    execution_date = "2026-08-16T00:00:00+00:00"


def test_notify_task_failure_formats_full_context(monkeypatch):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T/CHANNEL")
    captured = {}
    monkeypatch.setattr(requests, "post", _fake_ok_post(captured))

    slack_alerts.notify_task_failure(
        {"dag": _Dag(), "task_instance": _Ti(), "ti": _Ti(), "dag_run": _DagRun()}
    )

    text = captured["json"]["text"]
    assert "test_dag" in text and "test_task" in text and "scheduled__2026-08-16" in text
    assert "/dags/test_dag/runs/scheduled__2026-08-16T00:00:00+00:00/tasks/test_task/logs" in text


def test_notify_task_failure_tolerates_minimal_context(monkeypatch):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T/CHANNEL")
    captured = {}
    monkeypatch.setattr(requests, "post", _fake_ok_post(captured))

    slack_alerts.notify_task_failure({})  # must not raise

    text = captured["json"]["text"]
    assert "unknown_dag" in text and "unknown_task" in text


def test_notify_dag_failure_formats_minimal_context(monkeypatch):
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T/CHANNEL")
    captured = {}
    monkeypatch.setattr(requests, "post", _fake_ok_post(captured))

    slack_alerts.notify_dag_failure({"dag": _Dag(), "run_id": "manual__1", "reason": "task_failure"})

    text = captured["json"]["text"]
    assert "test_dag" in text and "manual__1" in text and "task_failure" in text
