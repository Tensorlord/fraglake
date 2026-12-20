"""Slack failure alerts for DAG runs and tasks.

Sends messages to the Slack workspace via the ``SLACK_WEBHOOK_URL`` incoming
webhook (VPS host secret ``/etc/cs-platform/slack.env``, injected into all
airflow services via compose ``env_file`` with ``required: false``). A missing
webhook URL turns the callbacks into logged no-ops so non-VPS launches keep
working without alerting. The module imports safely outside Airflow (only
``requests``, already in the image).

Slack does not push plain channel messages to mobile -- set
``SLACK_ALERT_MENTION`` (e.g. ``<!here>`` or ``<@U12345678>``, the latter from
Slack profile -> More -> Copy member ID) to prepend a mention so failures
trigger a phone notification. Unset by default.

Airflow 3.0.2 callback semantics (verified against the installed source):

- Task-level ``on_failure_callback`` (set in ``default_args``): executes in the
  worker, called with the full task context dict (``dag``, ``dag_run``,
  ``task_instance``/``ti``). Fires when a task instance ends in ``failed`` --
  i.e. after the DAG's retries are exhausted.
- DAG-level ``on_failure_callback`` (set on the ``DAG(...)`` object): executes
  in the dag-processor, called with a minimal context dict containing only
  ``dag``, ``run_id`` and ``reason``. Fires when a DAG run is marked failed
  (task_failure / timeout).
"""

from __future__ import annotations

import logging
import os

import requests

logger = logging.getLogger(__name__)

_WEBHOOK_ENV = "SLACK_WEBHOOK_URL"
_MENTION_ENV = "SLACK_ALERT_MENTION"
_BASE_URL_ENV = "AIRFLOW__WEBSERVER__BASE_URL"
_DEFAULT_BASE_URL = "http://localhost:8080"


def _webhook_url() -> str | None:
    url = os.getenv(_WEBHOOK_ENV, "").strip()
    if not url:
        logger.warning("%s is not set; skipping Slack alert", _WEBHOOK_ENV)
        return None
    return url


def send_slack_message(text: str) -> None:
    """POST ``text`` to the Slack incoming webhook. No-op when unconfigured.

    Request failures are logged, never raised -- an alerting hiccup must not
    mask the failure it was reporting. The webhook URL is a secret and the
    exception's message and traceback can carry it, so the log line holds only
    the exception type and the HTTP status.
    """
    url = _webhook_url()
    if url is None:
        return
    mention = os.getenv(_MENTION_ENV, "").strip()
    if mention:
        text = f"{mention} {text}"
    try:
        response = requests.post(url, json={"text": text}, timeout=10)
        response.raise_for_status()
        logger.info("Slack alert sent: %s", text.splitlines()[0] if text else "(empty)")
    except Exception as exc:
        # Every exception: one that escaped would be logged by Airflow with its traceback.
        status = getattr(getattr(exc, "response", None), "status_code", None)
        logger.error("Failed to send Slack alert: %s (HTTP status %s)", type(exc).__name__, status)


def _task_log_url(dag_id: str, run_id: str, task_id: str) -> str:
    base_url = os.getenv(_BASE_URL_ENV, _DEFAULT_BASE_URL).rstrip("/")
    return f"{base_url}/dags/{dag_id}/runs/{run_id}/tasks/{task_id}/logs"


def notify_task_failure(context: dict) -> None:
    """Task-level ``on_failure_callback``: alert when a task instance fails.

    Receives the full task context. Kept defensive about attribute shape so a
    context change never breaks the DAG -- alerting should degrade to a log
    line, not an error.
    """
    dag = context.get("dag")
    dag_id = getattr(dag, "dag_id", None) or context.get("dag_id", "unknown_dag")
    ti = context.get("task_instance") or context.get("ti")
    task_id = getattr(ti, "task_id", None) or context.get("task_id", "unknown_task")
    dag_run = context.get("dag_run")
    run_id = getattr(dag_run, "run_id", None) or context.get("run_id", "unknown_run")
    execution_date = getattr(dag_run, "execution_date", None) or context.get("execution_date")

    lines = [f":red_circle: *Task failed* `{dag_id}`", f"Task: `{task_id}`", f"Run: `{run_id}`"]
    if execution_date:
        lines.append(f"Execution date: `{execution_date}`")
    lines.append(f"Logs: {_task_log_url(dag_id, run_id, task_id)}")
    send_slack_message("\n".join(lines))


def notify_dag_failure(context: dict) -> None:
    """DAG-level ``on_failure_callback``: alert when a DAG run is marked failed.

    Airflow 3.0.2 passes a minimal context: ``{"dag": ..., "run_id": ...,
    "reason": ...}``.
    """
    dag = context.get("dag")
    dag_id = getattr(dag, "dag_id", None) or context.get("dag_id", "unknown_dag")
    run_id = context.get("run_id", "unknown_run")
    reason = context.get("reason", "dag_run_failed")
    send_slack_message(f":x: *DAG run failed* `{dag_id}`\nRun: `{run_id}`\nReason: `{reason}`")
