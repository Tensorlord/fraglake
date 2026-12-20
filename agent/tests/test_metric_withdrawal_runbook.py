"""Regression test for the metric-withdrawal procedure.

See ``docs/metric-withdrawal-runbook.md`` for the operator-facing runbook this
test backs. The runbook documents withdrawal as *demotion*: flip a metric's
``acceptance.status`` from ``accepted`` to ``staged`` in ``metrics.yaml``.

This module simulates exactly that demotion (reusing the same
``patch.object(DEFAULT_METRICS, ...)`` + ``reset_registry_cache()`` pattern
``tests/test_registry_checksum_pin.py`` uses for the equivalent tamper test)
and then proves, against the REAL production code behind each surface -- not
a reimplementation of it -- that the demoted metric is unreachable from every
governed surface under the default ``include_staged_metrics=False``:

  1. GET /metrics            (API)
  2. GET /metrics/{name}     (API)
  3. `cs2-agent metrics list`      (CLI)
  4. `cs2-agent metrics explain`   (CLI)
  5. MCP `list_metrics`
  6. MCP `explain_metric`
  7. MCP `metric_catalog_resource`
  8. MCP `metric_examples_resource`
  9. The planner's scoped-context selection (what feeds the LLM prompt)

It also encodes the known gap documented in the runbook's "eval hole"
section: ``evals.runner.run_eval_suite`` always builds its planner with
``include_staged_metrics=True``, so a demoted metric stays reachable there
and the mocked eval suite keeps reporting ``"status": "pass"`` even though
every surface above has gone dark for that same metric.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

import cs2_semantic_registry.registry as _reg_module
from cs2_analytics_agent.composition import build_planner
from cs2_analytics_agent.evals.runner import MockMetricResultExecutor, run_eval_suite
from cs2_analytics_agent.interfaces.api import create_app
from cs2_analytics_agent.interfaces.cli import app as cli_app
from cs2_analytics_agent.interfaces.mcp import SafeMetricMcpTools
from cs2_analytics_agent.planner import MetricPlanner
from cs2_analytics_agent.settings import Settings
from cs2_semantic_registry import get_registry, reset_registry_cache
from cs2_semantic_registry.catalog import DEFAULT_METRICS

# The metric demoted (accepted -> staged) for every test in this module,
# mirroring the runbook's Section 2 procedure. Chosen because it is queried
# by name in the golden eval suite (evals/datasets.py), which is what makes
# the AC6 "eval gate still reports it" assertion meaningful rather than
# vacuous.
_DEMOTED_METRIC_ID = "player.opening_success_rate"

# A question whose keywords match _DEMOTED_METRIC_ID's synonyms/description
# (see data/registry/metrics.yaml) -- used to exercise the planner's real
# keyword-scoped context selection, the same path MetricPlanner._ask_impl
# uses in production, rather than an explicit-metric-name lookup.
_MATCHING_QUESTION = "Who had the best opening success rate since 2026-03-01?"


def _demote_to_staged(metric_id: str) -> tuple[dict[str, Any], ...]:
    """Return a copy of DEFAULT_METRICS with ``metric_id`` flipped accepted -> staged."""
    tampered: list[dict[str, Any]] = []
    demoted = False
    for metric in DEFAULT_METRICS:
        if metric["id"] == metric_id:
            acceptance = dict(metric["acceptance"])
            assert acceptance.get("status") == "accepted", (
                f"expected {metric_id} to start accepted so this test exercises a real demotion"
            )
            acceptance["status"] = "staged"
            tampered.append({**metric, "acceptance": acceptance})
            demoted = True
        else:
            tampered.append(metric)
    assert demoted, f"{metric_id} was not found in DEFAULT_METRICS"
    return tuple(tampered)


@pytest.fixture
def demoted_registry() -> Iterator[str]:
    """Patch the module-level catalog so get_registry() sees the demotion.

    Yields the demoted metric id. Uses ``patch.object`` (not a permanent
    mutation) so ``_verify_default_registry_checksum_pin`` correctly skips the
    boot-time pin check for this non-canonical catalog (see
    test_registry_checksum_pin.py::test_pin_check_skips_a_monkeypatched_non_canonical_catalog),
    and so the real packaged catalog is restored for every other test.
    """
    tampered_metrics = _demote_to_staged(_DEMOTED_METRIC_ID)
    with patch.object(_reg_module, "DEFAULT_METRICS", tampered_metrics):
        reset_registry_cache()
        try:
            yield _DEMOTED_METRIC_ID
        finally:
            reset_registry_cache()


# ---------------------------------------------------------------------------
# Surface 1-2: HTTP API
# ---------------------------------------------------------------------------


def test_api_metrics_list_hides_demoted_metric(demoted_registry: str) -> None:
    client = TestClient(create_app(Settings()))

    response = client.get("/metrics")

    ids = {metric["id"] for metric in response.json()["metrics"]}
    assert demoted_registry not in ids


def test_api_metrics_explain_rejects_demoted_metric(demoted_registry: str) -> None:
    client = TestClient(create_app(Settings()))

    response = client.get(f"/metrics/{demoted_registry}")

    assert response.status_code == 404
    body = response.json()
    assert body["error"]["kind"] == "unsupported_metric"
    assert demoted_registry in body["error"]["message_redacted"]


# ---------------------------------------------------------------------------
# Surface 3-4: CLI
# ---------------------------------------------------------------------------


def test_cli_metrics_list_hides_demoted_metric(demoted_registry: str) -> None:
    runner = CliRunner()

    result = runner.invoke(cli_app, ["metrics", "list"])

    assert result.exit_code == 0
    assert demoted_registry not in result.output


def test_cli_metrics_explain_rejects_demoted_metric(demoted_registry: str) -> None:
    runner = CliRunner()

    result = runner.invoke(cli_app, ["metrics", "explain", demoted_registry])

    assert result.exit_code == 2
    assert demoted_registry in result.output
    assert "staged and unavailable for production planning" in result.output


# ---------------------------------------------------------------------------
# Surface 5-8: MCP
# ---------------------------------------------------------------------------


def _mcp_tools(settings: Settings) -> SafeMetricMcpTools:
    return SafeMetricMcpTools(
        settings=settings,
        executor=MockMetricResultExecutor(settings),
        registry=get_registry(),
    )


def test_mcp_list_metrics_hides_demoted_metric(demoted_registry: str) -> None:
    tools = _mcp_tools(Settings())

    payload = tools.list_metrics()

    ids = {metric["id"] for metric in payload["metrics"]}
    assert demoted_registry not in ids


def test_mcp_explain_metric_rejects_demoted_metric(demoted_registry: str) -> None:
    tools = _mcp_tools(Settings())

    payload = tools.explain_metric(demoted_registry)

    assert payload["status"] == "error"
    assert payload["error"]["kind"] == "unsupported_metric"
    assert demoted_registry in payload["error"]["message_redacted"]


def test_mcp_metric_catalog_resource_hides_demoted_metric(demoted_registry: str) -> None:
    tools = _mcp_tools(Settings())

    payload = json.loads(tools.metric_catalog_resource())

    ids = {metric["id"] for metric in payload["metrics"]}
    assert demoted_registry not in ids


def test_mcp_metric_examples_resource_hides_demoted_metric(demoted_registry: str) -> None:
    tools = _mcp_tools(Settings())

    payload = json.loads(tools.metric_examples_resource())

    ids = {example["metric_id"] for example in payload["examples"]}
    assert demoted_registry not in ids


# ---------------------------------------------------------------------------
# Surface 9: the planner
# ---------------------------------------------------------------------------


def test_planner_scoped_context_hides_demoted_metric_by_default(demoted_registry: str) -> None:
    registry = get_registry()
    planner = MetricPlanner(registry=registry)
    assert planner.include_staged_metrics is False

    prompt_context, _ = planner.context_selector.select(
        _MATCHING_QUESTION,
        registry=planner.registry,
        include_staged=planner.include_staged_metrics,
        limit=planner.scoped_context_limit,
    )

    ids = {metric.id for metric in prompt_context.metrics}
    assert demoted_registry not in ids


# ---------------------------------------------------------------------------
# The eval hole (AC3 / AC6): the eval gate does NOT go dark for a demoted
# metric, because evals.runner.run_eval_suite always overrides
# include_staged_metrics=True when it builds its planner. Verified two ways:
# first against the exact production construction call the eval runner
# makes, then against the real run_eval_suite() entrypoint end to end.
# ---------------------------------------------------------------------------


def test_eval_planner_construction_still_surfaces_demoted_metric(demoted_registry: str) -> None:
    """Mirrors evals.runner.run_eval_suite's own build_planner(...) call.

    run_eval_suite always passes include_staged_metrics=True (see the
    comment directly above that call in evals/runner.py) so staged metrics
    keep working for eval-driven graduation -- and, as an unintended side
    effect, so does a metric that was just demoted for withdrawal.
    """
    settings = Settings()
    executor = MockMetricResultExecutor(settings)

    planner = build_planner(settings, executor, include_staged_metrics=True)

    assert planner.include_staged_metrics is True
    prompt_context, _ = planner.context_selector.select(
        _MATCHING_QUESTION,
        registry=planner.registry,
        include_staged=planner.include_staged_metrics,
        limit=planner.scoped_context_limit,
    )
    ids = {metric.id for metric in prompt_context.metrics}
    assert demoted_registry in ids


def test_mocked_eval_suite_still_reports_pass_for_a_demoted_metric(
    demoted_registry: str,
) -> None:
    """The real eval gate entrypoint, run end to end, does not notice the withdrawal.

    A golden eval case queries `_DEMOTED_METRIC_ID` by name (evals/datasets.py).
    With the metric demoted to staged, run_eval_suite's include_staged_metrics=True
    override still lets that case compile and execute, so the mocked suite keeps
    reporting an overall "pass" status and that case's metric_ids still include
    the demoted metric -- exactly the gap docs/metric-withdrawal-runbook.md
    Section 4 documents.
    """
    report = run_eval_suite(mode="mocked", suite="all", settings=Settings())

    assert report.status == "pass"
    cases_using_demoted_metric = [
        case for case in report.cases if demoted_registry in case.metric_ids
    ]
    assert cases_using_demoted_metric, (
        f"expected at least one eval case to exercise {demoted_registry}"
    )
    assert all(case.status == "pass" for case in cases_using_demoted_metric)
