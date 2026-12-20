"""Typer CLI for the governed analytics agent."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, cast

import typer

from cs2_analytics_agent.composition import (
    PlannerFactory,
    build_executor,
    build_planner,
    configure_registry_from_settings,
)
from cs2_analytics_agent.evals.runner import (
    EvalConfigurationError,
    EvalMode,
    EvalSuiteOption,
    run_eval_suite,
    write_eval_report,
)
from cs2_analytics_agent.interfaces import audit
from cs2_analytics_agent.interfaces.responses import (
    error_payload,
    planner_result_payload,
    registry_error_payload,
    unsupported_request_error,
)
from cs2_analytics_agent.operations import build_operational_health
from cs2_analytics_agent.planner import MetricPlanner
from cs2_analytics_agent.settings import Settings, get_settings
from cs2_metric_contracts.contracts import (
    ErrorKind,
    RedactedError,
    SafetyClassification,
    SessionContext,
)
from cs2_semantic_registry import (
    SemanticRegistryError,
    get_registry,
)
from cs2_semantic_registry.catalog import load_registry_lock
from cs2_semantic_registry.registry import (
    compute_registry_lock,
    write_registry_lock,
)

app = typer.Typer(help="Governed CS2 analytics agent.")
metrics_app = typer.Typer(help="Metric registry commands.")
eval_app = typer.Typer(help="Evaluation harness commands.")
registry_app = typer.Typer(help="Registry checksum pin commands.")
app.add_typer(metrics_app, name="metrics")
app.add_typer(eval_app, name="eval")
app.add_typer(registry_app, name="registry")

DEFAULT_EVAL_OUTPUT_PATH = "artifacts/evals/latest_eval_report.json"


def _print_json(payload: dict[str, Any]) -> None:
    typer.echo(json.dumps(payload, indent=2, sort_keys=True))


def _load_settings() -> Settings:
    settings = get_settings()
    # Push Settings.retrieval match-score knobs into the registry
    # singleton BEFORE any command reaches get_registry(). Every CLI command
    # that touches the registry (health / metrics list+explain / ask / eval
    # run) loads settings through this one choke point first.
    configure_registry_from_settings(settings.retrieval)
    return settings


def _exit_with_error(error: RedactedError, code: int) -> None:
    _print_json(error_payload(error))
    raise typer.Exit(code)


def _build_planner(
    settings: Settings,
    *,
    planner_factory: PlannerFactory | None = None,
) -> MetricPlanner:
    # Canonical (API-form) executor via the composition root: the CLI now gets
    # the same result-cache + environment + health-diagnostic-cap wiring as
    # the API and MCP surfaces (previously the CLI silently ran with an
    # unconditionally DISABLED result cache -- see composition.build_executor).
    executor = build_executor(settings)
    return build_planner(settings, executor, planner_factory=planner_factory)


@app.command()
def health(
    external_checks: bool = typer.Option(
        False,
        "--external-checks",
        help="Run query-engine connectivity and semantic-contract checks.",
    ),
) -> None:
    """Show operational health and bounded retention settings."""
    settings = _load_settings()
    _print_json(
        build_operational_health(
            settings,
            run_external_checks=external_checks,
        ).model_dump(mode="json")
    )


@metrics_app.command("list")
def metrics_list(
    family: str | None = typer.Option(None, "--family", "-f", help="Optional metric family."),
) -> None:
    """List approved semantic registry metrics."""
    settings = _load_settings()
    registry = get_registry()
    include_staged = settings.semantic_registry.include_staged_metrics
    _print_json(
        {
            "metrics": [
                metric.model_dump(mode="json")
                for metric in registry.list_metrics(
                    family,
                    include_staged=include_staged,
                )
            ],
            "registry": registry.metadata_for_profile(include_staged=include_staged).model_dump(
                mode="json"
            ),
            "status": "ok",
        }
    )


@metrics_app.command("explain")
def metrics_explain(name: str = typer.Argument(..., help="Metric id or synonym.")) -> None:
    """Explain an approved semantic registry metric."""
    settings = _load_settings()
    registry = get_registry()
    if not name.strip():
        _exit_with_error(unsupported_request_error("metric name is required"), 2)
    try:
        metric = registry.get_metric(
            name,
            include_staged=settings.semantic_registry.include_staged_metrics,
        )
    except SemanticRegistryError as error:
        _print_json(registry_error_payload(error))
        raise typer.Exit(2) from error

    _print_json(
        {
            "metric": metric.model_dump(mode="json"),
            "registry": registry.metadata_for_profile(
                include_staged=settings.semantic_registry.include_staged_metrics
            ).model_dump(mode="json"),
            "status": "ok",
        }
    )


@app.command()
def ask(
    question: str = typer.Argument(..., help="Natural-language analytics question."),
    session_id: str | None = typer.Option(None, "--session-id", help="Visible session id."),
    actor_id: str | None = typer.Option(None, "--actor-id", help="Visible actor id."),
    clear_session: bool = typer.Option(False, "--clear-session", help="Ignore session context."),
) -> None:
    """Ask a natural-language metric question through the governed planner."""
    settings = _load_settings()
    session_context = None
    if not clear_session and (session_id is not None or actor_id is not None):
        session_context = SessionContext(
            session_id=session_id or SessionContext().session_id,
            actor_id=actor_id,
        )
    started = time.perf_counter()
    result = _build_planner(settings).ask(question, session_context=session_context)
    audit.log_planner_result(settings.observability, result, started, route="cli/ask")
    _print_json(
        planner_result_payload(
            result,
            session_id=session_context.session_id if session_context else None,
        )
    )
    if result.status not in {"answered", "clarification_requested"}:
        raise typer.Exit(_planner_exit_code(result.status, settings))


@eval_app.command("run")
def eval_run(
    suite: str = typer.Option(
        "all",
        "--suite",
        help="Eval suite: all, golden, adversarial, or clarification.",
    ),
    mode: str = typer.Option(
        "mocked",
        "--mode",
        help="Eval mode: mocked for local deterministic evals, live for configured integration.",
    ),
    output: str = typer.Option(
        DEFAULT_EVAL_OUTPUT_PATH,
        "--output",
        "-o",
        help="Path for the JSON eval report.",
    ),
) -> None:
    """Run golden, adversarial, and clarification evals."""
    settings = _load_settings()
    if suite not in {"all", "golden", "adversarial", "clarification"}:
        _exit_with_error(unsupported_request_error(f"Unsupported eval suite: {suite}"), 2)
    if mode not in {"mocked", "live"}:
        _exit_with_error(unsupported_request_error(f"Unsupported eval mode: {mode}"), 2)

    started = time.perf_counter()
    try:
        report = run_eval_suite(
            mode=cast(EvalMode, mode),
            suite=cast(EvalSuiteOption, suite),
            settings=settings,
        )
    except EvalConfigurationError as error:
        _exit_with_error(
            RedactedError(
                kind=ErrorKind.CONFIGURATION,
                message_redacted=str(error),
                safety_classification=SafetyClassification.UNSUPPORTED,
                retryable=True,
            ),
            3,
        )

    audit.log_eval_run(settings.observability, report, started, suite=suite, mode=mode)
    report_path = write_eval_report(report, Path(output))
    _print_json(
        {
            "status": report.status,
            "mode": report.mode,
            "suite": report.suite,
            "total_cases": report.total_cases,
            "passed_cases": report.passed_cases,
            "failed_cases": report.failed_cases,
            "registry_checksum": report.registry_checksum,
            "integration_status": report.integration_status,
            "report_path": str(report_path),
        }
    )
    if report.status != "pass":
        raise typer.Exit(1)


@registry_app.command("pin")
def registry_pin_command(
    write: bool = typer.Option(
        False,
        "--write",
        help="Regenerate registry.lock.json from the current packaged catalog.",
    ),
) -> None:
    """Verify or regenerate the registry checksum pin (registry.lock.json).

    Without --write (the default) this is READ-ONLY: it recomputes the lock
    values from the packaged catalog, compares them against the shipped
    ``data/registry/registry.lock.json``, prints both, and exits non-zero on
    any mismatch. ``--write`` is the OPT-IN regeneration path run after an
    INTENTIONAL catalog edit -- it is never executed as part of a normal
    test run or boot.
    """
    if write:
        # write_registry_lock() returns the lock it just computed and wrote, so
        # it IS the computed lock -- reusing it here avoids a second
        # compute_registry_lock() call purely for this cross-check field.
        written = write_registry_lock()
        _print_json(
            {
                "status": "written",
                "lock": written._asdict(),
                "computed_matches": True,
            }
        )
        return

    computed = compute_registry_lock()
    pinned = load_registry_lock()
    matches = pinned == computed
    _print_json(
        {
            "status": "ok" if matches else "mismatch",
            "pinned": pinned._asdict(),
            "computed": computed._asdict(),
        }
    )
    if not matches:
        typer.echo(
            "registry.lock.json drifted from the packaged catalog -- if the "
            "catalog change is intentional, regenerate the pin with "
            "`cs2-agent registry pin --write` in the same commit.",
            err=True,
        )
        raise typer.Exit(1)


def _planner_exit_code(status: str, settings: Settings) -> int:
    # Exit-code map externalized to Settings: see
    # InterfaceSettings.cli_planner_exit_codes; defaults are byte-for-byte
    # identical to the earlier inline literal dict (default=1 fallback
    # preserved via cli_planner_default_exit_code).
    return settings.interfaces.cli_planner_exit_codes.get(
        status, settings.interfaces.cli_planner_default_exit_code
    )


def main() -> None:
    app()
