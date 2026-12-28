"""
Airflow task wrappers for the recurring silver Delta maintenance.

Thin: all guard/compact/vacuum/verify LOGIC lives in
silver.maintenance.silver_delta_maintenance and silver.maintenance.delta_backend
(reused unmodified) -- this module only adapts that logic to Airflow's
task/XCom/param plumbing, exactly as bronze_v2_maintenance_tasks.py does for
bronze's own maintenance. Non-goal: this file must never re-derive
guard/compaction/vacuum logic that already lives in silver.maintenance.

Runs IN-PROCESS inside the Airflow worker (like bronze's maintenance task,
NOT via a DockerOperator) -- the Airflow deployment makes ../silver and
../gold importable read-only next to pipeline/ itself (CS_data_pipeline), and
boto3/deltalake/duckdb/pyarrow are installed in the Airflow image.
PySpark is NOT installed there and is not needed -- `silver/__init__.py`
now uses PEP 562 `__getattr__` to load the PySpark transform modules only
when they are accessed by name, so importing `silver.maintenance.*` no
longer executes them.

Deliberately does NOT put a resolved DeltaLakeConfig (which carries
access_key/secret_key) into XCom: build_silver_maintenance_plan() returns
only JSON-safe scalars (target string, table list, dry_run flag), and
run_silver_maintenance() re-resolves the backend from that plan INSIDE its
own task, so credentials never cross an XCom boundary.

M1 (round 2), discovered only once the DAG could actually run in-container:
every `@task` here is `multiple_outputs=False` EXPLICITLY. Airflow's
TaskFlow API auto-infers `multiple_outputs=True` from a `Dict[str, Any]`
return annotation and then pushes EACH KEY of the returned dict as its own
separate XCom entry (`.../xcoms/<dag>/<run>/<task>/<key>`) instead of one
XCom holding the whole dict. `build_silver_maintenance_plan()`'s own
contract legitimately returns `None` for `plan["target"]` (no override --
defer to CS2_DELTA_TARGET) and `plan["tables"]` (None means "every table",
per `_parse_tables`'s docstring) -- and pushing an XCom whose value is
`None` crashed outright in this environment's Airflow 3.0.2 +
`XComObjectStorageBackend` combination (`POST .../xcoms/.../tables` ->
422 Unprocessable Entity, "Field required" for `body`). Reproduced live:
`.../target` and `.../dry_run` succeeded (201), `.../tables` (value=None)
consistently failed, aborting the task before any downstream code ran.
Since nothing here ever needs per-key XCom pulls (the DAG always threads
the WHOLE `plan`/`report` dict to the next task), disabling multi-output
splitting avoids the crash entirely and is also the more honest contract:
this module never intended per-key XCom access in the first place.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from airflow.decorators import task
from airflow.operators.python import get_current_context

logger = logging.getLogger(__name__)


def _read_override(conf: Dict[str, Any], params: Dict[str, Any], key: str) -> Any:
    """Return the first non-blank value for `key` from `conf` then `params`."""
    if key in conf and conf[key] not in (None, ""):
        return conf[key]
    if key in params and params[key] not in (None, ""):
        return params[key]
    return None


def _parse_tables(raw_tables: Any) -> Optional[List[str]]:
    """None means "every table" (list_silver_tables discovers them at run
    time) -- AC1: never a hardcoded default table list for this job."""
    if raw_tables in (None, "", []):
        return None
    if isinstance(raw_tables, str):
        values = [item.strip() for item in raw_tables.split(",")]
    else:
        values = [str(item).strip() for item in raw_tables]
    tables = [value for value in values if value]
    return tables or None


def _build_plan(conf: Optional[Dict[str, Any]], params: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Build a JSON-safe maintenance plan from DAG run config and params.

    Blank/missing values are normalised to `None` so downstream code can
    apply its own fail-closed defaults (e.g. `CS2_DELTA_TARGET`).
    """
    conf = conf or {}
    params = params or {}

    target = _read_override(conf, params, "target")
    # AC7: no implicit fallback here either -- if the DAG's own `target`
    # param/conf is blank, resolve_delta_config() (called inside
    # run_silver_maintenance below -- n3: this module has no
    # `verify_silver_maintenance` task, and the DAG deliberately runs no
    # verify stage; see the runbook's "AC6 / no verify stage in the DAG"
    # note) will read CS2_DELTA_TARGET from the worker's own environment and
    # fail closed if that is unset/unrecognised too. The deployment passes
    # no default target (the retired local compose passed an empty string)
    # -- precisely so an operator who forgets the .env entry reaches
    # that fail-closed branch instead of silently vacuuming whichever lake
    # the default happened to name. This plan simply forwards whatever the
    # operator explicitly provided; it invents no default of its own.
    target = str(target).strip().lower() if target else None

    dry_run = bool(_read_override(conf, params, "dry_run") or False)
    tables = _parse_tables(_read_override(conf, params, "tables"))

    return {"target": target, "dry_run": dry_run, "tables": tables}


@task(multiple_outputs=False)
def build_silver_maintenance_plan() -> Dict[str, Any]:
    context = get_current_context()
    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run else {}
    params = context.get("params", {}) or {}
    plan = _build_plan(conf, params)
    logger.info(
        "Prepared cs2_silver_delta_maintenance plan: target=%s dry_run=%s tables=%s",
        plan["target"], plan["dry_run"], plan["tables"] or "<all silver tables>",
    )
    return plan


@task(multiple_outputs=False, pool="lake_runs")
def run_silver_maintenance(plan: Dict[str, Any]) -> Dict[str, Any]:
    """Resolves the backend and table list from `plan` (never from a
    passed-in config object -- see module docstring), then either previews
    (dry_run) or executes guard-check + run_maintenance().

    Takes the pool `lake_runs` (`LAKE_RUNS_POOL` in
    `tasks/lake_run_tasks.py`), the pool of every task that runs a lake run,
    `cs2_silver_duckdb`'s `build_window` among them (an earlier change used the
    retired `silver_pool` the same way). The DAG gives this task every slot of
    the pool (`pool_slots`), and Airflow enforces pool slots globally, so this
    task and a silver window started by Airflow never run at the same time:
    whichever gets its slots first runs to completion. This does NOT cover a lake run started by hand with
    `python -m lake_runs` or an ad-hoc CLI invocation
    (`python -m silver.maintenance.silver_delta_maintenance run`), which never
    go through Airflow's pools -- those paths rely solely on
    `assert_no_rebuild_in_flight` (see
    `silver/maintenance/silver_delta_maintenance.py`), which sees committed
    writes only and so does not see a running build before its commits. The
    pool also does not cover a run still going on the host after its window
    task gave up waiting for it. Check
    `python -m lake_runs status` and do not run a hand-started lake run and
    hand-started maintenance at the same time."""
    from silver.maintenance.delta_backend import (
        DeltaTargetError,
        resolve_delta_config,
        resolve_requested_target_label,
    )
    from silver.maintenance.delta_ops import build_s3_client
    from silver.maintenance.delta_ops import list_silver_tables as _list_silver_tables
    from silver.maintenance.silver_delta_maintenance import (
        MaintenanceFailedError,
        cmd_guard_check,
        run_maintenance,
    )

    # m4: derive the OPERATOR-requested target independently of whatever
    # resolve_delta_config() returns on the resolved config object -- passing
    # config.target back in as `expected_target` would make
    # assert_endpoint_matches_target's cross-check a tautology (it can never
    # fail, since a resolved config's own .target is always set to whatever
    # was asked). This is the same derivation main() uses on the CLI path.
    requested_target = resolve_requested_target_label(plan["target"])

    try:
        config = resolve_delta_config(plan["target"])
    except DeltaTargetError as exc:
        # AC7, demonstrated in production wiring too: an unset/unrecognised
        # target fails the task outright -- it never silently proceeds.
        raise RuntimeError(f"REFUSING TO START: {exc}") from exc

    tables = plan["tables"]
    if not tables:
        s3 = build_s3_client(config)
        tables = _list_silver_tables(s3, config)

    if plan["dry_run"]:
        return {"dry_run": True, **cmd_guard_check(config, requested_target, tables)}

    try:
        return run_maintenance(config, requested_target, tables)
    except MaintenanceFailedError as exc:
        # Re-raise as a plain RuntimeError carrying the report -- Airflow's
        # @task decorator handles a normal Exception cleanly (unlike
        # sys.exit/SystemExit, which the CLI stage wrappers use instead).
        logger.error("cs2_silver_delta_maintenance FAILED: %s", exc.report.get("failed_tables"))
        raise RuntimeError(str(exc)) from exc


@task(multiple_outputs=False)
def publish_silver_maintenance_report(report: Dict[str, Any]) -> Dict[str, Any]:
    """m1 fix: cmd_guard_check() (dry_run=True path) and run_maintenance()
    (real path) return DIFFERENT shapes for report["tables"] -- a plain
    `list[str]` of discovered table names for the former, a
    `dict[str, dict]` of per-table results for the latter. Calling
    `.values()` unconditionally crashed every dry_run DAG run with
    `AttributeError: 'list' object has no attribute 'values'` -- this was
    never caught because the existing unit test stopped one task short,
    never feeding a dry_run report into this function. Branch on the
    `dry_run` flag instead of guessing the shape from `tables`.

    n2 (round-4 correction to this docstring): an earlier version claimed the
    flag is "always present -- run_silver_maintenance sets it explicitly on
    both paths". That is FALSE and the wording is withdrawn. Only the
    dry_run branch sets it (`{"dry_run": True, **cmd_guard_check(...)}`);
    `run_maintenance()`'s report has no `dry_run` key at all -- confirmed
    against the two committed manifests and the live XCom of the green
    scheduled run. The `.get()` below is therefore load-bearing, not
    defensive decoration: a missing key is the NORMAL real-run shape and
    correctly falls through to the per-table `dict` branch. Do not
    "simplify" it to `report["dry_run"]`."""
    if report.get("dry_run"):
        tables = report.get("tables", [])
        logger.info(
            "SILVER_DELTA_MAINTENANCE_DRY_RUN target=%s table_count=%s retention_hours=%s",
            report.get("target"), len(tables), report.get("retention_hours"),
        )
        return report

    for table, result in report.get("log_cleanup", {}).items():
        if result["status"] != "cleaned":
            logger.warning(
                "SILVER_DELTA_LOG_CLEANUP table=%s status=%s attempts=%s error=%s",
                table, result["status"], result["attempts"], result["error"],
            )

    tables = report.get("tables", {})
    succeeded = sum(1 for r in tables.values() if r.get("status") == "ok")
    failed = report.get("failed_tables", [])
    logger.info(
        "SILVER_DELTA_MAINTENANCE_SUMMARY target=%s table_count=%s succeeded=%s failed=%s "
        "retention_hours=%s dry_run=%s",
        report.get("target"), len(tables), succeeded, failed,
        report.get("retention_hours"), report.get("dry_run", False),
    )
    return report
