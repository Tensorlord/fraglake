"""
CS2 bronze_v2 Delta maintenance DAG.

Schedule:
- The Asset lake://gold_v2/windows, emitted after live gold_v2 windows were built: by
  cs2_silver_duckdb (at 03:00 UTC, silver and gold_v2 of the same windows) or by a gold-only run
  of cs2_gold_v2_pipeline.
- Slack alerts on task and DAG run failure.

Defaults target highest-churn tables:
- player_states
- team_states
- economy_events
- weapon_fire_events

Every table under the bronze prefix first gets its expired Delta log files deleted (not in a
dry run); the writers' commits delete none.

Runtime controls (Airflow params or dag_run.conf):
- dry_run: bool (preview only)
- tables: list[str] or comma-separated string
- retention_hours: int
- min_retention_hours: int (safety guard)
- enable_compaction: bool
- enable_vacuum: bool
- writer_quiet_period_minutes: int
- skip_if_recent_writes: bool
- rollback_on_failure: bool
- partition_preview_limit: int
- fail_on_table_error: bool
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag

try:
    from airflow.models.param import Param
except Exception:  # pragma: no cover - compatibility fallback
    Param = None  # type: ignore

from tasks.lake_run_tasks import GOLD_V2_WINDOWS
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure
from tasks.bronze_v2_maintenance_tasks import (
    build_bronze_v2_maintenance_plan,
    run_bronze_v2_maintenance,
    publish_bronze_v2_maintenance_report,
)

DEFAULT_ARGS = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": notify_task_failure,
}


@dag(
    dag_id="cs2_bronze_v2_delta_maintenance",
    description="Recurring bronze_v2 Delta maintenance (compaction + retention with safety guards)",
    schedule=[GOLD_V2_WINDOWS],
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["cs2", "bronze_v2", "delta", "maintenance", "compaction", "retention"],
    default_args=DEFAULT_ARGS,
    on_failure_callback=notify_dag_failure,
    params=(
        {
            "dry_run": Param(False, type="boolean", description="Preview mode without mutating tables") if Param else False,
            "tables": Param(
                ["player_states", "team_states", "economy_events", "weapon_fire_events"],
                type="array",
                description="Table scope override",
            )
            if Param
            else ["player_states", "team_states", "economy_events", "weapon_fire_events"],
            "retention_hours": Param(168, type="integer", description="Vacuum retention horizon (hours)") if Param else 168,
            "min_retention_hours": Param(24, type="integer", description="Safety floor for retention_hours") if Param else 24,
            "enable_compaction": Param(True, type="boolean", description="Enable Delta file compaction") if Param else True,
            "enable_vacuum": Param(True, type="boolean", description="Enable Delta vacuum") if Param else True,
            "writer_quiet_period_minutes": Param(
                15,
                type="integer",
                description="Skip table maintenance if recent Delta commit falls inside this window",
            )
            if Param
            else 15,
            "skip_if_recent_writes": Param(True, type="boolean", description="Protect active writer windows") if Param else True,
            "rollback_on_failure": Param(
                True,
                type="boolean",
                description="Attempt best-effort rollback to pre-maintenance table version",
            )
            if Param
            else True,
            "partition_preview_limit": Param(10, type="integer", description="Max partitions listed in dry-run/report output")
            if Param
            else 10,
            "fail_on_table_error": Param(
                False,
                type="boolean",
                description="Fail DAG if any table maintenance fails",
            )
            if Param
            else False,
        }
    ),
)
def cs2_bronze_v2_delta_maintenance_pipeline():
    plan = build_bronze_v2_maintenance_plan()
    execution_report = run_bronze_v2_maintenance(plan)
    publish_bronze_v2_maintenance_report(execution_report)


cs2_bronze_v2_delta_maintenance_pipeline()
