"""
Airflow DAG of the match winner monthly fit.

On the first day of each month runs

    python -m match_winner_model fit-monthly --config <config> --as-of <run day>

from the ml directory of the deployed checkout: fits a candidate model on matches before the first day of the
month, evaluates it against the production model on the month before and stores the candidate and its gate report.
It never promotes; `promote` stays a manual command whose registry file is committed by pull request. The command,
the run day, the environment variable CS_PLATFORM_CONFIG_DIR and the Airflow Variables are described in
tasks/match_winner_tasks.py. A failed not-worse gate (exit 3) fails the task with the gate report in the log.
"""

from datetime import datetime, timedelta

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

from tasks.match_winner_tasks import (
    FIT_MONTHLY_COMMAND,
    RUN_DAY_MACRO,
    bash_command,
    run_day,
    working_directory,
)
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure

# Read before the DAG is opened: an unset CS_PLATFORM_CONFIG_DIR fails this file only, naming the variable.
RUN_FIT_MONTHLY_COMMAND = bash_command(FIT_MONTHLY_COMMAND)

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=15),
    "on_failure_callback": notify_task_failure,
}

with DAG(
    dag_id="match_winner_fit_monthly",
    default_args=default_args,
    description="Monthly candidate fit of the match winner model with its not-worse gate report (no promotion)",
    # 07:00, after the daily job of the same day (06:00).
    schedule="0 7 1 * *",
    start_date=datetime(2026, 12, 10, tzinfo=pendulum.timezone("Europe/Warsaw")),
    catchup=False,
    max_active_runs=1,
    user_defined_macros={RUN_DAY_MACRO: run_day},
    tags=["match_winner", "ml", "monthly"],
    on_failure_callback=notify_dag_failure,
) as dag:
    BashOperator(
        task_id="run_fit_monthly",
        bash_command=RUN_FIT_MONTHLY_COMMAND,
        cwd=working_directory(),
        # Budget: about 10 minutes.
        execution_timeout=timedelta(hours=1),
    )
