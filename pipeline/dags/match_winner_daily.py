"""
Airflow DAG of the match winner daily job.

Waits for the upcoming-match feed DAG's run of the same day, then runs

    python -m match_winner_model daily --config <config> --as-of <run day>

from the ml directory of the deployed checkout: ratings, features, predictions, gates, store, publication of the
hltv_ml tables and the Rill refresh. The command, the run day, the environment variables (feed DAG id and run time,
configuration directory) and the Airflow Variables are described in tasks/match_winner_tasks.py. Exit codes of the
CLI: 1 run failed, 2 invalid configuration, 3 gate failed (nothing published); each fails the task. The sensor keeps
waiting while the feed retries (2 retries, 10 minutes apart) and fails once the feed run has failed for good
(fail-closed): the daily job does not run that day.
"""

from datetime import datetime, timedelta

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.utils.state import DagRunState

from tasks.match_winner_tasks import (
    DAILY_COMMAND,
    RUN_DAY_MACRO,
    bash_command,
    run_day,
    upcoming_feed_dag_id,
    upcoming_feed_logical_date,
    upcoming_feed_run_time,
    working_directory,
)
from tasks.shared.slack_alerts import notify_dag_failure, notify_task_failure
from tasks.upcoming_matches_retries import FEED_ATTEMPT_TIMEOUT, FEED_RETRIES, FEED_RETRY_DELAY

# How long the sensor waits for the feed run, counted from this DAG's start (06:00): a start allowance of 1 h (margin
# for a feed run that starts late), each feed attempt at its execution timeout and both retry delays:
# 1 h + 3 x 1 h + 2 x 10 min = 4 h 20 min (until 10:20). A feed run started by 07:00 has succeeded or failed for good
# by then, so the sensor does not time out on a feed that is still retrying; the feed must be scheduled no later.
FEED_START_ALLOWANCE = timedelta(hours=1)
FEED_WAIT_TIMEOUT = FEED_START_ALLOWANCE + (FEED_RETRIES + 1) * FEED_ATTEMPT_TIMEOUT + FEED_RETRIES * FEED_RETRY_DELAY

# The deployment's settings are read before the DAG is opened: an unset one fails this file only, naming it.
FEED_DAG_ID = upcoming_feed_dag_id()
FEED_LOGICAL_DATE = upcoming_feed_logical_date(upcoming_feed_run_time())
RUN_DAILY_COMMAND = bash_command(DAILY_COMMAND)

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
    dag_id="match_winner_daily",
    default_args=default_args,
    description="Daily match winner predictions and team ratings into hltv_ml (after the upcoming-match feed)",
    schedule="0 6 * * *",
    start_date=datetime(2026, 12, 10, tzinfo=pendulum.timezone("Europe/Warsaw")),
    catchup=False,
    max_active_runs=1,
    user_defined_macros={RUN_DAY_MACRO: run_day},
    tags=["match_winner", "ml", "hltv_ml", "daily"],
    on_failure_callback=notify_dag_failure,
) as dag:
    wait_for_upcoming_matches = ExternalTaskSensor(
        task_id="wait_for_upcoming_matches",
        external_dag_id=FEED_DAG_ID,
        external_task_id=None,
        allowed_states=[DagRunState.SUCCESS],
        failed_states=[DagRunState.FAILED],
        execution_date_fn=FEED_LOGICAL_DATE,
        check_existence=True,
        mode="reschedule",
        poke_interval=300,
        # A feed task waiting for its retry leaves the feed's DAG run running: neither allowed nor failed, so the
        # sensor pokes again.
        timeout=int(FEED_WAIT_TIMEOUT.total_seconds()),
        retries=0,
    )

    run_daily = BashOperator(
        task_id="run_daily",
        bash_command=RUN_DAILY_COMMAND,
        cwd=working_directory(),
        # Budget: 20 minutes cold.
        execution_timeout=timedelta(hours=1),
    )

    wait_for_upcoming_matches >> run_daily
