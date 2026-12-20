"""Commands, run days and deployment settings of the match winner DAGs (match_winner_daily, match_winner_fit_monthly).

The DAG tasks run the match winner CLI (``python -m match_winner_model``) exactly as a person runs it by hand from the
``ml`` directory, with the production configuration of the deployment:

    <python> -m match_winner_model daily       --config <config> --as-of D
    <python> -m match_winner_model fit-monthly --config <config> --as-of D

``<config>`` is ``match_winner.yaml`` in the directory ``CS_PLATFORM_CONFIG_DIR``; the relative paths inside that file
(the pinned duel-rating configuration, the model registry) are read from that directory.

The deployment supplies, as environment variables read when a DAG file is parsed (no defaults: an unset one is an
import error of the DAG file that needs it, naming the variable):

- ``CS_PLATFORM_CONFIG_DIR``: absolute directory of the ML configuration (both DAGs);
- ``CS_PLATFORM_UPCOMING_FEED_DAG_ID``: id of the upcoming-match feed DAG ``daily`` waits for;
- ``CS_PLATFORM_UPCOMING_FEED_RUN_TIME``: ``HH:MM``, the time in Europe/Warsaw at which that DAG is scheduled daily.

The CLI needs the ``ml`` packages and their scientific stack (torch included), which must not run in the Airflow
worker's Python. The interpreter of that environment (or a program that takes the interpreter's arguments) and the
``ml`` directory of the code are therefore read from Airflow Variables when the task runs (no defaults): a missing
Variable fails the task.

The ``ml`` directory is that of a git checkout or of a delivered release tree (``<base_dir>/current/ml``; a
``platform_release`` release holds ``ml/``). A job records the commit of its code with its stored results:
``git rev-parse HEAD``, or, where the code is not a git checkout, the ``commit`` of the release tree's
``release.json``.
Credentials (``PLATFORM_PG_*``, ``OVH_S3_*``, ``ML_ARTIFACTS_*``) come from the worker environment, which the task inherits.

D is the run's day in Europe/Warsaw (the DAGs' timezone): the logical date, or for a run without one the time the
run was due. ``daily`` waits for the upcoming-match feed DAG's scheduled run of the same day.

This module imports no Airflow so that the ``ml`` tests can check its commands against the CLI's own parser.
"""

from __future__ import annotations

import os
import shlex
from collections.abc import Callable
from datetime import datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

DAG_TIMEZONE = ZoneInfo("Europe/Warsaw")

CLI_MODULE = "match_winner_model"
DAILY_COMMAND = "daily"
FIT_MONTHLY_COMMAND = "fit-monthly"

CONFIG_DIR_ENV = "CS_PLATFORM_CONFIG_DIR"
FEED_DAG_ID_ENV = "CS_PLATFORM_UPCOMING_FEED_DAG_ID"
FEED_RUN_TIME_ENV = "CS_PLATFORM_UPCOMING_FEED_RUN_TIME"
# Relative to the directory CS_PLATFORM_CONFIG_DIR.
PRODUCTION_CONFIG = "match_winner.yaml"

ML_DIR_VARIABLE = "match_winner_ml_dir"
PYTHON_VARIABLE = "match_winner_python"

RUN_DAY_MACRO = "run_day"


def _setting(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"the environment variable {name} is not set")
    return value


def production_config() -> str:
    """Path of the match winner configuration in the directory ``CS_PLATFORM_CONFIG_DIR``."""
    directory = Path(_setting(CONFIG_DIR_ENV))
    if not directory.is_absolute():
        raise ValueError(f"{CONFIG_DIR_ENV} must be an absolute directory, not {str(directory)!r}")
    return str(directory / PRODUCTION_CONFIG)


def upcoming_feed_dag_id() -> str:
    """Id of the upcoming-match feed DAG, from ``CS_PLATFORM_UPCOMING_FEED_DAG_ID``."""
    return _setting(FEED_DAG_ID_ENV)


def upcoming_feed_run_time() -> time:
    """Daily run time of the upcoming-match feed DAG in DAG_TIMEZONE, from ``CS_PLATFORM_UPCOMING_FEED_RUN_TIME``."""
    value = _setting(FEED_RUN_TIME_ENV)
    try:
        return datetime.strptime(value, "%H:%M").time()
    except ValueError:
        raise ValueError(f"{FEED_RUN_TIME_ENV} must be a time HH:MM, not {value!r}") from None


def _run_time(logical_date: datetime | None, dag_run) -> datetime:
    """The run's logical date, or when it has none (a manual run without one) the time the run was due."""
    moment = logical_date if logical_date is not None else dag_run.run_after
    if moment.tzinfo is None:
        raise ValueError(f"run time {moment!r} has no timezone")
    return moment


def run_day(dag_run) -> str:
    """The as-of day D (ISO date) of a DAG run: its logical date's day in the DAGs' timezone."""
    return _run_time(dag_run.logical_date, dag_run).astimezone(DAG_TIMEZONE).date().isoformat()


def upcoming_feed_logical_date(feed_run_time: time) -> Callable[..., datetime]:
    """The ExternalTaskSensor's ``execution_date_fn`` for a feed scheduled daily at ``feed_run_time``.

    It returns the logical date (UTC) of the feed's scheduled run on the same day as the sensor's run; Airflow
    passes it the logical date and the context.
    """

    def feed_logical_date(logical_date: datetime | None, dag_run=None, **_context) -> datetime:
        day = _run_time(logical_date, dag_run).astimezone(DAG_TIMEZONE).date()
        return datetime.combine(day, feed_run_time, tzinfo=DAG_TIMEZONE).astimezone(timezone.utc)

    return feed_logical_date


def cli_arguments(command: str, as_of: str) -> list[str]:
    """Arguments of ``python -m match_winner_model`` for one dated job command with the production config."""
    if command not in (DAILY_COMMAND, FIT_MONTHLY_COMMAND):
        raise ValueError(f"no DAG runs the match winner command {command!r}")
    return [command, "--config", production_config(), "--as-of", as_of]


def bash_command(command: str) -> str:
    """The BashOperator command (Jinja template) running ``command`` as of the run day.

    The interpreter comes from the Airflow Variable ``match_winner_python``; the working directory (the ``ml``
    directory, set as the operator's ``cwd``) from ``match_winner_ml_dir``.
    """
    python = "{{ var.value.%s }}" % PYTHON_VARIABLE
    as_of = "{{ %s(dag_run) }}" % RUN_DAY_MACRO
    return shlex.join([python, "-m", CLI_MODULE, *cli_arguments(command, as_of)])


def working_directory() -> str:
    """The BashOperator ``cwd`` (Jinja template): the ``ml`` directory of the deployed code."""
    return "{{ var.value.%s }}" % ML_DIR_VARIABLE
