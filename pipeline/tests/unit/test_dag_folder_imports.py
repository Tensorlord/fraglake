"""Every DAG file in pipeline/dags imports in Airflow, and the folder holds exactly the expected DAGs.

Loads the whole folder with Airflow's DagBag, the way the dag-processor parses it,
and asserts zero import errors and the exact set of dag_ids of this repository (the
data-acquisition DAGs are not part of this repository). No DAG carries a tag naming the database by
its old name. The
lake DAGs form a schedule chain: silver at 03:00
UTC, which builds gold_v2 in the same run and publishes both Assets (the gold_v2
DAG has no schedule), then both Delta maintenance DAGs on gold_v2's Asset.
The pool ``lake_runs`` has the host's ``max_concurrent_runs`` slots: a silver
window task takes one, every other task of the pool takes all of them.

The deployment's variables that DAG files read at parse time are set to sample
values; with one of them unset only the DAGs that need it fail, naming it.

The DagBag runs in a child interpreter: other test files of the same pytest run
install fake ``airflow`` modules into ``sys.modules`` at collection time, and a
DagBag built on those fakes would prove nothing. Needs a real Airflow install
(TESTING.md job 9 image); without one the test is skipped.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

PIPELINE_DIR = Path(__file__).resolve().parents[2]
DAGS_DIR = PIPELINE_DIR / "dags"
REPO_ROOT = PIPELINE_DIR.parent
sys.path.insert(0, str(REPO_ROOT))

from platform_release.tests.host_configs import valid_config  # noqa: E402

# What the host configuration of the loads below allows: more than one, so that slots differ.
MAX_CONCURRENT_RUNS = 2

# Every DAG of the folder.
EXPECTED_DAG_IDS = frozenset(
    {
        "cs2_bronze_v2_delta_maintenance",
        "cs2_demo_processing",
        "cs2_demo_processing_split_strict_backfill",
        "cs2_gold_v2_pipeline",
        "cs2_silver_delta_maintenance",
        "cs2_silver_duckdb",
        "match_winner_daily",
        "match_winner_fit_monthly",
    }
)

DELETED_DAG_IDS = frozenset(
    {
        "cs2_gold_pipeline",
        "cs2_demo_parser_dual_run_validation",
        "cs2_demo_processing_test",
        "cs2_v2_inference_mv_refresh",
        "cs2_bronze_rsc_backfill",
        "hltv_roster_status_audit",
        "hltv_roster_status_apply_from_csv",
        "hltv_team_roster_player_backfill",
    }
)

# Tags that name the platform database by its pre-rename name.
OLD_DATABASE_TAGS = frozenset({"neon", "neondb"})

# Sample values of the environment variables the DAG files read when parsed.
SAMPLE_SETTINGS = {
    "CS_PLATFORM_CONFIG_DIR": "/srv/sample/config",
    "CS_PLATFORM_UPCOMING_FEED_DAG_ID": "sample_upcoming_feed",
    "CS_PLATFORM_UPCOMING_FEED_RUN_TIME": "04:30",
    "PARSER_SAMPLING_RATE": "128",
}
# The DAGs (by dag_id) that need each variable.
DAGS_NEEDING = {
    "CS_PLATFORM_HOST_CONFIG": {"cs2_gold_v2_pipeline", "cs2_silver_delta_maintenance", "cs2_silver_duckdb"},
    "CS_PLATFORM_CONFIG_DIR": {"match_winner_daily", "match_winner_fit_monthly"},
    "CS_PLATFORM_UPCOMING_FEED_DAG_ID": {"match_winner_daily"},
    "CS_PLATFORM_UPCOMING_FEED_RUN_TIME": {"match_winner_daily"},
    "PARSER_SAMPLING_RATE": {"cs2_demo_processing", "cs2_demo_processing_split_strict_backfill"},
}
# What the import error of a DAG that needs the variable says, when it is not "<variable> is not set".
UNSET_MESSAGES = {"CS_PLATFORM_HOST_CONFIG": "set CS_PLATFORM_HOST_CONFIG"}
# The DAG id is the file name, except for this file.
DAG_ID_OF_FILE = {"cs2_demo_processing_dag_databricks": "cs2_demo_processing"}

# Child-process limit for parsing the whole folder; parsing takes seconds.
DAGBAG_TIMEOUT_S = 600

_LOAD_DAG_FOLDER = """
import json, sys
from airflow.models import DagBag

bag = DagBag(dag_folder=sys.argv[1], include_examples=False)


def schedule(dag):
    timetable = dag.timetable
    condition = getattr(timetable, "asset_condition", None)
    return {
        "timetable": type(timetable).__name__,
        "summary": timetable.summary,
        "timezone": str(dag.timezone),
        "assets": [asset.uri for _, asset in condition.iter_assets()] if condition is not None else [],
    }


def callbacks(value):
    values = value if isinstance(value, list) else [value]
    return [f"{callback.__module__}.{callback.__name__}" for callback in values if callback is not None]


print(json.dumps({
    "import_errors": bag.import_errors,
    "dag_ids": sorted(bag.dag_ids),
    "tags": {dag_id: sorted(dag.tags or []) for dag_id, dag in bag.dags.items()},
    "schedules": {dag_id: schedule(dag) for dag_id, dag in bag.dags.items()},
    "run_failure_callbacks": {dag_id: callbacks(dag.on_failure_callback) for dag_id, dag in bag.dags.items()},
    "task_failure_callbacks": {
        dag_id: {task.task_id: callbacks(task.on_failure_callback) for task in dag.tasks}
        for dag_id, dag in bag.dags.items()
    },
    "pools": {
        dag_id: {task.task_id: [task.pool, task.pool_slots] for task in dag.tasks}
        for dag_id, dag in bag.dags.items()
    },
}))
"""


def _load_dag_folder(airflow_home: Path, unset: str | None = None) -> dict:
    # The import roots of an Airflow task process: the pipeline directory
    # (cs_data_pipeline) and the DAG bundle folder, plus the repository root
    # where silver and gold sit.
    import_roots = [str(PIPELINE_DIR), str(DAGS_DIR), str(REPO_ROOT)]
    inherited = os.environ.get("PYTHONPATH")
    host_config = airflow_home / "host.json"
    document = {**valid_config("/srv/cs-platform"), "max_concurrent_runs": MAX_CONCURRENT_RUNS}
    host_config.write_text(json.dumps(document), encoding="utf-8")
    env = {
        **os.environ,
        **SAMPLE_SETTINGS,
        "CS_PLATFORM_HOST_CONFIG": str(host_config),
        "PYTHONPATH": os.pathsep.join(import_roots + ([inherited] if inherited else [])),
        "AIRFLOW_HOME": str(airflow_home),
        "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS_DIR),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    }
    if unset is not None:
        del env[unset]
    completed = subprocess.run(
        [sys.executable, "-c", _LOAD_DAG_FOLDER, str(DAGS_DIR)],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(PIPELINE_DIR),
        timeout=DAGBAG_TIMEOUT_S,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return json.loads(completed.stdout.strip().splitlines()[-1])


@pytest.fixture(scope="module")
def loaded_dag_folder(tmp_path_factory: pytest.TempPathFactory) -> dict:
    pytest.importorskip("airflow.models")
    return _load_dag_folder(tmp_path_factory.mktemp("airflow_home"))


def test_dag_folder_loads_without_import_errors_and_deleted_dags_are_gone(loaded_dag_folder: dict) -> None:
    loaded = loaded_dag_folder

    assert loaded["import_errors"] == {}
    assert loaded["dag_ids"], "the DagBag found no DAG at all"
    assert DELETED_DAG_IDS.isdisjoint(loaded["dag_ids"])


def test_dag_folder_holds_exactly_the_expected_dags(loaded_dag_folder: dict) -> None:
    assert set(loaded_dag_folder["dag_ids"]) == EXPECTED_DAG_IDS


@pytest.mark.parametrize("variable", sorted(DAGS_NEEDING))
def test_an_unset_variable_fails_only_the_dags_that_need_it_and_names_it(
    variable: str, tmp_path_factory: pytest.TempPathFactory
) -> None:
    pytest.importorskip("airflow.models")

    loaded = _load_dag_folder(tmp_path_factory.mktemp("airflow_home"), unset=variable)

    failing = DAGS_NEEDING[variable]
    stems = [Path(path).stem for path in loaded["import_errors"]]
    assert sorted(DAG_ID_OF_FILE.get(stem, stem) for stem in stems) == sorted(failing)
    for error in loaded["import_errors"].values():
        assert UNSET_MESSAGES.get(variable, f"{variable} is not set") in error
    assert set(loaded["dag_ids"]) == EXPECTED_DAG_IDS - failing


def test_every_dag_alerts_slack_on_task_and_run_failures(loaded_dag_folder: dict) -> None:
    run_callbacks = loaded_dag_folder["run_failure_callbacks"]
    task_callbacks = loaded_dag_folder["task_failure_callbacks"]

    assert run_callbacks == {dag_id: ["tasks.shared.slack_alerts.notify_dag_failure"] for dag_id in EXPECTED_DAG_IDS}
    assert set(task_callbacks) == EXPECTED_DAG_IDS
    for dag_id, tasks in task_callbacks.items():
        assert tasks, dag_id
        assert tasks == {task_id: ["tasks.shared.slack_alerts.notify_task_failure"] for task_id in tasks}, dag_id


def test_no_dag_is_tagged_with_the_old_database_name(loaded_dag_folder: dict) -> None:
    tagged = {
        dag_id: sorted(OLD_DATABASE_TAGS.intersection(tags))
        for dag_id, tags in loaded_dag_folder["tags"].items()
        if OLD_DATABASE_TAGS.intersection(tags)
    }

    assert tagged == {}


def test_a_window_takes_one_slot_of_the_lake_runs_pool_and_every_other_user_all_of_them(
    loaded_dag_folder: dict,
) -> None:
    users = {
        (dag_id, task_id): slots
        for dag_id, tasks in loaded_dag_folder["pools"].items()
        for task_id, (pool, slots) in tasks.items()
        if pool == "lake_runs"
    }

    assert users == {
        ("cs2_silver_duckdb", "build_window"): 1,
        ("cs2_silver_duckdb", "select_windows"): MAX_CONCURRENT_RUNS,
        ("cs2_gold_v2_pipeline", "build_gold"): MAX_CONCURRENT_RUNS,
        ("cs2_silver_delta_maintenance", "run_silver_maintenance"): MAX_CONCURRENT_RUNS,
    }


def test_lake_dags_run_silver_and_gold_at_three_utc_then_maintenance_on_the_gold_asset(
    loaded_dag_folder: dict,
) -> None:
    schedules = loaded_dag_folder["schedules"]
    on_asset = {"timetable": "AssetTriggeredTimetable", "summary": "Asset", "timezone": "UTC"}

    assert schedules["cs2_silver_duckdb"] == {
        "timetable": "CronTriggerTimetable",
        "summary": "0 3 * * *",
        "timezone": "UTC",
        "assets": [],
    }
    # The gold-only DAG: the silver DAG builds the daily gold_v2 itself.
    assert schedules["cs2_gold_v2_pipeline"]["timetable"] == "NullTimetable"
    assert schedules["cs2_gold_v2_pipeline"]["assets"] == []
    assert schedules["cs2_silver_delta_maintenance"] == {**on_asset, "assets": ["lake://gold_v2/windows"]}
    assert schedules["cs2_bronze_v2_delta_maintenance"] == {**on_asset, "assets": ["lake://gold_v2/windows"]}
