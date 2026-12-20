"""Structural + (optional) live-import checks for the map-prediction retraining DAG.

Airflow is intentionally NOT a dependency of the CS_ML training venv (the DAG
runs in the CS_data_pipeline Airflow instance and orchestrates a container). So
the always-on assertions parse the DAG file with the stdlib ``ast`` module and
verify the static contract -- dag_id, schedule, and the 6 task_ids -- without
importing Airflow.

When Airflow *is* importable (e.g. running this test inside the Airflow image),
the live path additionally loads the file through ``DagBag`` and asserts zero
import errors plus the same task set. That path is skipped via
``pytest.importorskip`` when Airflow is absent.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DAG_PATH = ROOT / "airflow" / "dags" / "map_prediction_retraining_dag.py"

EXPECTED_DAG_ID = "map_prediction_retraining"
EXPECTED_SCHEDULE = "0 8 * * 1"
EXPECTED_TASK_IDS = {
    "validate_deps",
    "retrain",
    "parse_handoff",
    "promote_gate",
    "promote",
    "publish_reports",
}


def _dag_source() -> str:
    assert DAG_PATH.is_file(), f"DAG file missing at {DAG_PATH}"
    return DAG_PATH.read_text(encoding="utf-8")


def _collect_task_ids_from_ast(tree: ast.AST) -> set[str]:
    """Find every ``task_id=`` / ``DAG_ID =`` style string in the module.

    Covers both DockerOperator(task_id="...") calls and the @task(task_id="...")
    decorators by scanning all keyword arguments named ``task_id``.
    """
    task_ids: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg == "task_id" and isinstance(kw.value, ast.Constant):
                    if isinstance(kw.value.value, str):
                        task_ids.add(kw.value.value)
    return task_ids


def _module_constant(tree: ast.AST, name: str) -> object:
    """Return the value assigned to a top-level ``NAME = <literal>`` statement."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == name:
                    if isinstance(node.value, ast.Constant):
                        return node.value.value
    return None


# --------------------------------------------------------------------------- #
# Always-on structural assertions (no Airflow required)
# --------------------------------------------------------------------------- #
def test_dag_file_parses_as_python() -> None:
    """The DAG file must be syntactically valid Python (cheap py_compile proxy)."""
    ast.parse(_dag_source(), filename=str(DAG_PATH))


def test_dag_id_constant_matches() -> None:
    tree = ast.parse(_dag_source(), filename=str(DAG_PATH))
    assert _module_constant(tree, "DAG_ID") == EXPECTED_DAG_ID


def test_schedule_constant_matches() -> None:
    tree = ast.parse(_dag_source(), filename=str(DAG_PATH))
    assert _module_constant(tree, "SCHEDULE") == EXPECTED_SCHEDULE


def test_expected_task_ids_present_structurally() -> None:
    tree = ast.parse(_dag_source(), filename=str(DAG_PATH))
    found = _collect_task_ids_from_ast(tree)
    missing = EXPECTED_TASK_IDS - found
    assert not missing, f"Missing task_ids in DAG source: {sorted(missing)}"
    # Guard against accidental extra/renamed tasks drifting from the contract.
    extra = found - EXPECTED_TASK_IDS
    assert not extra, f"Unexpected task_ids in DAG source: {sorted(extra)}"


def test_no_parse_time_variable_get() -> None:
    """Variable.get must not run at parse time (only inside @task bodies).

    Anti-pattern guard for review fix #2: the only ``Variable.get(`` call left
    in the source lived inside the publish_reports @task (runtime). That task now
    reads the OVH lake settings from the worker environment, so the
    module must contain no ``Variable.get(`` at all.
    """
    source = _dag_source()
    # The lazy module-level _var() helper has been removed; the env dict is now
    # built from Jinja ``var.value`` templates. Ensure no eager _var() helper
    # remains and Variable.get only appears in the runtime task.
    assert "def _var(" not in source, "module-level _var() Variable.get helper must be removed"
    assert "var.value.get(" in source, "env dict should resolve Variables via Jinja at runtime"
    variable_get_calls = [
        node
        for node in ast.walk(ast.parse(source, filename=str(DAG_PATH)))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "get"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "Variable"
    ]
    assert variable_get_calls == []


# --------------------------------------------------------------------------- #
# Storage contract: no MinIO stack, reports go to the OVH lake
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "removed_name",
    [
        "esports-minio-1",
        "esports-mlflow-1",
        "minio_s3",
        "map_retrain_minio",
        "S3Hook",
        "MLFLOW_S3_ENDPOINT_URL",
        "AWS_ACCESS_KEY_ID",
    ],
)
def test_dag_does_not_reference_the_removed_minio_stack(removed_name: str) -> None:
    assert removed_name not in _dag_source()


def test_report_mirror_goes_to_the_ovh_lake_through_lake_access() -> None:
    source = _dag_source()
    tree = ast.parse(source, filename=str(DAG_PATH))
    assert _module_constant(tree, "REPORT_MIRROR_PREFIX") == "map_prediction/retraining_runs"
    assert "from cs_platform_common.lake_access import LakeSettings, boto3_client_kwargs" in source
    assert "LakeSettings.from_environment()" in source
    assert "boto3_client_kwargs(lake)" in source


# --------------------------------------------------------------------------- #
# Optional live DagBag path (only when Airflow is importable)
# --------------------------------------------------------------------------- #
def test_live_dagbag_import_when_airflow_available(monkeypatch: pytest.MonkeyPatch) -> None:
    # importorskip the actual submodule we use: a bare/namespace ``airflow`` dir
    # can shadow the real package without providing ``airflow.models``.
    dagbag_mod = pytest.importorskip(
        "airflow.models.dagbag", reason="Airflow not importable in this venv"
    )
    DagBag = dagbag_mod.DagBag
    # Required deployment setting (no default in the DAG); any absolute host path works for parsing.
    monkeypatch.setenv("MAP_RETRAIN_REPORTS_HOST_PATH", "/srv/cs-platform/ml/reports")

    dagbag = DagBag(dag_folder=str(DAG_PATH), include_examples=False)
    assert dict(dagbag.import_errors) == {}, f"DagBag import errors: {dagbag.import_errors}"

    dags = dagbag.dags
    assert EXPECTED_DAG_ID in dags, f"DAG {EXPECTED_DAG_ID} not loaded; got {list(dags)}"
    dag = dags[EXPECTED_DAG_ID]
    task_ids = {t.task_id for t in dag.tasks}
    assert task_ids == EXPECTED_TASK_IDS, f"task_ids mismatch: {sorted(task_ids)}"
    # schedule attribute name varies by Airflow version; check the timetable summary.
    schedule_repr = getattr(dag, "schedule_interval", None) or getattr(
        dag.timetable, "summary", None
    )
    assert EXPECTED_SCHEDULE in str(schedule_repr), f"schedule mismatch: {schedule_repr}"
