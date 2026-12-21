"""Unit tests for pipeline/dags/tasks/silver_delta_maintenance_tasks.py.

Same Airflow-stubbing pattern as test_bronze_v2_maintenance_tasks.py -- these
tests never import the real `airflow` package, so they run without a live
Airflow install. They cover the pure plan-building logic
(_build_plan/_parse_tables) plus a monkeypatched run_silver_maintenance()
proving the task layer forwards `plan` correctly and never reads/returns
credentials through its own return value.
"""
import ast
import sys
import types
from pathlib import Path

import pytest

PIPELINE_ROOT = Path(__file__).resolve().parents[2]
# m11 fix: PIPELINE_ROOT (.../pipeline) is enough for `from dags.tasks import
# ...` below, but the monkeypatch tests further down import
# `silver.maintenance.*` directly -- and `silver/` lives at the actual repo
# root (one level ABOVE pipeline/), not under pipeline/. Every sibling
# pipeline/tests/unit/test_*.py file only ever imports `dags.tasks...`, so
# this REPO_ROOT-named-but-actually-pipeline-root pattern never surfaced this
# gap before. Without this, running pytest from inside pipeline/ (rather than
# the repo root) failed 3/9 tests with `ModuleNotFoundError: No module named
# 'silver.maintenance'`, while running from the repo root happened to work
# only because `-m pytest`/`python -m pytest` already puts the invocation
# CWD on sys.path[0] -- an accident of how the suite was invoked, not
# something this test file itself guaranteed.
REPO_ROOT = PIPELINE_ROOT.parent
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(PIPELINE_ROOT))
sys.path.insert(0, str(PIPELINE_ROOT / "dags"))

airflow_module = types.ModuleType("airflow")
airflow_decorators = types.ModuleType("airflow.decorators")
airflow_operators = types.ModuleType("airflow.operators")
airflow_operators_python = types.ModuleType("airflow.operators.python")
airflow_operators_python.get_current_context = lambda: {}


def _airflow_task_stub(f=None, **kwargs):
    """Minimal @task stub that preserves decorator kwargs on the wrapped
    callable so tests can assert `run_silver_maintenance.pool == "lake_runs"`
    without a real Airflow install."""

    def decorator(fn):
        for key, value in kwargs.items():
            setattr(fn, key, value)
        return fn

    if f is not None:
        return decorator(f)
    return decorator


airflow_decorators.task = _airflow_task_stub

airflow_module.decorators = airflow_decorators
airflow_module.operators = airflow_operators
airflow_operators.python = airflow_operators_python

sys.modules.setdefault("airflow", airflow_module)
sys.modules.setdefault("airflow.decorators", airflow_decorators)
sys.modules.setdefault("airflow.operators", airflow_operators)
sys.modules.setdefault("airflow.operators.python", airflow_operators_python)

from dags.tasks import silver_delta_maintenance_tasks as tasks  # noqa: E402


def test_build_plan_defaults_to_no_target_and_all_tables():
    plan = tasks._build_plan(conf={}, params={})
    assert plan == {"target": None, "dry_run": False, "tables": None}


def test_build_plan_forwards_explicit_target_lowercased():
    plan = tasks._build_plan(conf={"target": "OVH"}, params={})
    assert plan["target"] == "ovh"


def test_build_plan_conf_overrides_params():
    plan = tasks._build_plan(conf={"target": "ovh"}, params={"target": "minio"})
    assert plan["target"] == "ovh"


def test_parse_tables_comma_separated_string():
    assert tasks._parse_tables("player_states, team_states") == [
        "player_states",
        "team_states",
    ]


def test_parse_tables_list():
    assert tasks._parse_tables(["player_states", ""]) == ["player_states"]


def test_parse_tables_empty_means_all():
    assert tasks._parse_tables([]) is None
    assert tasks._parse_tables(None) is None
    assert tasks._parse_tables("") is None


def test_run_silver_maintenance_forwards_plan_and_returns_report_without_credentials(monkeypatch):
    """AC7/AC9 + credential-hygiene: run_silver_maintenance() must call
    resolve_delta_config with the plan's target (never invent its own), and
    its return value (what Airflow would serialize into XCom) must be
    exactly the report dict run_maintenance() returned -- no config/
    credentials object leaks into it."""
    calls = {}

    class _FakeConfig:
        target = "minio"
        bucket = "example-legacy-lake-bucket"

    def _fake_resolve(target):
        calls["resolve_target"] = target
        return _FakeConfig()

    def _fake_list_silver_tables(s3, config):
        return ["player_states", "team_states"]

    def _fake_run_maintenance(config, target, tables):
        calls["run_target"] = target
        calls["run_tables"] = tables
        return {"target": target, "tables": {t: {"status": "ok"} for t in tables}, "failed_tables": []}

    import silver.maintenance.delta_backend as delta_backend_module
    import silver.maintenance.delta_ops as delta_ops_module
    import silver.maintenance.silver_delta_maintenance as maintenance_module

    monkeypatch.setattr(delta_backend_module, "resolve_delta_config", _fake_resolve)
    monkeypatch.setattr(delta_ops_module, "build_s3_client", lambda config: object())
    monkeypatch.setattr(delta_ops_module, "list_silver_tables", _fake_list_silver_tables)
    monkeypatch.setattr(maintenance_module, "run_maintenance", _fake_run_maintenance)

    plan = {"target": "minio", "dry_run": False, "tables": None}
    report = tasks.run_silver_maintenance(plan)

    assert calls["resolve_target"] == "minio"
    assert calls["run_target"] == "minio"
    assert calls["run_tables"] == ["player_states", "team_states"]
    assert report["failed_tables"] == []
    assert "config" not in report
    assert "access_key" not in report
    assert "secret_key" not in report


def test_run_silver_maintenance_dry_run_calls_guard_check_not_run_maintenance(monkeypatch):
    calls = {"run_maintenance_called": False, "guard_check_called": False}

    class _FakeConfig:
        target = "minio"

    import silver.maintenance.delta_backend as delta_backend_module
    import silver.maintenance.delta_ops as delta_ops_module
    import silver.maintenance.silver_delta_maintenance as maintenance_module

    monkeypatch.setattr(delta_backend_module, "resolve_delta_config", lambda target: _FakeConfig())
    monkeypatch.setattr(delta_ops_module, "build_s3_client", lambda config: object())
    monkeypatch.setattr(delta_ops_module, "list_silver_tables", lambda s3, config: ["player_states"])

    def _fake_guard_check(config, target, tables):
        calls["guard_check_called"] = True
        return {"target": target, "tables": tables}

    def _fake_run_maintenance(*_args, **_kwargs):
        calls["run_maintenance_called"] = True
        raise AssertionError("dry_run must not call run_maintenance")

    monkeypatch.setattr(maintenance_module, "cmd_guard_check", _fake_guard_check)
    monkeypatch.setattr(maintenance_module, "run_maintenance", _fake_run_maintenance)

    plan = {"target": "minio", "dry_run": True, "tables": None}
    report = tasks.run_silver_maintenance(plan)

    assert calls["guard_check_called"] is True
    assert calls["run_maintenance_called"] is False
    assert report["dry_run"] is True

    # m1 regression test: cmd_guard_check's report shape has "tables" as a
    # plain list[str] (the discovered table names), NOT a dict[str, dict]
    # like run_maintenance()'s report -- publish_silver_maintenance_report
    # must handle both shapes. Previously this crashed with
    # `AttributeError: 'list' object has no attribute 'values'` because the
    # dry_run report was never actually fed through this task in any test.
    published = tasks.publish_silver_maintenance_report(report)
    assert published is report


def _decorator_pool(source: str, function_name: str):
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.FunctionDef) and node.name == function_name:
            for decorator in node.decorator_list:
                if (
                    isinstance(decorator, ast.Call)
                    and isinstance(decorator.func, ast.Name)
                    and decorator.func.id == "task"
                ):
                    for keyword in decorator.keywords:
                        if keyword.arg == "pool":
                            return ast.literal_eval(keyword.value)
    return None


def _module_constant(source: str, name: str):
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name for target in node.targets
        ):
            return ast.literal_eval(node.value)
    return None


def test_run_silver_maintenance_joins_the_pool_of_the_lake_run_tasks():
    """The writer task takes the pool every lake run task takes
    (`LAKE_RUNS_POOL` of tasks/lake_run_tasks.py, created by airflow-init), so
    it never runs beside a silver window started by Airflow (intent,
    pool `lake_runs`; the DAG gives it all slots, test_dag_folder_imports.py). Static: lake_run_tasks imports the
    real Airflow, which this file's stubs do not provide."""
    tasks_source = (PIPELINE_ROOT / "dags" / "tasks" / "silver_delta_maintenance_tasks.py").read_text(
        encoding="utf-8"
    )
    lake_run_source = (PIPELINE_ROOT / "dags" / "tasks" / "lake_run_tasks.py").read_text(encoding="utf-8")

    assert _module_constant(lake_run_source, "LAKE_RUNS_POOL") == "lake_runs"
    assert _decorator_pool(tasks_source, "run_silver_maintenance") == "lake_runs"


def test_run_silver_maintenance_decorated_task_exposes_pool():
    """Importing the decorated task exposes the pool on the callable, as
    Airflow's TaskFlow decorator records it."""
    assert tasks.run_silver_maintenance.pool == "lake_runs"


def test_run_silver_maintenance_raises_plain_exception_on_failure_not_systemexit(monkeypatch):
    """Library failures must surface as a normal exception an Airflow task
    can catch cleanly -- never SystemExit (the CLI stage wrappers'
    behaviour, not this task's)."""
    class _FakeConfig:
        target = "minio"

    import silver.maintenance.delta_backend as delta_backend_module
    import silver.maintenance.delta_ops as delta_ops_module
    import silver.maintenance.silver_delta_maintenance as maintenance_module

    monkeypatch.setattr(delta_backend_module, "resolve_delta_config", lambda target: _FakeConfig())
    monkeypatch.setattr(delta_ops_module, "build_s3_client", lambda config: object())
    monkeypatch.setattr(delta_ops_module, "list_silver_tables", lambda s3, config: ["player_states"])

    def _fake_run_maintenance(config, target, tables):
        raise maintenance_module.MaintenanceFailedError(
            "boom", report={"failed_tables": ["player_states"]}
        )

    monkeypatch.setattr(maintenance_module, "run_maintenance", _fake_run_maintenance)

    plan = {"target": "minio", "dry_run": False, "tables": None}
    with pytest.raises(RuntimeError) as exc_info:
        tasks.run_silver_maintenance(plan)
    assert not isinstance(exc_info.value, SystemExit)
