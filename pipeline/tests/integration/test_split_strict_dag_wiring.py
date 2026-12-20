import importlib
import os
import sys
import types
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


class _DagContext:
    current = None


def _iter_task_nodes(value):
    if isinstance(value, (list, tuple, set)):
        for item in value:
            yield from _iter_task_nodes(item)
        return
    if value is None:
        return
    if hasattr(value, "task_id"):
        yield value


class _FakeTaskNode:
    def __init__(self, task_id: str, trigger_rule: str = "all_success", **kwargs):
        self.task_id = task_id
        self.trigger_rule = trigger_rule
        self.kwargs = kwargs
        self.upstream_task_ids: set[str] = set()
        self.downstream_task_ids: set[str] = set()
        current_dag = _DagContext.current
        if current_dag is None:
            raise RuntimeError("Task created outside of DAG context")
        current_dag.add_task(self)

    def set_downstream(self, other):
        for downstream in _iter_task_nodes(other):
            self.downstream_task_ids.add(downstream.task_id)
            downstream.upstream_task_ids.add(self.task_id)

    def __rshift__(self, other):
        self.set_downstream(other)
        return other

    def __rrshift__(self, other):
        for upstream in _iter_task_nodes(other):
            upstream.set_downstream(self)
        return self


class _FakeDAG:
    def __init__(self, dag_id: str):
        self.dag_id = dag_id
        self.task_dict: dict[str, _FakeTaskNode] = {}

    def add_task(self, task: _FakeTaskNode) -> None:
        self.task_dict[task.task_id] = task

    def get_task(self, task_id: str) -> _FakeTaskNode:
        return self.task_dict[task_id]


class _FakeTaskFactory:
    def __init__(self, task_id: str, **defaults):
        self.task_id = task_id
        self.defaults = defaults

    def __call__(self, *args, **kwargs):
        merged = dict(self.defaults)
        merged.update(kwargs)
        trigger_rule = str(merged.pop("trigger_rule", "all_success") or "all_success")
        merged.pop("task_id", None)
        return _FakeTaskNode(
            task_id=self.task_id,
            trigger_rule=trigger_rule,
            **merged,
        )

    def override(self, **kwargs):
        # Like Airflow, an overridden task_id names the task.
        merged = dict(self.defaults)
        merged.update(kwargs)
        return _FakeTaskFactory(str(merged.pop("task_id", self.task_id)), **merged)


class _FakeOperatorPartial:
    def __init__(self, operator_cls, kwargs):
        self.operator_cls = operator_cls
        self.kwargs = kwargs

    def expand(self, **kwargs):
        merged = dict(self.kwargs)
        merged.update(kwargs)
        return self.operator_cls(**merged)


class _FakeBashOperator(_FakeTaskNode):
    @classmethod
    def partial(cls, *args, **kwargs):
        return _FakeOperatorPartial(cls, kwargs)


def _task_decorator(fn=None, **task_kwargs):
    def _build_factory(func):
        task_id = str(task_kwargs.get("task_id") or func.__name__)
        return _FakeTaskFactory(task_id, python_callable=func)

    if fn is not None:
        return _build_factory(fn)
    return _build_factory


def _dag_decorator(*_args, **dag_kwargs):
    def _decorate(func):
        dag_id = str(dag_kwargs.get("dag_id") or func.__name__)

        def _factory(*args, **kwargs):
            dag_obj = _FakeDAG(dag_id=dag_id)
            previous = _DagContext.current
            _DagContext.current = dag_obj
            try:
                func(*args, **kwargs)
            finally:
                _DagContext.current = previous
            return dag_obj

        return _factory

    return _decorate


def _install_split_dag_graph_stubs() -> None:
    for module_name in [
        "dags.cs2_demo_processing_split_strict_backfill",
        "tasks.demo_processing_tasks_s3",
        "tasks.parquet_conversion_tasks",
        "tasks.shared.postgres_helper",
    ]:
        sys.modules.pop(module_name, None)

    airflow_module = types.ModuleType("airflow")
    airflow_decorators = types.ModuleType("airflow.decorators")
    airflow_exceptions = types.ModuleType("airflow.exceptions")
    airflow_sdk = types.ModuleType("airflow.sdk")
    airflow_providers = types.ModuleType("airflow.providers")
    airflow_providers_standard = types.ModuleType("airflow.providers.standard")
    airflow_providers_standard_operators = types.ModuleType("airflow.providers.standard.operators")
    airflow_providers_standard_operators_bash = types.ModuleType("airflow.providers.standard.operators.bash")
    airflow_providers_standard_operators_trigger = types.ModuleType(
        "airflow.providers.standard.operators.trigger_dagrun"
    )
    airflow_operators = types.ModuleType("airflow.operators")
    airflow_operators_bash = types.ModuleType("airflow.operators.bash")
    airflow_operators_trigger = types.ModuleType("airflow.operators.trigger_dagrun")

    airflow_decorators.task = _task_decorator
    airflow_sdk.dag = _dag_decorator
    airflow_exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
    airflow_exceptions.AirflowSkipException = type("AirflowSkipException", (Exception,), {})
    airflow_providers_standard_operators_bash.BashOperator = _FakeBashOperator
    airflow_providers_standard_operators_trigger.TriggerDagRunOperator = _FakeBashOperator
    airflow_operators_bash.BashOperator = _FakeBashOperator
    airflow_operators_trigger.TriggerDagRunOperator = _FakeBashOperator

    demo_tasks_module = types.ModuleType("tasks.demo_processing_tasks_s3")
    demo_tasks_module.enrich_and_clean_parquet_with_postgres = _FakeTaskFactory(
        "enrich_and_clean_parquet_with_postgres"
    )
    demo_tasks_module.lookup_match_key = _FakeTaskFactory("lookup_match_key")
    # trigger_rule="one_failed" matches the real `@task(trigger_rule="one_failed")` decorator on
    # `update_processing_ops_failure_s3` in tasks/demo_processing_tasks_s3.py -- the DAG calls it
    # argless (`update_processing_ops_failure()`), so the trigger_rule must come from the stub's
    # default rather than a call-site override, or this fake graph would not reflect the real
    # trigger_rule at all.
    demo_tasks_module.update_processing_ops_failure_s3 = _FakeTaskFactory(
        "update_processing_ops_failure_s3", trigger_rule="one_failed"
    )
    demo_tasks_module.update_processing_ops_success_s3 = _FakeTaskFactory("update_processing_ops_success_s3")

    parquet_tasks_module = types.ModuleType("tasks.parquet_conversion_tasks")
    parquet_tasks_module.cleanup_local_staging_dir = _FakeTaskFactory("cleanup_local_staging_dir")
    parquet_tasks_module.refuse_duplicate_demos = _FakeTaskFactory("refuse_duplicate_demos")
    parquet_tasks_module.upload_parquet_to_minio = _FakeTaskFactory("upload_parquet_to_minio")

    postgres_module = types.ModuleType("tasks.shared.postgres_helper")
    postgres_module.get_postgres_hook = lambda *args, **kwargs: None

    sys.modules["airflow"] = airflow_module
    sys.modules["airflow.decorators"] = airflow_decorators
    sys.modules["airflow.exceptions"] = airflow_exceptions
    sys.modules["airflow.sdk"] = airflow_sdk
    sys.modules["airflow.providers"] = airflow_providers
    sys.modules["airflow.providers.standard"] = airflow_providers_standard
    sys.modules["airflow.providers.standard.operators"] = airflow_providers_standard_operators
    sys.modules["airflow.providers.standard.operators.bash"] = airflow_providers_standard_operators_bash
    sys.modules["airflow.providers.standard.operators.trigger_dagrun"] = airflow_providers_standard_operators_trigger
    sys.modules["airflow.operators"] = airflow_operators
    sys.modules["airflow.operators.bash"] = airflow_operators_bash
    sys.modules["airflow.operators.trigger_dagrun"] = airflow_operators_trigger
    sys.modules["tasks.demo_processing_tasks_s3"] = demo_tasks_module
    sys.modules["tasks.parquet_conversion_tasks"] = parquet_tasks_module
    sys.modules["tasks.shared.postgres_helper"] = postgres_module


def _import_split_dag_module():
    _install_split_dag_graph_stubs()
    return importlib.import_module("dags.cs2_demo_processing_split_strict_backfill")


def _import_split_dag_graph():
    return _import_split_dag_module().cs2_demo_processing_split_strict_backfill


def _has_path(dag: _FakeDAG, start_task_id: str, end_task_id: str) -> bool:
    visited: set[str] = set()
    queue = [start_task_id]
    while queue:
        current = queue.pop(0)
        if current in visited:
            continue
        visited.add(current)
        downstream = dag.get_task(current).downstream_task_ids
        if end_task_id in downstream:
            return True
        queue.extend(task_id for task_id in downstream if task_id not in visited)
    return False


@pytest.mark.integration
def test_split_strict_dag_checks_for_duplicate_demos_between_enrichment_and_upload():
    dag = _import_split_dag_graph()

    check_task = dag.get_task("refuse_duplicate_demos")
    # Not "all_done": after a failed enrichment the upload must stay blocked.
    assert check_task.trigger_rule == "all_success"
    assert check_task.upstream_task_ids == {"enrich_and_clean_parquet_with_postgres"}
    assert "upload_parquet_to_minio" in check_task.downstream_task_ids
    assert "update_processing_ops_failure_s3" in check_task.downstream_task_ids
    upload_task = dag.get_task("upload_parquet_to_minio")
    assert "enrich_and_clean_parquet_with_postgres" not in upload_task.upstream_task_ids


@pytest.mark.integration
def test_split_strict_dag_upload_pulls_the_landed_over_notes_from_a_landing_check_upstream_of_it():
    from tasks.landing_check_contract import LANDING_CHECK_TASK_ID

    dag = _import_split_dag_graph()

    # upload_parquet_to_minio pulls the notes of demos landed over a foreign copy from this task id; were the
    # check to run under another id, the alert would be lost without an error.
    assert LANDING_CHECK_TASK_ID in dag.task_dict
    assert _has_path(dag, LANDING_CHECK_TASK_ID, "upload_parquet_to_minio")


@pytest.mark.integration
def test_split_strict_dag_dependency_wiring_for_cleanup_fanout():
    dag = _import_split_dag_graph()

    upload_task = dag.get_task("upload_parquet_to_minio")
    assert "update_processing_ops_failure_s3" in upload_task.downstream_task_ids

    cleanup_parquet_task = dag.get_task("cleanup_local_staging_dir")
    assert cleanup_parquet_task.trigger_rule == "all_done"
    assert "update_processing_ops_success_s3" in cleanup_parquet_task.upstream_task_ids
    assert "update_processing_ops_failure_s3" in cleanup_parquet_task.upstream_task_ids
    assert _has_path(dag, "update_processing_ops_success_s3", "cleanup_local_staging_dir")
    assert _has_path(dag, "update_processing_ops_failure_s3", "cleanup_local_staging_dir")

    cleanup_split_task = dag.get_task("cleanup_split_run_dir")
    assert cleanup_split_task.upstream_task_ids == {
        "cleanup_local_staging_dir",
        "update_processing_ops_success_s3",
    }
    assert _has_path(dag, "update_processing_ops_failure_s3", "cleanup_split_run_dir")


@pytest.mark.integration
def test_split_strict_dag_records_success_only_after_the_upload_succeeded():
    dag = _import_split_dag_graph()

    upload_task = dag.get_task("upload_parquet_to_minio")
    gate_task = dag.get_task("gate_successful_upload")
    success_task = dag.get_task("update_processing_ops_success_s3")
    failure_task = dag.get_task("update_processing_ops_failure_s3")

    # upload -> gate -> success, each step only on success of the one before.
    assert gate_task.upstream_task_ids == {"upload_parquet_to_minio"}
    assert gate_task.trigger_rule == "all_success"
    assert "gate_successful_upload" in success_task.upstream_task_ids
    assert success_task.trigger_rule == "all_success"
    assert "update_processing_ops_success_s3" not in upload_task.downstream_task_ids
    # A failing gate reaches the recorder that marks the map as failed.
    assert "update_processing_ops_failure_s3" in gate_task.downstream_task_ids
    assert failure_task.trigger_rule == "one_failed"


@pytest.mark.integration
def test_split_strict_upload_gate_passes_a_successful_upload_through():
    module = _import_split_dag_module()
    upload_result = {"success": True, "match_id": 2389642}

    assert module.require_successful_upload(upload_result) == upload_result


@pytest.mark.integration
@pytest.mark.parametrize(
    "upload_result",
    [
        {"success": False, "error_message": "delta table upload failed"},
        {"match_id": 2389642},
        None,
    ],
    ids=["reported_failure", "no_success_field", "no_result"],
)
def test_split_strict_upload_gate_fails_on_an_upload_that_did_not_succeed(upload_result):
    module = _import_split_dag_module()

    with pytest.raises(module.AirflowFailException, match="Split upload did not succeed"):
        module.require_successful_upload(upload_result)


@pytest.mark.integration
def test_split_strict_dag_import_fails_naming_an_unset_sampling_rate(monkeypatch):
    monkeypatch.delenv("PARSER_SAMPLING_RATE", raising=False)

    with pytest.raises(ValueError, match="PARSER_SAMPLING_RATE is not set"):
        _import_split_dag_graph()


@pytest.mark.integration
def test_split_strict_dag_validates_merged_parquet_before_loading():
    """Validation must run on the ACTUALLY-LOADED parquet, after
    it exists, and must be able to block the load -- not run on a separate report-only JSON
    merge before the parquet merge exists (the old, inverted wiring)."""
    dag = _import_split_dag_graph()

    # merge_split_control_parquet is the single point that produces control_parquet_merged/.
    merge_task = dag.get_task("merge_split_control_parquet")
    assert "validate_split_parser_outputs" in merge_task.upstream_task_ids

    # validate_merged consumes the MERGED parquet output, not the pre-merge parsed payload or
    # the separate JSON-merge report task.
    validate_merged_task_node = dag.get_task("validate_merged")
    assert "merge_split_control_parquet" in validate_merged_task_node.upstream_task_ids
    assert "reconcile_and_validate_split" not in validate_merged_task_node.upstream_task_ids

    # gate_validated_control_parquet sits strictly between validate_merged and enrich: it is the
    # only path from merge_split_control_parquet to enrich_and_clean_parquet_with_postgres, so a
    # failed validation (raised inside the gate task) blocks the load.
    gate_task = dag.get_task("gate_validated_control_parquet")
    assert gate_task.upstream_task_ids == {"merge_split_control_parquet", "validate_merged"}

    enrich_task = dag.get_task("enrich_and_clean_parquet_with_postgres")
    assert enrich_task.upstream_task_ids == {"gate_validated_control_parquet"}
    assert _has_path(dag, "merge_split_control_parquet", "validate_merged")
    assert _has_path(dag, "validate_merged", "gate_validated_control_parquet")
    assert _has_path(dag, "gate_validated_control_parquet", "enrich_and_clean_parquet_with_postgres")
    assert _has_path(dag, "enrich_and_clean_parquet_with_postgres", "upload_parquet_to_minio")

    # The legacy JSON-side reconcile task no longer gates the load: it has no path into
    # enrich/upload at all (report-only -- see reconcile_and_validate_split_task docstring).
    assert not _has_path(dag, "reconcile_and_validate_split", "enrich_and_clean_parquet_with_postgres")
    assert not _has_path(dag, "reconcile_and_validate_split", "merge_split_control_parquet")

    # Old task_ids from the pre-resequence wiring must be gone (renamed/replaced).
    assert "prepare_split_control_parquet" not in dag.task_dict


@pytest.mark.integration
def test_split_strict_dag_gate_failure_directly_reaches_failure_recorder():
    """Fix C1: `gate_validated_control_parquet` must have an
    EXPLICIT edge straight into `update_processing_ops_failure_s3`, not just an implicit path
    through `processed_parquet`/`upload_result`'s upstream_failed propagation. This is a
    robustness fix, not a behavior change (the implicit path already worked -- see the OTHER
    assertions in this test, which cover the pre-existing implicit reachability); the explicit
    edge makes "a gate-block always feeds the failure recorder" a directly-inspectable graph
    property instead of an emergent one that could silently break if the intermediate tasks'
    trigger rules ever changed."""
    dag = _import_split_dag_graph()

    gate_task = dag.get_task("gate_validated_control_parquet")
    failure_task = dag.get_task("update_processing_ops_failure_s3")

    # The explicit edge: direct, not just reachable transitively.
    assert "update_processing_ops_failure_s3" in gate_task.downstream_task_ids
    assert "gate_validated_control_parquet" in failure_task.upstream_task_ids

    # Still reachable via the path graph walk too (belt-and-suspenders with the direct-edge
    # assertion above).
    assert _has_path(dag, "gate_validated_control_parquet", "update_processing_ops_failure_s3")

    # trigger_rule stays "one_failed" -- unchanged by adding the explicit edge -- so the failure
    # recorder still fires correctly on ANY upstream failure, not just the gate's.
    assert failure_task.trigger_rule == "one_failed"


@pytest.mark.integration
def test_split_strict_dag_upload_uses_quarantine_prefix_by_default(monkeypatch):
    """Split-merged Delta output must land in the quarantine prefix by default so it
    never enters the production bronze prefix without explicit QC approval."""
    monkeypatch.delenv("SPLIT_STRICT_BRONZE_PREFIX", raising=False)
    dag = _import_split_dag_graph()

    upload_task = dag.get_task("upload_parquet_to_minio")
    assert upload_task.kwargs.get("bronze_prefix") == "bronze_split_quarantine"


@pytest.mark.integration
def test_split_strict_dag_upload_honors_env_prefix_override(monkeypatch):
    """SPLIT_STRICT_BRONZE_PREFIX env var overrides the default quarantine prefix
    without code change."""
    monkeypatch.setenv("SPLIT_STRICT_BRONZE_PREFIX", "custom_split_quarantine")
    dag = _import_split_dag_graph()

    upload_task = dag.get_task("upload_parquet_to_minio")
    assert upload_task.kwargs.get("bronze_prefix") == "custom_split_quarantine"


def _split_run_dir_cleanup():
    return _import_split_dag_graph().get_task("cleanup_split_run_dir").kwargs["python_callable"]


@pytest.mark.integration
def test_split_strict_run_dir_cleanup_removes_the_run_dir_and_accepts_a_missing_one(tmp_path: Path):
    cleanup = _split_run_dir_cleanup()
    run_dir = tmp_path / "split_run"
    (run_dir / "part_1").mkdir(parents=True)
    (run_dir / "part_1" / "kill_events.parquet").write_bytes(b"parquet-bytes")

    cleanup({"run_dir": str(run_dir)})

    assert not run_dir.exists()
    cleanup({"run_dir": str(run_dir)})


@pytest.mark.integration
def test_split_strict_run_dir_cleanup_fails_when_a_file_cannot_be_deleted(tmp_path: Path, monkeypatch):
    cleanup = _split_run_dir_cleanup()
    run_dir = tmp_path / "split_run"
    run_dir.mkdir()
    (run_dir / "locked.parquet").write_bytes(b"parquet-bytes")

    def _unlink(path, *args, **kwargs):
        raise PermissionError("locked.parquet cannot be deleted")

    monkeypatch.setattr(os, "unlink", _unlink)

    with pytest.raises(PermissionError):
        cleanup({"run_dir": str(run_dir)})

    assert (run_dir / "locked.parquet").exists()
