import importlib
import sys
import types
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


class _DagContext:
    current = None


class _TaskRef:
    def __init__(self, task: "_FakeTaskNode", key: str | None = None):
        self.task = task
        self.key = key

    def __getitem__(self, key: str):
        return _TaskRef(self.task, key)


def _iter_task_nodes(value):
    if isinstance(value, _TaskRef):
        yield value.task
        return
    if isinstance(value, dict):
        for item in value.values():
            yield from _iter_task_nodes(item)
        return
    if isinstance(value, (list, tuple, set)):
        for item in value:
            yield from _iter_task_nodes(item)
        return
    if value is None:
        return
    if isinstance(value, _FakeTaskNode):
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

    def __getitem__(self, key: str) -> _TaskRef:
        return _TaskRef(self, key)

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

    def _create_task(self, args, kwargs):
        merged = dict(self.defaults)
        merged.update(kwargs)
        task_id = str(merged.pop("task_id", self.task_id))
        trigger_rule = str(merged.pop("trigger_rule", "all_success") or "all_success")
        task = _FakeTaskNode(task_id=task_id, trigger_rule=trigger_rule, **merged)

        for value in args:
            for upstream in _iter_task_nodes(value):
                upstream.set_downstream(task)
        for value in kwargs.values():
            for upstream in _iter_task_nodes(value):
                upstream.set_downstream(task)
        return task

    def __call__(self, *args, **kwargs):
        return self._create_task(args, kwargs)

    def partial(self, *args, **kwargs):
        merged = dict(self.defaults)
        merged.update(kwargs)
        return _FakeTaskFactory(str(merged.pop("task_id", self.task_id)), **merged)

    def expand(self, **kwargs):
        return self._create_task((), kwargs)

    def expand_kwargs(self, kwargs):
        return self._create_task((kwargs,), {})

    def override(self, **kwargs):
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
    def __init__(self, *args, **kwargs):
        task_id = str(kwargs.pop("task_id"))
        trigger_rule = str(kwargs.pop("trigger_rule", "all_success") or "all_success")
        super().__init__(task_id=task_id, trigger_rule=trigger_rule, **kwargs)

        for value in args:
            for upstream in _iter_task_nodes(value):
                upstream.set_downstream(self)
        for value in kwargs.values():
            for upstream in _iter_task_nodes(value):
                upstream.set_downstream(self)

    @classmethod
    def partial(cls, *args, **kwargs):
        return _FakeOperatorPartial(cls, kwargs)


def _task_decorator(fn=None, **task_kwargs):
    def _build_factory(func):
        task_id = str(task_kwargs.get("task_id") or func.__name__)
        return _FakeTaskFactory(task_id, function=func)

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


def _install_main_dag_graph_stubs(*, real_batch_context: bool = False) -> None:
    for module_name in [
        "dags.cs2_demo_processing_dag_databricks",
        "tasks.demo_processing_tasks_s3",
        "tasks.parquet_conversion_tasks",
        "tasks.demo_batch_context",
    ]:
        sys.modules.pop(module_name, None)

    airflow_module = types.ModuleType("airflow")
    airflow_exceptions = types.ModuleType("airflow.exceptions")
    airflow_models = types.ModuleType("airflow.models")
    airflow_models_param = types.ModuleType("airflow.models.param")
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

    airflow_exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
    airflow_exceptions.AirflowSkipException = type("AirflowSkipException", (Exception,), {})
    airflow_sdk.task = _task_decorator
    airflow_sdk.dag = _dag_decorator

    class _Param:
        def __init__(self, default=None, **_kwargs):
            self.default = default

    airflow_models_param.Param = _Param

    airflow_providers_standard_operators_bash.BashOperator = _FakeBashOperator
    airflow_providers_standard_operators_trigger.TriggerDagRunOperator = _FakeBashOperator
    airflow_operators_bash.BashOperator = _FakeBashOperator
    airflow_operators_trigger.TriggerDagRunOperator = _FakeBashOperator

    demo_tasks_module = types.ModuleType("tasks.demo_processing_tasks_s3")
    demo_tasks_module.enrich_and_clean_parquet_with_postgres = _FakeTaskFactory(
        "enrich_and_clean_parquet_with_postgres"
    )
    demo_tasks_module.update_processing_ops_success_s3 = _FakeTaskFactory("update_processing_ops_success_s3")
    demo_tasks_module.update_processing_ops_failure_s3 = _FakeTaskFactory("update_processing_ops_failure_s3")

    parquet_tasks_module = types.ModuleType("tasks.parquet_conversion_tasks")
    parquet_tasks_module.merge_match_tables = _FakeTaskFactory("merge_match_tables")
    parquet_tasks_module.refuse_duplicate_demos = _FakeTaskFactory("refuse_duplicate_demos")
    parquet_tasks_module.upload_parquet_to_minio = _FakeTaskFactory("upload_parquet_to_minio")
    parquet_tasks_module.cleanup_local_staging_dir = _FakeTaskFactory("cleanup_local_staging_dir")

    batch_context_module = types.ModuleType("tasks.demo_batch_context")
    batch_context_module.collect_successful_map_results = lambda *args, **kwargs: {}
    batch_context_module.build_demo_feedback_request = lambda *args, **kwargs: {
        "source_dag_id": "dag",
        "source_run_id": "run",
        "reason": "parser_terminal",
        "payload": {},
    }
    batch_context_module.build_demo_download_status_updates = lambda *args, **kwargs: []
    batch_context_module.partition_split_routed_status_updates = (
        lambda status_updates, current_statuses: (list(status_updates or []), [])
    )
    batch_context_module.derive_dem_file_key = lambda *args, **kwargs: "demo.dem"
    batch_context_module.normalize_demo_map_partition = lambda raw, key: int(raw or 1)
    batch_context_module.normalize_batch_demos = lambda *args, **kwargs: []
    batch_context_module.normalize_match_batches = lambda *args, **kwargs: []
    batch_context_module.flatten_match_batches = lambda *args, **kwargs: []
    batch_context_module.force_reprocess_requested = lambda *args, **kwargs: False
    batch_context_module.reject_shared_map_partitions = lambda demos: list(demos)
    batch_context_module.every_demo_already_processed = lambda *args, **kwargs: False
    batch_context_module.group_demos_by_match_id = lambda *args, **kwargs: []
    batch_context_module.enforce_run_fanout_guardrails = lambda *args, **kwargs: {
        "total_matches": 0,
        "total_demos": 0,
        "demos_per_match": [],
        "serialized_payload_bytes": 0,
        "warnings": [],
    }
    batch_context_module.summarize_match_map_results = lambda *args, **kwargs: []
    batch_context_module.build_status_update_payload_bundle = lambda *args, **kwargs: {
        "success_payloads": [],
        "failure_payloads": [],
        "upload_outcomes": [],
    }
    batch_context_module.build_run_observability_artifact = lambda *args, **kwargs: {}
    batch_context_module.summarize_multi_match_run_outcomes = lambda *args, **kwargs: {}
    batch_context_module.evaluate_final_outcome_mode = lambda *args, **kwargs: {
        "mode": "best_effort",
        "should_fail": False,
        "failure_reason": None,
        "warning_message": None,
    }
    batch_context_module.filter_unprocessed_demos = lambda *args, **kwargs: ([], [])

    sys.modules["airflow"] = airflow_module
    sys.modules["airflow.exceptions"] = airflow_exceptions
    sys.modules["airflow.models"] = airflow_models
    sys.modules["airflow.models.param"] = airflow_models_param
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
    if not real_batch_context:
        sys.modules["tasks.demo_batch_context"] = batch_context_module


def _import_main_dag_graph():
    _install_main_dag_graph_stubs()
    module = importlib.import_module("dags.cs2_demo_processing_dag_databricks")
    return module.cs2_demo_processing_dag_databricks


def _import_main_dag_module():
    _install_main_dag_graph_stubs()
    return importlib.import_module("dags.cs2_demo_processing_dag_databricks")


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
def test_main_dag_dependency_wiring_for_cleanup_fanout():
    dag = _import_main_dag_graph()

    upload_task = dag.get_task("upload_parquet_to_minio")
    assert "register_uploaded_delta_tables_in_trino" not in dag.task_dict
    assert "build_status_update_payload_bundle" in upload_task.downstream_task_ids
    assert _has_path(dag, "upload_parquet_to_minio", "update_processing_ops_success_s3")

    cleanup_parquet_task = dag.get_task("cleanup_local_staging_dir")
    assert cleanup_parquet_task.trigger_rule == "all_done"
    assert "update_processing_ops_success_s3" in cleanup_parquet_task.upstream_task_ids
    assert "update_processing_ops_failure_s3" in cleanup_parquet_task.upstream_task_ids
    assert _has_path(dag, "update_processing_ops_success_s3", "cleanup_local_staging_dir")
    assert _has_path(dag, "update_processing_ops_failure_s3", "cleanup_local_staging_dir")

    cleanup_merged_task = dag.get_task("cleanup_merged_staging_dir")
    assert cleanup_merged_task.trigger_rule == "all_done"
    assert "update_processing_ops_success_s3" in cleanup_merged_task.upstream_task_ids
    assert "update_processing_ops_failure_s3" in cleanup_merged_task.upstream_task_ids
    assert "merge_match_tables" in cleanup_merged_task.upstream_task_ids

    summary_task = dag.get_task("emit_match_outcome_summary")
    assert summary_task is not None
    assert _has_path(dag, "cleanup_local_staging_dir", "emit_match_outcome_summary")
    assert _has_path(dag, "cleanup_merged_staging_dir", "emit_match_outcome_summary")


@pytest.mark.integration
def test_main_dag_checks_for_duplicate_demos_before_maps_are_collected():
    dag = _import_main_dag_graph()

    check_task = dag.get_task("refuse_duplicate_demos")
    assert check_task.trigger_rule == "all_done"
    assert "enrich_and_clean_parquet_with_postgres" in check_task.upstream_task_ids
    assert "collect_match_group_results" in check_task.downstream_task_ids
    collect_task = dag.get_task("collect_match_group_results")
    assert "enrich_and_clean_parquet_with_postgres" not in collect_task.downstream_task_ids
    assert _has_path(dag, "refuse_duplicate_demos", "upload_parquet_to_minio")


@pytest.mark.integration
def test_main_dag_upload_pulls_the_landed_over_notes_from_a_landing_check_upstream_of_it():
    from tasks.landing_check_contract import LANDING_CHECK_TASK_ID

    dag = _import_main_dag_graph()

    # upload_parquet_to_minio pulls the notes of demos landed over a foreign copy from this task id; were the
    # check to run under another id, the alert would be lost without an error.
    assert LANDING_CHECK_TASK_ID in dag.task_dict
    assert _has_path(dag, LANDING_CHECK_TASK_ID, "upload_parquet_to_minio")


@pytest.mark.integration
def test_main_dag_dependency_wiring_for_multi_match_grouped_fanout():
    dag = _import_main_dag_graph()

    assert _has_path(dag, "attach_match_keys_to_demos", "prepare_parser_context")
    assert _has_path(dag, "collect_match_group_results", "collect_merge_inputs_for_run")
    assert _has_path(dag, "collect_merge_inputs_for_run", "merge_match_tables")
    assert _has_path(dag, "merge_match_tables", "upload_parquet_to_minio")

    assert _has_path(dag, "upload_parquet_to_minio", "build_status_update_payload_bundle")
    assert _has_path(dag, "build_status_update_payload_bundle", "build_success_update_payloads")
    assert _has_path(dag, "build_success_update_payloads", "update_processing_ops_success_s3")
    assert _has_path(dag, "build_status_update_payload_bundle", "build_failure_update_payloads")
    assert _has_path(dag, "build_failure_update_payloads", "update_processing_ops_failure_s3")

    with pytest.raises(KeyError):
        dag.get_task("collect_successful_match_groups")
    with pytest.raises(KeyError):
        dag.get_task("collect_merge_inputs_by_match")


@pytest.mark.integration
def test_collect_run_merge_inputs_flattens_all_successful_results_in_deterministic_order():
    module = _import_main_dag_module()

    grouped_results = [
        {
            "match_id": 2002,
            "success_count": 2,
            "failure_count": 0,
            "successful_results": [
                {"match_id": 2002, "map_partition": 2, "dem_file_key": "b.dem", "s3_key": "s3://bucket/b"},
                {"match_id": 2002, "map_partition": 1, "dem_file_key": "a.dem", "s3_key": "s3://bucket/a"},
            ],
        },
        {
            "match_id": 1001,
            "success_count": 1,
            "failure_count": 1,
            "successful_results": [
                {"match_id": 1001, "map_partition": 3, "dem_file_key": "z.dem", "s3_key": "s3://bucket/z"},
            ],
        },
        {
            "match_id": 3003,
            "success_count": 0,
            "failure_count": 1,
            "successful_results": [],
        },
    ]

    flattened = module.collect_run_merge_inputs(grouped_results)
    assert [(item["match_id"], item["map_partition"], item["dem_file_key"]) for item in flattened] == [
        (1001, 3, "z.dem"),
        (2002, 1, "a.dem"),
        (2002, 2, "b.dem"),
    ]


def test_parser_input_bases_come_from_the_environment(monkeypatch):
    module = _import_main_dag_module()
    monkeypatch.setenv("PARSER_ALLOWED_INPUT_BASES", "/srv/demos/, /data/more")

    assert module._parser_allowed_input_bases() == ["/srv/demos", "/data/more"]


def test_parser_command_passes_the_configured_sampling_rate(monkeypatch):
    monkeypatch.setenv("PARSER_SAMPLING_RATE", "64")
    module = _import_main_dag_module()

    command = module._build_parser_bash_command("/data/demos/map.dem", "/tmp/staging")

    assert "-sampling \\\n  64 " in command


def test_main_dag_import_fails_naming_an_unset_sampling_rate(monkeypatch):
    monkeypatch.delenv("PARSER_SAMPLING_RATE", raising=False)

    with pytest.raises(ValueError, match="PARSER_SAMPLING_RATE is not set"):
        _import_main_dag_module()


def test_parser_input_bases_unset_fails_naming_the_variable(monkeypatch):
    module = _import_main_dag_module()
    monkeypatch.delenv("PARSER_ALLOWED_INPUT_BASES", raising=False)

    with pytest.raises(ValueError, match="PARSER_ALLOWED_INPUT_BASES"):
        module._parser_allowed_input_bases()


_PAYLOAD = {
    "match_id": 2389331,
    "demos": [
        {"demo_local_path": "/data/demos/2389331-m1.dem"},
        {"demo_local_path": "/data/demos/2389331-m2.dem"},
    ],
}


class _OpsHook:
    """The ops table: the demos whose parse already succeeded."""

    def __init__(self, processed_dem_file_keys):
        self.processed_dem_file_keys = set(processed_dem_file_keys)

    def get_records(self, _query, parameters):
        return [(1,)] if parameters[1] in self.processed_dem_file_keys else []


class _TaskInstance:
    def __init__(self, batch_context):
        self.batch_context = batch_context

    def xcom_pull(self, task_ids, key="return_value"):
        assert (task_ids, key) == ("prepare_batch_context", "return_value")
        return self.batch_context


def _import_main_dag_with_batch_context(monkeypatch, *, processed_dem_file_keys=()):
    """The main DAG with its real batch helpers, over an ops table holding the given processed demos."""
    _install_main_dag_graph_stubs(real_batch_context=True)
    module = importlib.import_module("dags.cs2_demo_processing_dag_databricks")
    postgres_helper = types.ModuleType("tasks.shared.postgres_helper")
    postgres_helper.get_postgres_hook = lambda: _OpsHook(processed_dem_file_keys)
    monkeypatch.setitem(sys.modules, "tasks.shared.postgres_helper", postgres_helper)
    # The status update and the wake request are Postgres writes; the outcome of the run does not depend on them.
    monkeypatch.setattr(module, "build_demo_download_status_updates", lambda summary: [])
    monkeypatch.setattr(module, "DEMO_FEEDBACK_WAKE_ENABLED", False)
    return module


def _task_function(module, task_id):
    return module.cs2_demo_processing_dag_databricks.get_task(task_id).kwargs["function"]


def _prepare_batch_context(module, conf=_PAYLOAD):
    dag_run = types.SimpleNamespace(conf=conf)
    return _task_function(module, "prepare_batch_context")(dag_run=dag_run)


def _emit_summary(module, grouped_results, batch_context):
    bundle = module.build_status_update_payload_bundle(grouped_results=grouped_results, upload_results=None)
    return _task_function(module, "emit_match_outcome_summary")(
        grouped_results=grouped_results,
        payload_bundle=bundle,
        batch_context_value=batch_context,
    )


def _merge_inputs(module, grouped_results, batch_context):
    return _task_function(module, "collect_merge_inputs_for_run")(grouped_results, ti=_TaskInstance(batch_context))


@pytest.mark.integration
@pytest.mark.parametrize("outcome_mode", ["best_effort", "strict"])
def test_main_dag_run_with_every_demo_already_processed_skips_the_work_and_passes(monkeypatch, outcome_mode):
    module = _import_main_dag_with_batch_context(
        monkeypatch,
        processed_dem_file_keys=["2389331-m1.dem", "2389331-m2.dem"],
    )
    monkeypatch.setattr(module, "FINAL_OUTCOME_MODE", outcome_mode)

    batch_context = _prepare_batch_context(module)

    assert batch_context["demos"] == []
    assert batch_context["skipped_dem_file_keys"] == ["2389331-m1.dem", "2389331-m2.dem"]
    with pytest.raises(module.AirflowSkipException):
        _task_function(module, "collect_batch_demos_for_mapping")(batch_context)
    with pytest.raises(module.AirflowSkipException):
        _merge_inputs(module, [], batch_context)
    assert _emit_summary(module, [], batch_context)["total_matches"] == 0


@pytest.mark.integration
@pytest.mark.parametrize("outcome_mode", ["best_effort", "strict"])
def test_main_dag_run_with_one_new_demo_that_fails_still_fails(monkeypatch, outcome_mode):
    module = _import_main_dag_with_batch_context(monkeypatch, processed_dem_file_keys=["2389331-m1.dem"])
    monkeypatch.setattr(module, "FINAL_OUTCOME_MODE", outcome_mode)
    batch_context = _prepare_batch_context(module)
    demos = _task_function(module, "collect_batch_demos_for_mapping")(batch_context)
    assert [demo["dem_file_key"] for demo in demos] == ["2389331-m2.dem"]
    grouped_results = module.summarize_match_map_results(demos, [])

    with pytest.raises(module.AirflowFailException, match="No successful map outputs"):
        _merge_inputs(module, grouped_results, batch_context)
    with pytest.raises(module.AirflowFailException, match="Final outcome"):
        _emit_summary(module, grouped_results, batch_context)


_SHARED_PARTITION_PAYLOAD = {
    "matches": [
        {
            "match_id": 2389331,
            "demos": [
                {"demo_local_path": "/data/demos/alpha-vs-bravo-m1-ancient.dem"},
                {"demo_local_path": "/data/demos/alpha-vs-bravo-m2mirage.dem"},
            ],
        },
        {
            "match_id": 2389332,
            "demos": [{"demo_local_path": "/data/demos/charlie-vs-delta-m1-nuke.dem"}],
        },
    ]
}


@pytest.mark.integration
def test_main_dag_fails_the_demos_of_a_match_with_a_shared_map_partition_without_parsing(monkeypatch):
    module = _import_main_dag_with_batch_context(monkeypatch)

    demos = _prepare_batch_context(module, _SHARED_PARTITION_PAYLOAD)["demos"]

    assert [(demo["match_id"], "rejection_reason" in demo) for demo in demos] == [
        (2389331, True),
        (2389331, True),
        (2389332, False),
    ]

    # The demo files do not exist: a rejected demo is not looked for, let alone parsed.
    parser_context = _task_function(module, "prepare_parser_context")({**demos[0], "match_key": 7})
    parser_result = _task_function(module, "parse_parser_output")(parser_context_value=parser_context)

    assert "-input" not in parser_context["parser_bash_command"]
    assert parser_result["success"] is False
    assert parser_result["error_message"] == demos[0]["rejection_reason"]
    assert (parser_result["match_id"], parser_result["match_key"], parser_result["map_partition"]) == (2389331, 7, 1)
    assert parser_result["parquet_files"] == []


@pytest.mark.integration
def test_main_dag_rejects_a_new_demo_sharing_the_map_partition_of_a_processed_one(monkeypatch):
    module = _import_main_dag_with_batch_context(
        monkeypatch, processed_dem_file_keys=["alpha-vs-bravo-m1-ancient.dem"]
    )

    demos = _prepare_batch_context(module, _SHARED_PARTITION_PAYLOAD)["demos"]

    assert [(demo["dem_file_key"], "rejection_reason" in demo) for demo in demos] == [
        ("alpha-vs-bravo-m2mirage.dem", True),
        ("charlie-vs-delta-m1-nuke.dem", False),
    ]


@pytest.mark.integration
def test_main_dag_carries_a_given_map_partition_to_the_success_status_payload(monkeypatch, tmp_path):
    module = _import_main_dag_with_batch_context(monkeypatch)
    demo_path = tmp_path / "alpha-vs-bravo-m2mirage.dem"
    demo_path.write_bytes(b"demo")
    monkeypatch.setenv("PARSER_ALLOWED_INPUT_BASES", str(tmp_path))
    monkeypatch.setattr(module, "PARSER_LOCAL_BASE_DIR", str(tmp_path / "staging"))
    conf = {"match_id": 2389331, "demos": [{"demo_local_path": str(demo_path), "map_partition": 2}]}

    demo = _prepare_batch_context(module, conf)["demos"][0]
    parser_context = _task_function(module, "prepare_parser_context")({**demo, "match_key": 7})
    staging_dir = Path(parser_context["local_parquet_path"])
    for name in module.PARSER_REQUIRED_PARQUET_FILES:
        (staging_dir / name).write_bytes(b"PAR1")
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    parser_result = _task_function(module, "parse_parser_output")(parser_context_value=parser_context)
    grouped_results = module.summarize_match_map_results([demo], [parser_result])
    bundle = module.build_status_update_payload_bundle(
        grouped_results=grouped_results,
        upload_results={"match_id": 2389331, "success": True, "uploaded_files": ["kill_events"]},
    )

    status_result = bundle["success_payloads"][0]["parse_result"]
    assert (status_result["map_partition"], status_result["explicit_map_partition"]) == (2, 2)


@pytest.mark.integration
def test_main_dag_run_without_a_batch_context_is_not_taken_for_a_run_with_no_work(monkeypatch):
    module = _import_main_dag_with_batch_context(monkeypatch)
    monkeypatch.setattr(module, "FINAL_OUTCOME_MODE", "best_effort")

    with pytest.raises(module.AirflowFailException, match="No successful map outputs"):
        _merge_inputs(module, [], None)
    with pytest.raises(module.AirflowFailException, match="no matches uploaded successfully"):
        _emit_summary(module, [], None)


@pytest.mark.integration
def test_main_dag_merge_input_task_has_no_direct_dependency_on_the_batch_context():
    dag = _import_main_dag_graph()

    # A direct one would turn its failure after a failed prepare_batch_context into upstream_failed.
    assert dag.get_task("collect_merge_inputs_for_run").upstream_task_ids == {"collect_match_group_results"}
