"""Missing-p1 orphan split-set detection.

Covers the bug where `prepare_split_parser_context_task` assigned part_number by POSITION
(`enumerate(keys, start=1)`) instead of by the actual `-pN.dem` token on each key. A split set
whose lowest real part is `-p2` (i.e. `-p1` is missing/never uploaded -- the observed
"3dmax-fokus dust2" case) must be detected and refused, NOT silently renumbered so that `-p2`
becomes `part_1`.

Two layers are tested:
  1. The pure helpers (`_split_part_num`, `_sorted_split_keys`, `_min_split_part_number`) that do
     the actual `-pN` parsing and min-part computation.
  2. The real `prepare_split_parser_context_task` closure, captured while walking the DAG body
     using the same fake-DAG-graph infrastructure as
     `tests/integration/test_split_strict_dag_wiring.py` (so the pipeline's TaskFlow-style
     `x = some_task(...)` calls and `>>` wiring don't explode during import), to prove the orphan
     check is actually wired into the task and fires with a distinct, greppable reason
     (`missing_p1_orphan_split_set`) BEFORE any positional renumbering happens.
"""

import importlib
import sys
import types
from pathlib import Path
from typing import Any, Callable, Dict

import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


# ---------------------------------------------------------------------------
# Layer 2 infra: fake DAG-graph builder, copied from
# tests/integration/test_split_strict_dag_wiring.py's proven pattern (so TaskFlow-style calls and
# `>>` wiring in the real pipeline body execute harmlessly), extended to additionally capture the
# REAL underlying function per task_id for direct, test-controlled invocation.
# ---------------------------------------------------------------------------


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
        self.upstream_task_ids: set = set()
        self.downstream_task_ids: set = set()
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

    def __getitem__(self, _key):
        # Some pipeline code does `parser_context['some_key']`-style XCom access on a task
        # result; returning self keeps the wiring graph walk alive without needing real data.
        return self


class _FakeDAG:
    def __init__(self, dag_id: str):
        self.dag_id = dag_id
        self.task_dict: Dict[str, _FakeTaskNode] = {}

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


def _make_task_decorator(captured_tasks: Dict[str, Callable[..., Any]]):
    def _task_decorator(fn=None, **task_kwargs):
        def _build_factory(func):
            task_id = str(task_kwargs.get("task_id") or func.__name__)
            captured_tasks[task_id] = func
            return _FakeTaskFactory(task_id)

        if fn is not None:
            return _build_factory(fn)
        return _build_factory

    return _task_decorator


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


def _install_split_dag_graph_stubs(captured_tasks: Dict[str, Callable[..., Any]]) -> None:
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

    airflow_decorators.task = _make_task_decorator(captured_tasks)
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
    demo_tasks_module.update_processing_ops_failure_s3 = _FakeTaskFactory("update_processing_ops_failure_s3")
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


def _import_split_module():
    """Plain module import for testing module-level pure helper functions.

    Uses the same stub set as the graph-capturing import, minus the graph bookkeeping, since
    pure-helper tests don't need to walk the DAG body.
    """
    captured_tasks: Dict[str, Callable[..., Any]] = {}
    _install_split_dag_graph_stubs(captured_tasks)
    module = importlib.import_module("dags.cs2_demo_processing_split_strict_backfill")
    return module


def _get_prepare_split_parser_context_task():
    """Import the module fresh, walk its DAG body (via the fake graph) to capture task closures,
    and return the module plus the real `prepare_split_parser_context_task` function."""
    captured_tasks: Dict[str, Callable[..., Any]] = {}
    _install_split_dag_graph_stubs(captured_tasks)
    module = importlib.import_module("dags.cs2_demo_processing_split_strict_backfill")
    assert "prepare_split_parser_context" in captured_tasks, (
        "prepare_split_parser_context task was not captured; DAG body did not execute as expected"
    )
    return module, captured_tasks["prepare_split_parser_context"]


class _FakeDagRun:
    def __init__(self, conf: Dict[str, Any]):
        self.conf = conf


# ---------------------------------------------------------------------------
# Layer 1: pure helper unit tests
# ---------------------------------------------------------------------------


def test_split_part_num_extracts_actual_part_number():
    module = _import_split_module()
    assert module._split_part_num("2389642/faze-vs-3dmax-m1-inferno-p1.dem") == 1
    assert module._split_part_num("2389642/faze-vs-3dmax-m1-inferno-p2.dem") == 2
    assert module._split_part_num("2389642/faze-vs-3dmax-m1-inferno-p10.dem") == 10


def test_split_part_num_unknown_when_no_token():
    module = _import_split_module()
    assert module._split_part_num("2389642/faze-vs-3dmax-m1-inferno.dem") == module._UNKNOWN_SPLIT_PART_NUM


def test_sorted_split_keys_normal_set_orders_by_part_and_starts_at_p1():
    module = _import_split_module()
    keys = [
        "2389642/faze-vs-3dmax-m1-inferno-p2.dem",
        "2389642/faze-vs-3dmax-m1-inferno-p1.dem",
    ]
    sorted_keys = module._sorted_split_keys(keys)
    assert sorted_keys == [
        "2389642/faze-vs-3dmax-m1-inferno-p1.dem",
        "2389642/faze-vs-3dmax-m1-inferno-p2.dem",
    ]
    assert module._min_split_part_number(sorted_keys) == 1


def test_sorted_split_keys_three_part_normal_set_orders_correctly():
    module = _import_split_module()
    keys = [
        "2392808/bestia-tricked-m1-overpass-p3.dem",
        "2392808/bestia-tricked-m1-overpass-p1.dem",
        "2392808/bestia-tricked-m1-overpass-p2.dem",
    ]
    sorted_keys = module._sorted_split_keys(keys)
    assert [module._split_part_num(k) for k in sorted_keys] == [1, 2, 3]
    assert module._min_split_part_number(sorted_keys) == 1


def test_min_split_part_number_detects_missing_p1_p2_p3_only():
    """Acceptance (a): a p2/p3-only set (min part = 2, no p1) must be detected as orphan."""
    module = _import_split_module()
    keys = [
        "2393227/liquid-3dmax-m1-nuke-p3.dem",
        "2393227/liquid-3dmax-m1-nuke-p2.dem",
    ]
    sorted_keys = module._sorted_split_keys(keys)
    # NOT renumbered 1,2 -- the real part numbers are still 2 and 3.
    assert [module._split_part_num(k) for k in sorted_keys] == [2, 3]
    assert module._min_split_part_number(sorted_keys) == 2
    assert module._min_split_part_number(sorted_keys) > 1


def test_min_split_part_number_lone_p2_case():
    """Acceptance (b): the lone single `-p2` case is also detected as missing p1 by the helper.
    The orphan check in prepare_split_parser_context_task now runs BEFORE the >=2-keys guard, so
    this lone-key case fails with the distinct `missing_p1_orphan_split_set` reason -- see
    test_prepare_split_parser_context_lone_p2_fails_not_renumbered below -- but the helper itself
    must not treat a lone p2 as "start at 1" either)."""
    module = _import_split_module()
    keys = ["2393100/3dmax-fokus-dust2-p2.dem"]
    assert module._min_split_part_number(keys) == 2
    assert module._min_split_part_number(keys) > 1


# ---------------------------------------------------------------------------
# Layer 1b: `_split_part_set_defect`
# (contiguity + uniqueness generalization, not just min>1).
# ---------------------------------------------------------------------------


def test_split_part_set_defect_normal_p1_p2_set_is_clean():
    module = _import_split_module()
    keys = [
        "2389642/faze-vs-3dmax-m1-inferno-p1.dem",
        "2389642/faze-vs-3dmax-m1-inferno-p2.dem",
    ]
    assert module._split_part_set_defect(module._sorted_split_keys(keys)) is None


def test_split_part_set_defect_normal_three_part_set_is_clean():
    module = _import_split_module()
    keys = [
        "2392808/bestia-tricked-m1-overpass-p1.dem",
        "2392808/bestia-tricked-m1-overpass-p2.dem",
        "2392808/bestia-tricked-m1-overpass-p3.dem",
    ]
    assert module._split_part_set_defect(module._sorted_split_keys(keys)) is None


def test_split_part_set_defect_missing_p1_still_detected():
    """Existing missing-p1 case (min part > 1) must still be caught by the generalized check,
    with the SAME distinct `missing_p1_orphan_split_set` reason string as before."""
    module = _import_split_module()
    keys = [
        "2393227/liquid-3dmax-m1-nuke-p2.dem",
        "2393227/liquid-3dmax-m1-nuke-p3.dem",
    ]
    defect = module._split_part_set_defect(module._sorted_split_keys(keys))
    assert defect is not None
    assert "missing_p1_orphan_split_set" in defect


def test_split_part_set_defect_lone_p2_still_detected():
    module = _import_split_module()
    keys = ["2393100/3dmax-fokus-dust2-p2.dem"]
    defect = module._split_part_set_defect(keys)
    assert defect is not None
    assert "missing_p1_orphan_split_set" in defect


def test_split_part_set_defect_lone_p1_is_clean():
    module = _import_split_module()
    keys = ["2393555/vitality-navi-m1-ancient-p1.dem"]
    assert module._split_part_set_defect(keys) is None


def test_split_part_set_defect_bo1_lone_tokenless_key_is_clean():
    module = _import_split_module()
    keys = ["2393300/bestiaac-crashers-dust2.dem"]
    assert module._split_part_set_defect(keys) is None


def test_split_part_set_defect_missing_middle_p1_p3_detected():
    """Review fix D -- THE case the old `min>1` guard could NOT catch: p2 is missing but p1
    IS present (min part number == 1), so the old check saw nothing wrong and would have
    positionally renumbered [p1, p3] to part_1=p1, part_2=p3 -- silently mislabeling the real
    part 3 as part 2. The new contiguity check must catch this."""
    module = _import_split_module()
    keys = [
        "2393083/spirit-vs-vitality-m1-ancient-p1.dem",
        "2393083/spirit-vs-vitality-m1-ancient-p3.dem",
    ]
    sorted_keys = module._sorted_split_keys(keys)
    assert [module._split_part_num(k) for k in sorted_keys] == [1, 3]
    defect = module._split_part_set_defect(sorted_keys)
    assert defect is not None
    assert "missing_middle_part_in_split_set" in defect
    assert "missing_p1_orphan_split_set" not in defect


def test_split_part_set_defect_duplicate_part_number_detected():
    """Review fix D -- the other case the old `min>1` guard could NOT catch: a duplicate
    -p1.dem key (min part number == 1, so old check passed) still gets positionally renumbered
    into 3 distinct parts even though there are only 2 real source files."""
    module = _import_split_module()
    keys = [
        "2393082/m8s-vs-g2-m1-mirage-p1.dem",
        "2393082/m8s-vs-g2-m1-mirage-dup-p1.dem",  # duplicate -p1.dem token, different filename
        "2393082/m8s-vs-g2-m1-mirage-p2.dem",
    ]
    sorted_keys = module._sorted_split_keys(keys)
    assert [module._split_part_num(k) for k in sorted_keys] == [1, 1, 2]
    defect = module._split_part_set_defect(sorted_keys)
    assert defect is not None
    assert "duplicate_part_number_in_split_set" in defect


def test_split_part_set_defect_tokenless_key_in_multi_key_set_detected():
    """Review fix D: a `.dem` key that passes the `.lower().endswith('.dem')` filter in
    `prepare_split_parser_context_task` but carries NO valid `-pN` token, appearing ALONGSIDE
    other split keys that DO have tokens, must not silently bypass via
    `_UNKNOWN_SPLIT_PART_NUM`'s end-of-sort placement -- `_sorted_split_keys` would put it last
    and the positional renumbering loop would still assign it a `part_number`, growing the set to
    N+1 "parts" when only N are real."""
    module = _import_split_module()
    keys = [
        "2393227/liquid-3dmax-m1-nuke-p1.dem",
        "2393227/liquid-3dmax-m1-nuke-p2.dem",
        "2393227/liquid-3dmax-m1-nuke-extra.dem",  # no -pN token
    ]
    sorted_keys = module._sorted_split_keys(keys)
    defect = module._split_part_set_defect(sorted_keys)
    assert defect is not None
    assert "tokenless_key_in_split_set" in defect


# ---------------------------------------------------------------------------
# Layer 2: real task wiring -- prove the check fires inside
# prepare_split_parser_context_task itself, before renumbering.
# ---------------------------------------------------------------------------


def test_prepare_split_parser_context_normal_p1_p2_set_still_works_unchanged():
    """No false positive: a normal p1,p2 set must NOT raise the orphan error and must number
    part_dirs/part_specs starting at part_number=1 for the real -p1 key."""
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2389642,
        "map_group_key": "faze-vs-3dmax-m1-inferno",
        "s3_keys": [
            "2389642/faze-vs-3dmax-m1-inferno-p1.dem",
            "2389642/faze-vs-3dmax-m1-inferno-p2.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    real_exists = module.os.path.exists
    real_isfile = module.os.path.isfile
    module.os.path.exists = lambda _p: True
    module.os.path.isfile = lambda _p: True
    try:
        result = prepare_fn(dag_run=dag_run)
    finally:
        module.os.path.exists = real_exists
        module.os.path.isfile = real_isfile

    assert [spec["part_number"] for spec in result["part_specs"]] == [1, 2]
    assert result["part_specs"][0]["s3_key"] == "2389642/faze-vs-3dmax-m1-inferno-p1.dem"
    assert result["part_specs"][1]["s3_key"] == "2389642/faze-vs-3dmax-m1-inferno-p2.dem"
    assert result["s3_keys"] == [
        "2389642/faze-vs-3dmax-m1-inferno-p1.dem",
        "2389642/faze-vs-3dmax-m1-inferno-p2.dem",
    ]


def test_prepare_split_parser_context_three_part_normal_set_still_works_unchanged():
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2392808,
        "map_group_key": "bestia-tricked-m1-overpass",
        "s3_keys": [
            "2392808/bestia-tricked-m1-overpass-p1.dem",
            "2392808/bestia-tricked-m1-overpass-p2.dem",
            "2392808/bestia-tricked-m1-overpass-p3.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    real_exists = module.os.path.exists
    real_isfile = module.os.path.isfile
    module.os.path.exists = lambda _p: True
    module.os.path.isfile = lambda _p: True
    try:
        result = prepare_fn(dag_run=dag_run)
    finally:
        module.os.path.exists = real_exists
        module.os.path.isfile = real_isfile

    assert [spec["part_number"] for spec in result["part_specs"]] == [1, 2, 3]


def test_prepare_split_parser_context_missing_p1_orphan_fails_with_distinct_reason():
    """Acceptance (a): p2/p3-only set must fail with the distinct missing_p1_orphan_split_set
    reason and must NOT reach the renumbering loop (part_dirs/part_specs are never built)."""
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2393227,
        "map_group_key": "liquid-3dmax-m1-nuke",
        "s3_keys": [
            "2393227/liquid-3dmax-m1-nuke-p2.dem",
            "2393227/liquid-3dmax-m1-nuke-p3.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    with pytest.raises(module.AirflowFailException) as exc_info:
        prepare_fn(dag_run=dag_run)

    message = str(exc_info.value)
    assert "missing_p1_orphan_split_set" in message
    assert "-p2.dem" in message


def test_prepare_split_parser_context_missing_middle_p1_p3_fails_not_renumbered():
    """Review fix D -- THE load-bearing wiring test for the contiguity generalization.

    [p1, p3] (p2 lost) has min part number == 1, so the OLD `min>1`-only guard would have let
    this straight through to the positional renumbering loop, which would assign part_number=1
    to the real p1 and part_number=2 to the real p3 -- silently mislabeling part 3's content as
    part 2. Without the fix in `_split_part_set_defect` (contiguity check), this call would NOT
    raise and `prepare_fn` would return `part_specs` with `[1, 2]` instead of failing. With the
    fix, it must raise with the distinct `missing_middle_part_in_split_set` reason before any
    part_dirs/part_specs are built."""
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2393083,
        "map_group_key": "spirit-vs-vitality-m1-ancient",
        "s3_keys": [
            "2393083/spirit-vs-vitality-m1-ancient-p1.dem",
            "2393083/spirit-vs-vitality-m1-ancient-p3.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    with pytest.raises(module.AirflowFailException) as exc_info:
        prepare_fn(dag_run=dag_run)

    message = str(exc_info.value)
    assert "missing_middle_part_in_split_set" in message
    assert "missing_p1_orphan_split_set" not in message


def test_prepare_split_parser_context_duplicate_p1_p1_p2_fails_not_renumbered():
    """Review fix D -- THE load-bearing wiring test for the uniqueness generalization.

    [p1, p1, p2] (a duplicate p1 upload) also has min part number == 1, so the OLD guard would
    have let it through and positionally renumbered 3 keys into part_1/part_2/part_3 even though
    there are only 2 distinct real source parts -- one of them counted twice. Without the fix,
    this call would NOT raise. With the fix, it must raise with the distinct
    `duplicate_part_number_in_split_set` reason."""
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2393082,
        "map_group_key": "m8s-vs-g2-m1-mirage",
        "s3_keys": [
            "2393082/m8s-vs-g2-m1-mirage-p1.dem",
            "2393082/m8s-vs-g2-m1-mirage-dup-p1.dem",
            "2393082/m8s-vs-g2-m1-mirage-p2.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    with pytest.raises(module.AirflowFailException) as exc_info:
        prepare_fn(dag_run=dag_run)

    message = str(exc_info.value)
    assert "duplicate_part_number_in_split_set" in message


def test_prepare_split_parser_context_tokenless_key_in_multi_key_set_fails():
    """Review fix D: a `.dem` key with no valid `-pN` token, appearing alongside keys that DO
    have tokens, must be rejected rather than silently sorted to the end and positionally
    renumbered as an extra part."""
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2393227,
        "map_group_key": "liquid-3dmax-m1-nuke",
        "s3_keys": [
            "2393227/liquid-3dmax-m1-nuke-p1.dem",
            "2393227/liquid-3dmax-m1-nuke-p2.dem",
            "2393227/liquid-3dmax-m1-nuke-extra.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    with pytest.raises(module.AirflowFailException) as exc_info:
        prepare_fn(dag_run=dag_run)

    message = str(exc_info.value)
    assert "tokenless_key_in_split_set" in message


def test_prepare_split_parser_context_lone_p2_fails_not_renumbered():
    """Acceptance (b): the lone single `-p2` case must fail with the SPECIFIC
    `missing_p1_orphan_split_set` reason (not the generic '>=2 split keys' message), and must NOT
    be silently treated as part_1. The orphan check (min known part number > 1) now runs BEFORE
    the `len(keys) < 2` guard specifically so this lone-orphan case is distinguishable from other
    reasons a split set can be rejected (e.g. a genuinely single, non-split bo1 demo)."""
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2393100,
        "map_group_key": "3dmax-fokus-dust2",
        "s3_keys": [
            "2393100/3dmax-fokus-dust2-p2.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    with pytest.raises(module.AirflowFailException) as exc_info:
        prepare_fn(dag_run=dag_run)

    message = str(exc_info.value)
    assert "missing_p1_orphan_split_set" in message
    assert "-p2.dem" in message
    # And NOT renumbered from 1: the generic guard message must not be what fired here.
    assert "at least 2 split keys" not in message


def test_prepare_split_parser_context_lone_p1_fails_generic_len_guard_not_orphan():
    """Safety pin for the reorder: a lone `-p1` key (min known part == 1) is NOT an orphan set --
    it must still fall through to the pre-existing generic `len(keys) < 2` guard unchanged, NOT
    the `missing_p1_orphan_split_set` reason. This proves moving the orphan check earlier didn't
    also widen it to reject legitimate lone-p1 (single downloaded first part) cases."""
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2393555,
        "map_group_key": "vitality-navi-m1-ancient",
        "s3_keys": [
            "2393555/vitality-navi-m1-ancient-p1.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    with pytest.raises(module.AirflowFailException) as exc_info:
        prepare_fn(dag_run=dag_run)

    message = str(exc_info.value)
    assert "missing_p1_orphan_split_set" not in message
    assert "at least 2 split keys" in message


def test_prepare_split_parser_context_bo1_single_demo_path_unaffected():
    """Non-goal guard: this task requires >=2 .dem keys, so a bo1 single-demo dag_run.conf (one
    key, no -pN token) still fails via the existing '>=2 split keys' guard -- proving the new
    orphan check does not change or intercept the bo1 default-partition behavior, which lives
    entirely in `_extract_map_partition` / `extract_demo_map_partition` (untouched by this fix)."""
    module, prepare_fn = _get_prepare_split_parser_context_task()
    conf = {
        "match_id": 2393300,
        "map_group_key": "bestiaac-crashers-dust2",  # bo1: no -mN- token
        "s3_keys": [
            "2393300/bestiaac-crashers-dust2.dem",
        ],
    }
    dag_run = _FakeDagRun(conf)

    with pytest.raises(module.AirflowFailException) as exc_info:
        prepare_fn(dag_run=dag_run)

    message = str(exc_info.value)
    assert "missing_p1_orphan_split_set" not in message
    assert "at least 2 split keys" in message

    # And _extract_map_partition itself still defaults bo1 (no -mN-) to partition 1, unchanged.
    assert module._extract_map_partition("bestiaac-crashers-dust2") == 1
