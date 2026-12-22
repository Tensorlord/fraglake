"""The split-strict Postgres approval log must source from the GATED merged-parquet
validation result, not the report-only JSON-side validation.

`merge_split_quarantine_to_bronze --all-approved` promotes every slice whose
`fact_demo_split_merge_validation.validation_passed` row is TRUE. That row is written by
`log_split_merge_validation_postgres_task`; previously it was sourced from
`reconcile_and_validate_split_task`'s report-only `validated` dict, so gate-only failure modes
(empty merged parquet, `success=False` structural failures caught in
`build_split_control_parquet_payload`) never reached the table and a slice the gate itself would
have rejected could in principle be promoted.

These tests construct a gate-only failure (report-only `validated` passes, gated
`validated_merged` fails) and assert the logged row reflects the GATE result -- the same dict
shape `validate_merged_control_parquet` produces, which is what the DAG now passes as
`validation_meta` (see the `log_split_merge_validation_postgres_task(validated_merged, ...)`
wiring).
"""
import ast
import importlib
import json
import sys
import textwrap
import types
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))

SPLIT_STRICT_DAG = REPO_ROOT / "dags" / "cs2_demo_processing_split_strict_backfill.py"


def _install_split_dag_import_stubs() -> None:
    airflow_module = types.ModuleType("airflow")
    airflow_decorators = types.ModuleType("airflow.decorators")
    airflow_exceptions = types.ModuleType("airflow.exceptions")
    airflow_sdk = types.ModuleType("airflow.sdk")
    airflow_providers = types.ModuleType("airflow.providers")
    airflow_providers_standard = types.ModuleType("airflow.providers.standard")
    airflow_providers_standard_operators = types.ModuleType("airflow.providers.standard.operators")
    airflow_providers_standard_operators_bash = types.ModuleType("airflow.providers.standard.operators.bash")
    airflow_providers_standard_operators_trigger = types.ModuleType("airflow.providers.standard.operators.trigger_dagrun")
    airflow_operators = types.ModuleType("airflow.operators")
    airflow_operators_bash = types.ModuleType("airflow.operators.bash")
    airflow_operators_trigger = types.ModuleType("airflow.operators.trigger_dagrun")

    airflow_decorators.task = lambda f=None, **_: f if f is not None else (lambda fn: fn)
    airflow_exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
    airflow_exceptions.AirflowSkipException = type("AirflowSkipException", (Exception,), {})

    def _dag(*_args, **_kwargs):
        def _decorator(_fn):
            def _factory(*__args, **__kwargs):
                return object()

            return _factory

        return _decorator

    airflow_sdk.dag = _dag

    class _BashOperator:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

        @classmethod
        def partial(cls, *args, **kwargs):
            return cls(*args, **kwargs)

        def expand(self, **_kwargs):
            return self

    airflow_providers_standard_operators_bash.BashOperator = _BashOperator
    airflow_providers_standard_operators_trigger.TriggerDagRunOperator = _BashOperator
    airflow_operators_bash.BashOperator = _BashOperator
    airflow_operators_trigger.TriggerDagRunOperator = _BashOperator

    demo_tasks_module = types.ModuleType("tasks.demo_processing_tasks_s3")
    demo_tasks_module.enrich_and_clean_parquet_with_postgres = lambda *args, **kwargs: None
    demo_tasks_module.lookup_match_key = lambda *args, **kwargs: None
    demo_tasks_module.update_processing_ops_failure_s3 = lambda *args, **kwargs: None
    demo_tasks_module.update_processing_ops_success_s3 = lambda *args, **kwargs: None

    parquet_tasks_module = types.ModuleType("tasks.parquet_conversion_tasks")
    parquet_tasks_module.cleanup_local_staging_dir = lambda *args, **kwargs: None
    parquet_tasks_module.refuse_duplicate_demos = lambda *args, **kwargs: None
    parquet_tasks_module.upload_parquet_to_minio = lambda *args, **kwargs: None

    postgres_module = types.ModuleType("tasks.shared.postgres_helper")
    postgres_module.get_postgres_hook = lambda *args, **kwargs: None

    sys.modules.setdefault("airflow", airflow_module)
    sys.modules.setdefault("airflow.decorators", airflow_decorators)
    sys.modules.setdefault("airflow.exceptions", airflow_exceptions)
    sys.modules.setdefault("airflow.sdk", airflow_sdk)
    sys.modules.setdefault("airflow.providers", airflow_providers)
    sys.modules.setdefault("airflow.providers.standard", airflow_providers_standard)
    sys.modules.setdefault("airflow.providers.standard.operators", airflow_providers_standard_operators)
    sys.modules.setdefault("airflow.providers.standard.operators.bash", airflow_providers_standard_operators_bash)
    sys.modules.setdefault("airflow.providers.standard.operators.trigger_dagrun", airflow_providers_standard_operators_trigger)
    sys.modules.setdefault("airflow.operators", airflow_operators)
    sys.modules.setdefault("airflow.operators.bash", airflow_operators_bash)
    sys.modules.setdefault("airflow.operators.trigger_dagrun", airflow_operators_trigger)
    sys.modules.setdefault("tasks.demo_processing_tasks_s3", demo_tasks_module)
    sys.modules.setdefault("tasks.parquet_conversion_tasks", parquet_tasks_module)
    sys.modules.setdefault("tasks.shared.postgres_helper", postgres_module)


def _import_split_module():
    _install_split_dag_import_stubs()
    return importlib.import_module("dags.cs2_demo_processing_split_strict_backfill")


def _extract_log_task_function(split_module):
    """Extract the inner `log_split_merge_validation_postgres_task` task function from the DAG
    pipeline source and bind it into the module namespace.

    The pipeline body is never executed under the Airflow stubs (the `@dag` stub returns a
    no-op factory), so the inner task functions are not directly callable; the same ast-based
    source inspection used by tests/test_split_strict_multiple_outputs.py retrieves this one.
    The extracted function keeps the module dict as its globals, so `get_postgres_hook` can be
    monkeypatched on the module and the function will see it.
    """
    source = Path(split_module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    pipeline_fn = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "cs2_demo_processing_split_strict_backfill_pipeline"
    )
    log_task_node = next(
        node
        for node in pipeline_fn.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "log_split_merge_validation_postgres_task"
    )
    # Slice from the `def` line (lineno points at the function keyword, excluding decorators)
    # to the end of the body, so the decorator stub need not round-trip; the nested function
    # lines carry the pipeline body's indentation, so dedent before compiling.
    lines = source.splitlines()
    segment = "\n".join(lines[log_task_node.lineno - 1 : log_task_node.end_lineno])
    segment = textwrap.dedent(segment)
    exec(compile(segment, "<split-strict log task>", "exec"), split_module.__dict__)
    return split_module.__dict__["log_split_merge_validation_postgres_task"]


# --- ast wiring inspection (same idiom as tests/test_split_strict_multiple_outputs.py) ---


def _pipeline_function_node(tree: ast.Module) -> ast.FunctionDef:
    return next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "cs2_demo_processing_split_strict_backfill_pipeline"
    )


def _flatten_rshift_chain(node: ast.AST) -> list[ast.AST]:
    """Flatten an Airflow `a >> b >> c` dependency expression into its operand list.

    `x >> y` parses as `BinOp(op=RShift)`; `a >> b >> c` nests left-associatively as
    `(a >> b) >> c`, so unwrap the left spine.
    """
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift):
        return _flatten_rshift_chain(node.left) + [node.right]
    return [node]


def _dependency_edges(pipeline_fn: ast.FunctionDef) -> set[tuple[str, str]]:
    """Collect every `a >> b` dependency edge appearing in the pipeline body.

    Walking each top-level statement covers both simple edges (`validated >> validation_log`)
    and chains (`parsed >> control_parquet_result >> validated_merged`); duplicate edges from
    the nested BinOps of a chain collapse in the set.
    """
    edges: set[tuple[str, str]] = set()
    for stmt in pipeline_fn.body:
        for node in ast.walk(stmt):
            if not (isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift)):
                continue
            operands = _flatten_rshift_chain(node)
            names = [operand.id for operand in operands if isinstance(operand, ast.Name)]
            edges.update(zip(names, names[1:]))
    return edges


def _validation_log_call_node(pipeline_fn: ast.FunctionDef) -> ast.Call:
    """The `validation_log = log_split_merge_validation_postgres_task(...)` call site."""
    assign = next(
        node
        for node in pipeline_fn.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "validation_log"
            for target in node.targets
        )
    )
    assert isinstance(assign.value, ast.Call)
    return assign.value


def _write_rows(path: Path, rows: list[dict]):
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, path)


def _kill(
    round_num: int,
    tick: int,
    *,
    round_start_tick: int | None = None,
    killer: int = 1,
    victim: int = 2,
    weapon_type: int = 303,
) -> dict:
    """One kill row. Without `round_start_tick` the round started at tick `round_num`."""
    return {
        "round_num": round_num,
        "tick": tick,
        "round_start_tick": round_num if round_start_tick is None else round_start_tick,
        "weapon_type": weapon_type,
        "killer_steam_id": killer,
        "victim_steam_id": victim,
        "killer_name": f"player{killer}",
        "victim_name": f"player{victim}",
    }


def _write_clean_merged_dir(merged_dir: Path, *, rounds: int = 2) -> None:
    merged_dir.mkdir(parents=True, exist_ok=True)
    _write_rows(
        merged_dir / "kill_events.parquet",
        [_kill(r, r * 100) for r in range(1, rounds + 1)],
    )
    _write_rows(
        merged_dir / "damage_events.parquet",
        [{"round_num": r, "tick": r * 100, "attacker_steam_id": 1} for r in range(1, rounds + 1)],
    )
    _write_rows(
        merged_dir / "grenade_events.parquet",
        [{"round_num": 1, "tick": 50, "thrower_steam_id": 1}],
    )
    _write_rows(
        merged_dir / "bomb_events.parquet",
        [{"round_num": 1, "tick": 60, "event_type": "plant", "player_steam_id": 1}],
    )


class _RecordingHook:
    """Fake Postgres hook that records every `run` call (DDL and the INSERT)."""

    def __init__(self):
        self.calls = []

    def run(self, sql: str, parameters=None):
        self.calls.append((sql, parameters))

    def insert_calls(self):
        return [(sql, params) for sql, params in self.calls if params is not None]


def _report_only_validated(passed: bool = True) -> dict:
    """Shape of `reconcile_and_validate_split_task`'s report-only `validated` dict."""
    return {
        "success": True,
        "passed": passed,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "dem_file": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "local_parquet_path": "/tmp/run/parquet",
        "local_json_path": "/tmp/run/merged_json",
        "report_path": "/tmp/run/split_strict_report.json",
        "run_dir": "/tmp/run",
        "errors": [],
        "warnings": [],
    }


def _run_log_task(split_module, monkeypatch, validation_meta) -> _RecordingHook:
    hook = _RecordingHook()
    monkeypatch.setattr(split_module, "get_postgres_hook", lambda: hook)
    log_task = _extract_log_task_function(split_module)
    result = log_task(validation_meta)
    assert result.get("logged") is True, f"log task failed: {result}"
    return hook


# INSERT parameters tuple order -- mirrors the VALUES list in
# log_split_merge_validation_postgres_task:
#   0 match_id, 1 map_partition, 2 dem_file, 3 map_group_key, 4 validation_passed,
#   5 error_count, 6 warning_count, 7 errors, 8 warnings, 9 report_path, 10 run_dir
INSERT_PARAM_INDEX = {
    "validation_passed": 4,
    "error_count": 5,
    "warning_count": 6,
    "errors": 7,
    "warnings": 8,
    "report_path": 9,
    "run_dir": 10,
}


def test_validation_log_reflects_gate_failure_when_report_only_validation_passes(
    monkeypatch, tmp_path: Path
):
    """Acceptance: `validated` (report-only JSON-side) PASSES but `validated_merged`
    (the gated merged-parquet validation) FAILS closed on an empty/missing merged parquet
    directory. The logged row's `validation_passed` must be FALSE -- i.e. the promotion
    predicate (`merge_split_quarantine_to_bronze --all-approved` reads
    `WHERE validation_passed = TRUE`) must follow the gate, not the report."""
    split_module = _import_split_module()
    run_dir = tmp_path / "run"
    run_dir.mkdir(parents=True, exist_ok=True)

    # Gate-only failure: success=True but control_parquet_merged/ never materialized (fail
    # closed inside validate_merged_control_parquet).
    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(run_dir),
        "local_parquet_path": str(run_dir / "control_parquet_merged"),
        "control_parquet_path": str(run_dir / "control_parquet_merged"),
    }
    validated_merged = split_module.validate_merged_control_parquet(control_result)
    assert validated_merged["passed"] is False
    assert any("no positive-round rows" in err for err in validated_merged["errors"])

    # The report-only JSON-side validation would PASS this same slice -- the failure is
    # gate-only, which is exactly the case the earlier wiring logged as approved.
    validated = _report_only_validated(passed=True)
    assert validated["passed"] is True

    hook = _run_log_task(split_module, monkeypatch, validated_merged)
    insert_calls = hook.insert_calls()
    assert len(insert_calls) == 1
    _sql, parameters = insert_calls[0]

    # The row reflects the GATED result (False), not the report-only `validated` (True).
    assert parameters[INSERT_PARAM_INDEX["validation_passed"]] is False
    assert parameters[INSERT_PARAM_INDEX["error_count"]] == len(validated_merged["errors"]) >= 1
    logged_errors = json.loads(parameters[INSERT_PARAM_INDEX["errors"]])
    assert any("no positive-round rows" in err for err in logged_errors)
    # Identity fields still line up with the gate result dict.
    assert parameters[0] == 2389642
    assert parameters[1] == 1
    assert parameters[2] == "team-a-vs-team-b-m1-inferno.dem"
    assert parameters[3] == "team-a-vs-team-b-m1-inferno"
    assert parameters[INSERT_PARAM_INDEX["run_dir"]] == str(run_dir)
    assert len(parameters) == 11


def test_validation_log_reflects_structural_success_false_gate_failure(monkeypatch, tmp_path: Path):
    """Same gate-only shape via the OTHER structural failure mode: `control_result` reports
    `success=False` (normalizer raised inside `build_split_control_parquet_payload`), while the
    report-only `validated` passes. The logged row must again be FALSE with the
    `control_parquet_missing` error."""
    split_module = _import_split_module()
    run_dir = tmp_path / "run"
    run_dir.mkdir(parents=True, exist_ok=True)

    control_result = {
        "success": False,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(run_dir),
        "error_message": "Failed to prepare split strict control parquet payload: boom",
    }
    validated_merged = split_module.validate_merged_control_parquet(control_result)
    assert validated_merged["passed"] is False
    assert any("control_parquet_missing" in err for err in validated_merged["errors"])

    # Again: report-only validation passes while the gate fails -- gate-only failure mode.
    validated = _report_only_validated(passed=True)
    assert validated["passed"] is True

    hook = _run_log_task(split_module, monkeypatch, validated_merged)
    insert_calls = hook.insert_calls()
    assert len(insert_calls) == 1
    _sql, parameters = insert_calls[0]

    assert parameters[INSERT_PARAM_INDEX["validation_passed"]] is False
    logged_errors = json.loads(parameters[INSERT_PARAM_INDEX["errors"]])
    assert any("control_parquet_missing" in err for err in logged_errors)


def test_validation_log_reflects_gate_pass_on_clean_merged_parquet(monkeypatch, tmp_path: Path):
    """The swap must not flip the approval polarity: when the gated merged-parquet validation
    PASSES (clean dense rounds), the row must still log `validation_passed = TRUE` so
    `--all-approved` keeps promoting legitimately clean slices."""
    split_module = _import_split_module()
    run_dir = tmp_path / "run"
    merged_dir = run_dir / "control_parquet_merged"
    _write_clean_merged_dir(merged_dir, rounds=2)

    control_result = {
        "success": True,
        "match_id": 2389642,
        "map_partition": 1,
        "dem_file_key": "team-a-vs-team-b-m1-inferno.dem",
        "map_group_key": "team-a-vs-team-b-m1-inferno",
        "run_dir": str(run_dir),
        "local_parquet_path": str(merged_dir),
        "control_parquet_path": str(merged_dir),
    }
    validated_merged = split_module.validate_merged_control_parquet(control_result)
    assert validated_merged["passed"] is True

    hook = _run_log_task(split_module, monkeypatch, validated_merged)
    insert_calls = hook.insert_calls()
    assert len(insert_calls) == 1
    _sql, parameters = insert_calls[0]

    assert parameters[INSERT_PARAM_INDEX["validation_passed"]] is True
    assert parameters[INSERT_PARAM_INDEX["error_count"]] == 0
    assert json.loads(parameters[INSERT_PARAM_INDEX["errors"]]) == []


# --- DAG-level wiring coverage (non-vacuous: fails against the pre-fix source) ---


def test_dag_passes_validated_merged_into_validation_log_task():
    """Wiring (a): the DAG must invoke `log_split_merge_validation_postgres_task` with
    `validated_merged` (the GATED merged-parquet validation result) as its `validation_meta`
    argument, NOT the report-only `validated`.

    This is the actual bug fix: the behavioral tests above prove the log task reflects whatever
    dict it is given, but only this call-site assertion proves the DAG feeds it the gate result.
    It fails against the pre-fix source, whose call site read
    `log_split_merge_validation_postgres_task(validated, candidate_parquet_result)`.
    """
    tree = ast.parse(SPLIT_STRICT_DAG.read_text(encoding="utf-8"))
    pipeline_fn = _pipeline_function_node(tree)
    call = _validation_log_call_node(pipeline_fn)

    assert isinstance(call.func, ast.Name)
    assert call.func.id == "log_split_merge_validation_postgres_task"
    assert len(call.args) >= 1
    first_arg = call.args[0]
    assert isinstance(first_arg, ast.Name)
    assert first_arg.id == "validated_merged", (
        "log_split_merge_validation_postgres_task must receive validated_merged as its "
        "validation_meta (the gated merged-parquet result) so gate-only failures reach the "
        "approval table; got: " + ast.dump(first_arg)
    )
    # The gated validation result is the only input of the log row.
    assert len(call.args) == 1 and not call.keywords


def test_dag_wires_validated_merged_to_validation_log_and_drops_validated_edge():
    """Wiring (b): the dependency graph must contain the edge
    `validated_merged >> validation_log` and must NO LONGER contain `validated >> validation_log`.

    Fails against the pre-fix source, which wired `validated >> validation_log` and never wired
    `validated_merged` into the log task at all.
    """
    tree = ast.parse(SPLIT_STRICT_DAG.read_text(encoding="utf-8"))
    pipeline_fn = _pipeline_function_node(tree)
    edges = _dependency_edges(pipeline_fn)

    assert ("validated_merged", "validation_log") in edges, (
        "dependency graph must contain the edge validated_merged >> validation_log so the "
        "approval log runs on the gated merged-parquet validation"
    )
    assert ("validated", "validation_log") not in edges, (
        "dependency graph must no longer wire the report-only validated into the approval log "
        "(its row would be gated by the wrong result)"
    )
