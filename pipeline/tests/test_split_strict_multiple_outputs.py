"""Regression guard for the EBADF crash after successful task exit (split DAG).

Same bug class as an earlier incident: the split
strict DAG's tasks return dicts containing ``None`` values (e.g.
``error_message``, which is ``None`` on a successful merge). Airflow 3.0.x infers
``multiple_outputs=True`` from a ``-> Dict`` return annotation, so each dict key is pushed as its own XCom and a
``SetXCom(value=None)`` is rejected by the execution API with 422 (upstream
apache/airflow#55080, fixed only in 3.1.0). The supervisor then dies with
``OSError: [Errno 9] Bad file descriptor`` while relaying the error to the
already-exited task subprocess -- failing the Celery task even though the
task itself exited 0.

Pinning ``multiple_outputs=False`` makes the whole dict ride in the single
``return_value`` XCom (a non-null JSON object), which is what downstream
tasks consume, and removes the 422 trigger. This was caught live on the VPS
during the rollout proof (2026-08-08): every strict-DAG run failed
at ``prepare_split_parser_context`` exactly like this.
"""

import ast
from pathlib import Path

SPLIT_STRICT_DAG = (
    Path(__file__).resolve().parents[1] / "dags" / "cs2_demo_processing_split_strict_backfill.py"
)

# Tasks that return a dict (or a dict-containing payload) and must pin
# multiple_outputs=False to avoid the inferred per-key XCom unrolling.
DICT_RETURNING_TASK_IDS = {
    "check_s3_already_processed",
    "prepare_split_parser_context",
    "validate_split_parser_outputs",
    "reconcile_and_validate_split",
    "merge_split_control_parquet",
    "validate_merged",
    "gate_validated_control_parquet",
    "gate_successful_upload",
    "log_split_merge_validation_postgres",
    "cleanup_split_run_dir",
}


def _task_decorator_keywords(func: ast.FunctionDef) -> dict[str, ast.expr]:
    keywords: dict[str, ast.expr] = {}
    for decorator in func.decorator_list:
        if not isinstance(decorator, ast.Call):
            continue
        func_ref = decorator.func
        name = func_ref.id if isinstance(func_ref, ast.Name) else getattr(func_ref, "attr", "")
        if name != "task":
            continue
        for keyword in decorator.keywords:
            if keyword.arg is not None:
                keywords[keyword.arg] = keyword.value
    return keywords


def _is_task_decorated(func: ast.FunctionDef) -> bool:
    for decorator in func.decorator_list:
        if not isinstance(decorator, ast.Call):
            continue
        func_ref = decorator.func
        name = func_ref.id if isinstance(func_ref, ast.Name) else getattr(func_ref, "attr", "")
        if name == "task":
            return True
    return False


def _pipeline_task_functions(tree: ast.AST) -> list[ast.FunctionDef]:
    pipeline = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "cs2_demo_processing_split_strict_backfill_pipeline"
    )
    return [
        node
        for node in ast.walk(pipeline)
        if isinstance(node, ast.FunctionDef)
        and node is not pipeline
        and _is_task_decorated(node)
    ]


def test_split_strict_tasks_pin_multiple_outputs_false():
    tree = ast.parse(SPLIT_STRICT_DAG.read_text(encoding="utf-8"))
    task_id_by_func: dict[str, str] = {}
    for func in _pipeline_task_functions(tree):
        keywords = _task_decorator_keywords(func)
        task_id = keywords.get("task_id")
        if isinstance(task_id, ast.Constant):
            task_id_by_func[func.name] = str(task_id.value)

    for func in _pipeline_task_functions(tree):
        task_id = task_id_by_func.get(func.name, "")
        keywords = _task_decorator_keywords(func)
        assert "multiple_outputs" in keywords, (
            f"split-strict task {task_id or func.name} must pin multiple_outputs explicitly: "
            "the inferred dict-annotation default pushes every dict key as its own XCom, and any "
            "None value (e.g. error_message) is rejected with 422 on Airflow 3.0.x, "
            "crashing the supervisor with EBADF after the task exits (same failure class as the other tasks that return a dict)"
        )
        value = keywords["multiple_outputs"]
        assert isinstance(value, ast.Constant) and value.value is False, (
            f"split-strict task {task_id or func.name} must pin multiple_outputs=False, "
            f"got {ast.dump(value)}"
        )
