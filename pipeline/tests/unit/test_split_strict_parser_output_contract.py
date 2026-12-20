import importlib
import sys
import types
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))

from dags.tasks import split_parser_output_contract as contract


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

    airflow_providers_standard_operators_bash.BashOperator = _BashOperator
    airflow_providers_standard_operators_trigger.TriggerDagRunOperator = _BashOperator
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
    sys.modules.setdefault("airflow.operators.trigger_dagrun", airflow_operators_trigger)
    sys.modules.setdefault("tasks.demo_processing_tasks_s3", demo_tasks_module)
    sys.modules.setdefault("tasks.parquet_conversion_tasks", parquet_tasks_module)
    sys.modules.setdefault("tasks.shared.postgres_helper", postgres_module)


def _import_split_module():
    _install_split_dag_import_stubs()
    return importlib.import_module("dags.cs2_demo_processing_split_strict_backfill")


def test_resolve_parser_output_format_rejects_invalid_value():
    with pytest.raises(ValueError, match="Invalid PARSER_OUTPUT_FORMAT"):
        contract.resolve_parser_output_format("xml")


@pytest.mark.parametrize(
    "output_format,require_json_merge,expected_missing_json,expected_missing_parquet",
    [
        ("json", True, [], []),
        ("parquet", False, [], []),
        ("both", True, [], []),
        ("parquet", True, ["kill_events.json"], []),
    ],
)
def test_detect_missing_split_parser_artifacts_matrix(
    tmp_path: Path,
    output_format: str,
    require_json_merge: bool,
    expected_missing_json: list[str],
    expected_missing_parquet: list[str],
):
    required_json = ["kill_events.json"]
    required_parquet = ["kill_events.parquet"]

    if output_format in ("json", "both"):
        (tmp_path / "kill_events.json").write_text("[]", encoding="utf-8")
    if output_format in ("parquet", "both"):
        (tmp_path / "kill_events.parquet").write_bytes(b"PAR1")

    missing = contract.detect_missing_split_parser_artifacts(
        tmp_path,
        output_format=output_format,
        required_json_files=required_json,
        required_parquet_files=required_parquet,
        require_json_merge=require_json_merge,
    )

    assert missing["missing_json_files"] == expected_missing_json
    assert missing["missing_parquet_files"] == expected_missing_parquet


def test_build_split_parser_bash_command_includes_parser_output_format(monkeypatch):
    split_module = _import_split_module()

    monkeypatch.setattr(split_module, "PARSER_OUTPUT_FORMAT", "parquet")
    parse_meta = {
        "match_id": 2389331,
        "parse_failures_file": "C:/tmp/split_failures.log",
        "part_specs": [
            {
                "part_number": 1,
                "demo_s3_uri": "s3://example-demo-files/2389331/example-p1.dem",
                "output_dir": "C:/tmp/part_1",
            }
        ],
    }

    bash_command = split_module._build_split_parser_bash_command(parse_meta)

    assert "PARSER_OUTPUT_FORMAT=parquet" in bash_command


def test_build_split_parser_bash_command_prefers_parse_meta_output_format(monkeypatch):
    split_module = _import_split_module()

    monkeypatch.setattr(split_module, "PARSER_OUTPUT_FORMAT", "json")
    parse_meta = {
        "match_id": 2389331,
        "parse_failures_file": "C:/tmp/split_failures.log",
        "parser_output_format": "both",
        "part_specs": [
            {
                "part_number": 1,
                "demo_s3_uri": "s3://example-demo-files/2389331/example-p1.dem",
                "output_dir": "C:/tmp/part_1",
            }
        ],
    }

    bash_command = split_module._build_split_parser_bash_command(parse_meta)

    assert "PARSER_OUTPUT_FORMAT=both" in bash_command


def test_evaluate_split_parser_output_payload_success_contract(monkeypatch, tmp_path: Path):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    part_1 = run_dir / "part_1"
    run_dir.mkdir(parents=True, exist_ok=True)
    part_1.mkdir(parents=True, exist_ok=True)
    (part_1 / "kill_events.parquet").write_bytes(b"PAR1")
    (part_1 / "_parser_exit_code.txt").write_text("0", encoding="utf-8")

    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_JSON_FILES", [])
    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_PARQUET_FILES", ["kill_events.parquet"])
    monkeypatch.setattr(split_module, "SPLIT_STRICT_REQUIRE_JSON_MERGE", False)

    payload = split_module.evaluate_split_parser_output_payload(
        {
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "s3_keys": ["2389642/faze-vs-3dmax-m1-inferno-p1.dem"],
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(part_1)],
            "parser_output_format": "parquet",
            "parse_failures_file": str(run_dir / "split_parser_failures.log"),
        },
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is True
    assert payload["match_id"] == 2389642
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert payload["local_parquet_dir"] == str(run_dir)
    assert payload["local_parquet_path"] == str(run_dir)
    assert payload["parquet_files"] == [str((part_1 / "kill_events.parquet").resolve())]
    assert payload["error_message"] is None
    assert {
        "success",
        "match_id",
        "dem_file_key",
        "map_partition",
        "local_parquet_dir",
        "local_parquet_path",
        "parquet_files",
        "error_message",
    }.issubset(payload.keys())


def test_evaluate_split_parser_output_payload_parser_exit_code_failure_contract(
    monkeypatch,
    tmp_path: Path,
):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    part_1 = run_dir / "part_1"
    run_dir.mkdir(parents=True, exist_ok=True)
    part_1.mkdir(parents=True, exist_ok=True)
    (part_1 / "kill_events.parquet").write_bytes(b"PAR1")
    (part_1 / "_parser_exit_code.txt").write_text("17", encoding="utf-8")

    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_JSON_FILES", [])
    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_PARQUET_FILES", ["kill_events.parquet"])
    monkeypatch.setattr(split_module, "SPLIT_STRICT_REQUIRE_JSON_MERGE", False)

    payload = split_module.evaluate_split_parser_output_payload(
        {
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "s3_keys": ["2389642/faze-vs-3dmax-m1-inferno-p1.dem"],
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(part_1)],
            "parser_output_format": "parquet",
            "parse_failures_file": str(run_dir / "split_parser_failures.log"),
        },
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is False
    assert "exit code 17" in payload["error_message"]
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert payload["local_parquet_dir"] == str(run_dir)
    assert payload["parquet_files"] == []
    assert {
        "success",
        "match_id",
        "dem_file_key",
        "map_partition",
        "local_parquet_dir",
        "local_parquet_path",
        "parquet_files",
        "error_message",
    }.issubset(payload.keys())


def test_evaluate_split_parser_output_payload_missing_required_parquet_failure_contract(
    monkeypatch,
    tmp_path: Path,
):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    part_1 = run_dir / "part_1"
    run_dir.mkdir(parents=True, exist_ok=True)
    part_1.mkdir(parents=True, exist_ok=True)
    (part_1 / "_parser_exit_code.txt").write_text("0", encoding="utf-8")

    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_JSON_FILES", [])
    monkeypatch.setattr(
        split_module,
        "REQUIRED_SPLIT_PARQUET_FILES",
        ["kill_events.parquet", "round_events.parquet"],
    )
    monkeypatch.setattr(split_module, "SPLIT_STRICT_REQUIRE_JSON_MERGE", False)

    payload = split_module.evaluate_split_parser_output_payload(
        {
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "s3_keys": ["2389642/faze-vs-3dmax-m1-inferno-p1.dem"],
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(part_1)],
            "parser_output_format": "parquet",
            "parse_failures_file": str(run_dir / "split_parser_failures.log"),
        },
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is False
    assert "Split parser missing required artifacts" in payload["error_message"]
    assert "Missing Parquet=['kill_events.parquet', 'round_events.parquet']" in payload["error_message"]
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert payload["local_parquet_path"] == str(run_dir)
    assert payload["parquet_files"] == []


@pytest.mark.parametrize(
    "local_parquet_path,expected_error",
    [
        ("", "local_parquet_path not found in split parser context"),
        ("__MISSING__", "Local split parser staging directory does not exist"),
    ],
)
def test_evaluate_split_parser_output_payload_local_dir_failures(
    tmp_path: Path,
    local_parquet_path: str,
    expected_error: str,
):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    run_dir.mkdir(parents=True, exist_ok=True)
    local_path_value = (
        str(tmp_path / "does_not_exist")
        if local_parquet_path == "__MISSING__"
        else local_parquet_path
    )
    payload = split_module.evaluate_split_parser_output_payload(
        {
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "run_dir": str(run_dir),
            "local_parquet_path": local_path_value,
            "part_dirs": [str(run_dir / "part_1")],
        },
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is False
    assert expected_error in payload["error_message"]
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert {
        "success",
        "match_id",
        "dem_file_key",
        "map_partition",
        "local_parquet_dir",
        "local_parquet_path",
        "parquet_files",
        "error_message",
    }.issubset(payload.keys())


def test_evaluate_split_parser_output_payload_wrapper_uses_shared_helper(monkeypatch):
    split_module = _import_split_module()
    sentinel = {"success": False, "error_message": "sentinel"}

    def _fake_shared(*_args, **_kwargs):
        return sentinel

    monkeypatch.setattr(
        split_module,
        "evaluate_split_parser_output_payload_contract",
        _fake_shared,
    )
    payload = split_module.evaluate_split_parser_output_payload(
        {"match_id": 2389642, "local_parquet_path": "C:/tmp", "part_dirs": ["C:/tmp/part_1"]},
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload is sentinel
