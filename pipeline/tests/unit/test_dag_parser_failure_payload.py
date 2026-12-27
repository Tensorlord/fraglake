import importlib
import json
import logging
import sys
import types
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


def _install_main_dag_import_stubs() -> None:
    airflow_module = types.ModuleType("airflow")
    airflow_sdk = types.ModuleType("airflow.sdk")
    airflow_exceptions = types.ModuleType("airflow.exceptions")
    airflow_models = types.ModuleType("airflow.models")
    airflow_models_param = types.ModuleType("airflow.models.param")
    airflow_providers = types.ModuleType("airflow.providers")
    airflow_providers_standard = types.ModuleType("airflow.providers.standard")
    airflow_providers_standard_operators = types.ModuleType("airflow.providers.standard.operators")
    airflow_providers_standard_operators_bash = types.ModuleType("airflow.providers.standard.operators.bash")
    airflow_providers_standard_operators_trigger = types.ModuleType("airflow.providers.standard.operators.trigger_dagrun")
    airflow_operators = types.ModuleType("airflow.operators")
    airflow_operators_bash = types.ModuleType("airflow.operators.bash")
    airflow_operators_trigger = types.ModuleType("airflow.operators.trigger_dagrun")

    airflow_exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
    airflow_exceptions.AirflowSkipException = type("AirflowSkipException", (Exception,), {})
    airflow_sdk.task = lambda f=None, **_: f if f is not None else (lambda fn: fn)

    def _dag(*_args, **_kwargs):
        def _decorator(_fn):
            def _factory(*__args, **__kwargs):
                return object()

            return _factory

        return _decorator

    airflow_sdk.dag = _dag

    class _Param:
        def __init__(self, default=None, **_kwargs):
            self.default = default

    class _BashOperator:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

    airflow_models_param.Param = _Param
    airflow_providers_standard_operators_bash.BashOperator = _BashOperator
    airflow_providers_standard_operators_trigger.TriggerDagRunOperator = _BashOperator
    airflow_operators_bash.BashOperator = _BashOperator
    airflow_operators_trigger.TriggerDagRunOperator = _BashOperator

    demo_tasks_module = types.ModuleType("tasks.demo_processing_tasks_s3")
    demo_tasks_module.enrich_and_clean_parquet_with_postgres = lambda *args, **kwargs: None
    demo_tasks_module.update_processing_ops_success_s3 = lambda *args, **kwargs: None
    demo_tasks_module.update_processing_ops_failure_s3 = lambda *args, **kwargs: None

    parquet_tasks_module = types.ModuleType("tasks.parquet_conversion_tasks")
    parquet_tasks_module.merge_match_tables = lambda *args, **kwargs: None
    parquet_tasks_module.refuse_duplicate_demos = lambda *args, **kwargs: None
    parquet_tasks_module.upload_parquet_to_minio = lambda *args, **kwargs: None
    parquet_tasks_module.cleanup_local_staging_dir = lambda *args, **kwargs: None

    batch_context_module = types.ModuleType("tasks.demo_batch_context")
    batch_context_module.collect_successful_map_results = lambda *args, **kwargs: {}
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
    batch_context_module.build_demo_feedback_request = lambda *args, **kwargs: {
        "source_dag_id": "dag",
        "source_run_id": "run",
        "reason": "parser_terminal",
        "payload": {},
    }
    batch_context_module.build_demo_download_status_updates = lambda *args, **kwargs: []
    batch_context_module.build_run_observability_artifact = lambda *args, **kwargs: {}
    batch_context_module.summarize_multi_match_run_outcomes = lambda *args, **kwargs: {}
    batch_context_module.evaluate_final_outcome_mode = lambda *args, **kwargs: {
        "mode": "best_effort",
        "should_fail": False,
        "failure_reason": None,
        "warning_message": None,
    }
    batch_context_module.filter_unprocessed_demos = lambda *args, **kwargs: ([], [])
    batch_context_module.partition_split_routed_status_updates = lambda *args, **kwargs: ([], [])

    sys.modules.setdefault("airflow", airflow_module)
    sys.modules.setdefault("airflow.sdk", airflow_sdk)
    sys.modules.setdefault("airflow.exceptions", airflow_exceptions)
    sys.modules.setdefault("airflow.models", airflow_models)
    sys.modules.setdefault("airflow.models.param", airflow_models_param)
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
    sys.modules.setdefault("tasks.demo_batch_context", batch_context_module)


def _import_main_dag_module():
    _install_main_dag_import_stubs()
    return importlib.import_module("dags.cs2_demo_processing_dag_databricks")


def test_evaluate_parser_output_payload_returns_failure_payload_for_parser_exit_code(tmp_path: Path):
    dag_module = _import_main_dag_module()
    staging_dir = tmp_path / "map1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("23", encoding="utf-8")
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")

    payload = dag_module.evaluate_parser_output_payload(
        {
            "local_parquet_path": str(staging_dir),
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
        },
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is False
    assert "exit code 23" in payload["error_message"]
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


def test_evaluate_parser_output_payload_returns_failure_payload_for_missing_parquet_files(tmp_path: Path):
    dag_module = _import_main_dag_module()
    staging_dir = tmp_path / "map1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")

    payload = dag_module.evaluate_parser_output_payload(
        {
            "local_parquet_path": str(staging_dir),
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
        },
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet", "round_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is False
    assert payload["error_message"] == (
        "Parser output incomplete - missing Parquet files: ['kill_events.parquet', 'round_events.parquet']"
    )
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1


@pytest.mark.parametrize(
    "local_parquet_path,expected_error",
    [
        ("", "local_parquet_path not found in parser context"),
        ("__MISSING__", "Local staging directory does not exist"),
    ],
)
def test_evaluate_parser_output_payload_local_dir_failures(
    tmp_path: Path,
    local_parquet_path: str,
    expected_error: str,
):
    dag_module = _import_main_dag_module()
    local_path_value = (
        str(tmp_path / "does_not_exist")
        if local_parquet_path == "__MISSING__"
        else local_parquet_path
    )
    payload = dag_module.evaluate_parser_output_payload(
        {
            "local_parquet_path": local_path_value,
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
        },
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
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


def test_evaluate_parser_output_payload_wrapper_uses_shared_helper(monkeypatch):
    dag_module = _import_main_dag_module()
    sentinel = {"success": False, "error_message": "sentinel"}

    def _fake_shared(*_args, **_kwargs):
        return sentinel

    monkeypatch.setattr(dag_module, "evaluate_main_parser_payload_contract", _fake_shared)
    payload = dag_module.evaluate_parser_output_payload(
        {"local_parquet_path": "C:/tmp", "match_id": 1},
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
    )

    assert payload is sentinel


def test_validate_partial_merge_readiness_raises_when_all_maps_failed():
    dag_module = _import_main_dag_module()
    with pytest.raises(dag_module.AirflowFailException, match=r"^No successful map outputs to merge\.$"):
        dag_module.validate_partial_merge_readiness(
            {
                "success_count": 0,
                "failure_count": 2,
                "successful_results": [],
            }
        )


def _write_manifest_with_identity(staging_dir: Path, *, version: str, commit: str) -> None:
    manifest = {
        "version": version,
        "commit": commit,
        "build_date": "2026-08-01T00:00:00Z",
        "schema_version": "bronze_parser_v1.0",
        "output_format": "parquet",
        "success": True,
        "files": [{"path": "kill_events.parquet"}],
    }
    (staging_dir / "_parser_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")


def _parser_context(staging_dir: Path) -> dict:
    return {
        "local_parquet_path": str(staging_dir),
        "match_id": 2389642,
        "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
        "map_partition": 1,
    }


def test_evaluate_parser_output_payload_prefers_manifest_identity_over_probe(tmp_path: Path):
    dag_module = _import_main_dag_module()
    staging_dir = tmp_path / "map1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")
    _write_manifest_with_identity(staging_dir, version="v1.1.0", commit="abc123")

    def _probe_must_not_run():
        raise AssertionError("manifest identity must win; the --version probe must not run")

    payload = dag_module.evaluate_parser_output_payload(
        _parser_context(staging_dir),
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
        parser_identity_probe=_probe_must_not_run,
    )

    assert payload["success"] is True
    assert payload["parser_version"] == "v1.1.0"
    assert payload["parser_commit"] == "abc123"


def test_evaluate_parser_output_payload_falls_back_to_version_probe_without_manifest(tmp_path: Path):
    dag_module = _import_main_dag_module()
    staging_dir = tmp_path / "map1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")

    payload = dag_module.evaluate_parser_output_payload(
        _parser_context(staging_dir),
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
        parser_identity_probe=lambda: {
            "parser_version": "v1.0.0+dirty",
            "parser_commit": "deadbeef",
        },
    )

    assert payload["success"] is True
    assert payload["parser_version"] == "v1.0.0+dirty"
    assert payload["parser_commit"] == "deadbeef"


def test_evaluate_parser_output_payload_failure_payload_also_gets_probe_identity(tmp_path: Path):
    dag_module = _import_main_dag_module()
    staging_dir = tmp_path / "map1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("23", encoding="utf-8")
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")

    payload = dag_module.evaluate_parser_output_payload(
        _parser_context(staging_dir),
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
        parser_identity_probe=lambda: {
            "parser_version": "v1.1.0",
            "parser_commit": "abc123",
        },
    )

    assert payload["success"] is False
    assert payload["parser_version"] == "v1.1.0"
    assert payload["parser_commit"] == "abc123"


def test_evaluate_parser_output_payload_empty_probe_leaves_identity_absent(tmp_path: Path):
    dag_module = _import_main_dag_module()
    staging_dir = tmp_path / "map1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")

    payload = dag_module.evaluate_parser_output_payload(
        _parser_context(staging_dir),
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
        parser_identity_probe=lambda: {},
    )

    assert payload["success"] is True
    assert payload.get("parser_version") is None
    assert payload.get("parser_commit") is None


def test_read_parser_identity_from_binary_parses_version_output(monkeypatch):
    dag_module = _import_main_dag_module()

    def _fake_run(cmd, **kwargs):
        assert cmd == ["/fake/parser", "--version"]
        return types.SimpleNamespace(
            returncode=0,
            stdout=(
                "version=v2.0.0\n"
                "commit=cafe123\n"
                "build_date=2026-08-01T00:00:00Z\n"
                "schema_version=bronze_parser_v1.0\n"
            ),
            stderr="",
        )

    monkeypatch.setattr(dag_module.subprocess, "run", _fake_run)

    assert dag_module._read_parser_identity_from_binary("/fake/parser") == {
        "parser_version": "v2.0.0",
        "parser_commit": "cafe123",
    }


def test_read_parser_identity_from_binary_missing_binary_is_best_effort(monkeypatch):
    dag_module = _import_main_dag_module()

    def _fake_run(cmd, **kwargs):
        raise FileNotFoundError(cmd[0])

    monkeypatch.setattr(dag_module.subprocess, "run", _fake_run)

    assert dag_module._read_parser_identity_from_binary("/missing/parser") == {}


def test_read_parser_identity_from_binary_nonzero_exit_is_best_effort(monkeypatch):
    dag_module = _import_main_dag_module()

    def _fake_run(cmd, **kwargs):
        return types.SimpleNamespace(returncode=2, stdout="", stderr="flag provided but not defined")

    monkeypatch.setattr(dag_module.subprocess, "run", _fake_run)

    assert dag_module._read_parser_identity_from_binary("/fake/parser") == {}


def test_read_parser_identity_from_binary_undecodable_output_is_best_effort(monkeypatch):
    """Finding: text=True decode failures raise UnicodeDecodeError, not
    OSError/SubprocessError -- it must still never fail the parse task."""
    dag_module = _import_main_dag_module()

    def _fake_run(cmd, **kwargs):
        raise UnicodeDecodeError("utf-8", b"\xff\xfe", 0, 1, "invalid start byte")

    monkeypatch.setattr(dag_module.subprocess, "run", _fake_run)

    assert dag_module._read_parser_identity_from_binary("/fake/parser") == {}


def test_read_parser_identity_from_binary_requests_replace_error_handling(monkeypatch):
    """Primary undecodable-stdout defense: the probe decodes with
    errors="replace" so a UnicodeDecodeError cannot arise in the first place."""
    dag_module = _import_main_dag_module()
    captured_kwargs = {}

    def _fake_run(cmd, **kwargs):
        captured_kwargs.update(kwargs)
        return types.SimpleNamespace(returncode=0, stdout="version=v1\n", stderr="")

    monkeypatch.setattr(dag_module.subprocess, "run", _fake_run)

    dag_module._read_parser_identity_from_binary("/fake/parser")
    assert captured_kwargs.get("errors") == "replace"


def test_evaluate_parser_output_payload_probe_fills_commit_when_manifest_has_version_only(tmp_path: Path):
    """A partial manifest (version but no commit) must not short-circuit the
    probe: the probe fills whichever identity fields are still missing,
    without overwriting the manifest-supplied ones."""
    dag_module = _import_main_dag_module()
    staging_dir = tmp_path / "map1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")
    manifest = {
        "version": "v1.1.0",
        "schema_version": "bronze_parser_v1.0",
        "output_format": "parquet",
        "success": True,
        "files": [{"path": "kill_events.parquet"}],
    }
    (staging_dir / "_parser_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    payload = dag_module.evaluate_parser_output_payload(
        _parser_context(staging_dir),
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
        parser_identity_probe=lambda: {
            "parser_version": "vPROBE-MUST-NOT-WIN",
            "parser_commit": "probecommit",
        },
    )

    assert payload["success"] is True
    assert payload["parser_version"] == "v1.1.0"
    assert payload["parser_commit"] == "probecommit"


def test_evaluate_parser_output_payload_empty_probe_logs_unresolved_not_probe_source(tmp_path: Path, caplog):
    """When the probe supplies nothing, the log must not claim the identity
    came from the probe -- it must say the fields are unresolved."""
    dag_module = _import_main_dag_module()
    staging_dir = tmp_path / "map1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")

    with caplog.at_level(logging.INFO):
        payload = dag_module.evaluate_parser_output_payload(
            _parser_context(staging_dir),
            parser_outputs_include_parquet=True,
            required_parquet_files=["kill_events.parquet"],
            retry_attempts=1,
            sleep_seconds=0,
            parser_identity_probe=lambda: {},
        )

    assert payload["success"] is True
    assert payload.get("parser_version") is None
    assert "unresolved" in caplog.text
    assert "source=parser --version probe" not in caplog.text
