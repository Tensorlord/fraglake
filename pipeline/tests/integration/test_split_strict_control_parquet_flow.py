import importlib
import shutil
import sys
import types
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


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
    _install_split_dag_import_stubs()
    return importlib.import_module("dags.cs2_demo_processing_split_strict_backfill")


def _write_rows(path: Path, rows: list[dict]):
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, path)


@pytest.mark.integration
def test_split_strict_control_parquet_flow_success_chain_and_cleanup(monkeypatch, tmp_path: Path):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    part_1 = run_dir / "part_1"
    part_2 = run_dir / "part_2"
    part_1.mkdir(parents=True)
    part_2.mkdir(parents=True)

    _write_rows(part_1 / "round_events.parquet", [{"round_num": 1, "start_tick": 10}])
    _write_rows(part_2 / "round_events.parquet", [{"round_num": 2, "start_tick": 110}])
    _write_rows(part_1 / "kill_events.parquet", [{"round_num": 1, "tick": 20, "killer_steam_id": 1}])
    _write_rows(part_2 / "kill_events.parquet", [{"round_num": 2, "tick": 120, "killer_steam_id": 2}])

    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_PARQUET_FILES", ["kill_events.parquet", "round_events.parquet"])
    control_payload = split_module.build_split_control_parquet_payload(
        parse_meta={
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(part_1), str(part_2)],
            "parser_output_format": "both",
        },
        validation_meta={
            "passed": True,
            "errors": [],
            "warnings": [],
            "report_path": str(run_dir / "split_strict_report.json"),
        },
    )

    assert control_payload["success"] is True
    assert control_payload["match_id"] == 2389642
    assert control_payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert control_payload["map_partition"] == 1
    assert control_payload["local_parquet_path"] == control_payload["local_parquet_dir"]
    assert set(Path(path).name for path in control_payload["parquet_files"]) == {
        "kill_events.parquet",
        "round_events.parquet",
    }

    call_trace: list[str] = []
    staging_parent = tmp_path / "parquet_staging" / "run_2389642"
    staging_dir = staging_parent / "parquet"

    def _fake_enrich(payload):
        call_trace.append("enrich")
        assert payload["success"] is True
        assert payload["local_parquet_dir"]
        staging_dir.mkdir(parents=True, exist_ok=True)
        _write_rows(
            staging_dir / "kill_events.parquet",
            [{"round_num": 1, "tick": 20, "killer_steam_id": 1}],
        )
        return {
            **payload,
            "local_parquet_dir": str(staging_dir),
            "local_parquet_path": str(staging_dir),
            "parquet_files": [str(staging_dir / "kill_events.parquet")],
            "resolved_match_date": "2025-12-31",
            "success": True,
        }

    def _fake_upload(payload):
        call_trace.append("upload")
        assert payload["resolved_match_date"] == "2025-12-31"
        assert payload["parquet_files"]
        return {
            "success": True,
            "match_id": payload["match_id"],
            "dem_file_key": payload["dem_file_key"],
            "map_partition": payload["map_partition"],
            "s3_key": "2389642/faze-vs-3dmax-m1-inferno.dem",
            "uploaded_files": ["s3://example-legacy-lake-bucket/bronze_v3/kill_events/..."],
            "local_parquet_dir": payload["local_parquet_dir"],
            "local_parquet_path": payload["local_parquet_path"],
        }

    def _fake_update_success(*, parse_result, load_results):
        call_trace.append("update_success")
        assert parse_result["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
        assert parse_result["map_partition"] == 1
        assert load_results == {"delta_rows": 0}
        return {"updated": True}

    def _fake_cleanup_local_staging_dir(conversion_result=None, **_kwargs):
        call_trace.append("cleanup_parquet")
        if isinstance(conversion_result, dict):
            parquet_dir = Path(str(conversion_result.get("local_parquet_dir") or ""))
            if parquet_dir.exists():
                shutil.rmtree(parquet_dir.parent, ignore_errors=True)

    monkeypatch.setattr(split_module, "enrich_and_clean_parquet_with_postgres", _fake_enrich)
    monkeypatch.setattr(split_module, "upload_parquet_to_minio", _fake_upload)
    monkeypatch.setattr(split_module, "update_processing_ops_success", _fake_update_success)
    monkeypatch.setattr(split_module, "cleanup_local_staging_dir", _fake_cleanup_local_staging_dir)

    processed = split_module.enrich_and_clean_parquet_with_postgres(control_payload)
    uploaded = split_module.upload_parquet_to_minio(processed)
    split_module.update_processing_ops_success(parse_result=control_payload, load_results={"delta_rows": 0})
    split_module.cleanup_local_staging_dir(uploaded)
    shutil.rmtree(run_dir, ignore_errors=True)

    assert call_trace == ["enrich", "upload", "update_success", "cleanup_parquet"]
    assert not staging_parent.exists()
    assert not run_dir.exists()


@pytest.mark.integration
def test_split_strict_control_parquet_flow_partial_failure_runs_failure_update_and_staging_cleanup(
    monkeypatch,
    tmp_path: Path,
):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run_partial"
    part_1 = run_dir / "part_1"
    part_2 = run_dir / "part_2"
    part_1.mkdir(parents=True)
    part_2.mkdir(parents=True)
    _write_rows(part_1 / "round_events.parquet", [{"round_num": 1, "start_tick": 10}])
    _write_rows(part_2 / "round_events.parquet", [{"round_num": 2, "start_tick": 110}])
    _write_rows(part_1 / "kill_events.parquet", [{"round_num": 1, "tick": 20, "killer_steam_id": 1}])
    _write_rows(part_2 / "kill_events.parquet", [{"round_num": 2, "tick": 120, "killer_steam_id": 2}])

    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_PARQUET_FILES", ["kill_events.parquet", "round_events.parquet"])
    control_payload = split_module.build_split_control_parquet_payload(
        parse_meta={
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(part_1), str(part_2)],
            "parser_output_format": "both",
        },
        validation_meta={
            "passed": True,
            "errors": [],
            "warnings": [],
            "report_path": str(run_dir / "split_strict_report.json"),
        },
    )
    assert control_payload["success"] is True

    call_trace: list[str] = []
    staging_parent = tmp_path / "parquet_staging" / "run_partial_2389642"
    staging_dir = staging_parent / "parquet"
    state = {"success_updates": 0, "failure_updates": 0}

    def _fake_enrich(payload):
        call_trace.append("enrich")
        staging_dir.mkdir(parents=True, exist_ok=True)
        _write_rows(staging_dir / "kill_events.parquet", [{"round_num": 1, "tick": 20}])
        return {
            **payload,
            "local_parquet_dir": str(staging_dir),
            "local_parquet_path": str(staging_dir),
            "parquet_files": [str(staging_dir / "kill_events.parquet")],
            "resolved_match_date": "2025-12-31",
            "success": True,
        }

    def _fake_upload(_payload):
        call_trace.append("upload")
        raise RuntimeError("upload failed for split strict test")

    def _fake_update_success(*_args, **_kwargs):
        state["success_updates"] += 1
        call_trace.append("update_success")

    def _fake_update_failure(failed_demo=None, **_kwargs):
        state["failure_updates"] += 1
        call_trace.append("update_failure")
        assert isinstance(failed_demo, dict)
        assert failed_demo["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
        assert failed_demo["map_partition"] == 1

    def _fake_cleanup_local_staging_dir(conversion_result=None, **_kwargs):
        call_trace.append("cleanup_parquet")
        if isinstance(conversion_result, dict):
            parquet_dir = Path(str(conversion_result.get("local_parquet_dir") or ""))
            if parquet_dir.exists():
                shutil.rmtree(parquet_dir.parent, ignore_errors=True)

    monkeypatch.setattr(split_module, "enrich_and_clean_parquet_with_postgres", _fake_enrich)
    monkeypatch.setattr(split_module, "upload_parquet_to_minio", _fake_upload)
    monkeypatch.setattr(split_module, "update_processing_ops_success", _fake_update_success)
    monkeypatch.setattr(split_module, "update_processing_ops_failure", _fake_update_failure)
    monkeypatch.setattr(split_module, "cleanup_local_staging_dir", _fake_cleanup_local_staging_dir)

    processed = split_module.enrich_and_clean_parquet_with_postgres(control_payload)
    upload_error = None
    try:
        split_module.upload_parquet_to_minio(processed)
        split_module.update_processing_ops_success(parse_result=control_payload, load_results={"delta_rows": 0})
    except RuntimeError as exc:
        upload_error = str(exc)
        split_module.update_processing_ops_failure(
            failed_demo={
                "match_id": control_payload["match_id"],
                "dem_file_key": control_payload["dem_file_key"],
                "map_partition": control_payload["map_partition"],
                "error_message": upload_error,
            }
        )
    finally:
        split_module.cleanup_local_staging_dir(processed)

    assert upload_error == "upload failed for split strict test"
    assert state["success_updates"] == 0
    assert state["failure_updates"] == 1
    assert call_trace == ["enrich", "upload", "update_failure", "cleanup_parquet"]
    assert not staging_parent.exists()
    assert run_dir.exists()
    shutil.rmtree(run_dir, ignore_errors=True)


@pytest.mark.integration
def test_split_strict_active_path_does_not_reintroduce_convert_json_to_parquet():
    dag_source = (REPO_ROOT / "dags" / "cs2_demo_processing_split_strict_backfill.py").read_text(
        encoding="utf-8"
    )
    assert "convert_json_to_parquet" not in dag_source
