import importlib
import sys
import types
from pathlib import Path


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


def test_build_split_control_parquet_payload_success(monkeypatch, tmp_path: Path):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    run_dir.mkdir(parents=True, exist_ok=True)
    expected_control_dir = run_dir / "control_parquet_merged"

    def _fake_normalize(*, part_dirs, output_dir, required_parquet_files):
        assert list(part_dirs) == [str(run_dir / "part_1"), str(run_dir / "part_2")]
        assert output_dir == expected_control_dir
        assert list(required_parquet_files) == ["kill_events.parquet", "round_events.parquet"]
        return {
            "candidate_parquet_path": str(output_dir),
            "segment_offsets": [0, 12],
            "tables_written": ["kill_events.parquet", "round_events.parquet"],
            "row_counts": {"kill_events.parquet": 22, "round_events.parquet": 30},
            "normalization_stats": {
                "tables": {},
                "totals": {"rows_before_dedupe": 55, "rows_after_dedupe": 52, "dedupe_rows_removed": 3},
            },
        }

    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_PARQUET_FILES", ["kill_events.parquet", "round_events.parquet"])
    monkeypatch.setattr(split_module, "normalize_split_candidate_parquet_directory", _fake_normalize)

    payload = split_module.build_split_control_parquet_payload(
        parse_meta={
            "match_id": 2389642,
            "map_partition": 1,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(run_dir / "part_1"), str(run_dir / "part_2")],
            "parser_output_format": "both",
        },
        validation_meta={
            "passed": True,
            "errors": [],
            "warnings": ["dedupe_warning"],
            "report_path": str(run_dir / "split_strict_report.json"),
        },
    )

    assert payload["success"] is True
    assert payload["local_parquet_dir"] == str(expected_control_dir)
    assert payload["local_parquet_path"] == str(expected_control_dir)
    assert payload["control_parquet_path"] == str(expected_control_dir)
    assert payload["parquet_files"] == [
        str((expected_control_dir / "kill_events.parquet").resolve()),
        str((expected_control_dir / "round_events.parquet").resolve()),
    ]
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert payload["warnings"] == ["dedupe_warning"]
    assert payload["error_message"] is None


def test_build_split_control_parquet_payload_fails_when_parquet_not_requested(tmp_path: Path):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    run_dir.mkdir(parents=True, exist_ok=True)

    payload = split_module.build_split_control_parquet_payload(
        parse_meta={
            "match_id": 2389642,
            "map_partition": 1,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(run_dir / "part_1"), str(run_dir / "part_2")],
            "parser_output_format": "json",
        },
        validation_meta={},
    )

    assert payload["success"] is False
    assert "does not include parquet files required for load: json" in payload["error_message"]
    assert payload["local_parquet_dir"] == str(run_dir)
    assert payload["parquet_files"] == []
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1


def test_build_split_control_parquet_payload_reports_normalization_error(monkeypatch, tmp_path: Path):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    run_dir.mkdir(parents=True, exist_ok=True)

    def _failing_normalize(**_kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(split_module, "normalize_split_candidate_parquet_directory", _failing_normalize)

    payload = split_module.build_split_control_parquet_payload(
        parse_meta={
            "match_id": 2389642,
            "map_partition": 1,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(run_dir / "part_1"), str(run_dir / "part_2")],
            "parser_output_format": "both",
        },
        validation_meta={},
    )

    assert payload["success"] is False
    assert payload["error_message"] == (
        "Failed to prepare split strict control parquet payload: RuntimeError:boom"
    )
    assert payload["local_parquet_dir"] == str(run_dir)
    assert payload["parquet_files"] == []
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1


def test_build_split_control_parquet_payload_warns_about_skipped_parts(monkeypatch, tmp_path: Path):
    split_module = _import_split_module()
    run_dir = tmp_path / "split_run"
    run_dir.mkdir(parents=True, exist_ok=True)

    def _fake_normalize(*, part_dirs, output_dir, required_parquet_files):
        return {
            "candidate_parquet_path": str(output_dir),
            "segment_offsets": [0],
            "tables_written": ["round_events.parquet"],
            "row_counts": {"round_events.parquet": 4},
            "normalization_stats": {
                "part_selection": {
                    "used_parts": ["part_1"],
                    "skipped_parts": [
                        {
                            "part": "part_2",
                            "reason": "aborted_earlier_recording",
                            "covered_by": "part_1",
                        }
                    ],
                    "reordered": False,
                },
            },
        }

    monkeypatch.setattr(split_module, "REQUIRED_SPLIT_PARQUET_FILES", ["round_events.parquet"])
    monkeypatch.setattr(split_module, "normalize_split_candidate_parquet_directory", _fake_normalize)

    payload = split_module.build_split_control_parquet_payload(
        parse_meta={
            "match_id": 1,
            "map_partition": 1,
            "dem_file_key": "a-vs-b-m1-dust2.dem",
            "map_group_key": "a-vs-b-m1-dust2",
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(run_dir / "part_1"), str(run_dir / "part_2")],
            "parser_output_format": "both",
        },
        validation_meta={"passed": True, "errors": [], "warnings": ["existing_warning"]},
    )

    assert payload["success"] is True
    assert payload["warnings"] == [
        "existing_warning",
        "split part part_2 skipped (aborted_earlier_recording): part_1 covers the whole map",
    ]
    assert payload["split_normalization_stats"]["part_selection"]["skipped_parts"][0]["part"] == "part_2"
