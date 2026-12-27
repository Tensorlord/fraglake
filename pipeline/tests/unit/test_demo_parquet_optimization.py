import os
import sys
import types
import logging
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


airflow_module = types.ModuleType("airflow")
airflow_decorators = types.ModuleType("airflow.decorators")
airflow_decorators.task = lambda f=None, **_: f if f is not None else (lambda fn: fn)
airflow_exceptions = types.ModuleType("airflow.exceptions")
airflow_exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
airflow_exceptions.AirflowSkipException = type("AirflowSkipException", (Exception,), {})
airflow_models = types.ModuleType("airflow.models")
airflow_models_variable = types.ModuleType("airflow.models.variable")


class _Variable:
    @staticmethod
    def get(_key, default_var=None):
        return default_var


airflow_models_variable.Variable = _Variable
airflow_module.decorators = airflow_decorators
airflow_module.exceptions = airflow_exceptions
airflow_module.models = airflow_models

airflow_providers = types.ModuleType("airflow.providers")
airflow_providers_amazon = types.ModuleType("airflow.providers.amazon")
airflow_providers_amazon_aws = types.ModuleType("airflow.providers.amazon.aws")
airflow_providers_amazon_aws_hooks = types.ModuleType("airflow.providers.amazon.aws.hooks")
airflow_providers_amazon_aws_hooks_s3 = types.ModuleType("airflow.providers.amazon.aws.hooks.s3")


class _S3Hook:
    def __init__(self, *args, **kwargs):
        pass

    def get_credentials(self):
        return types.SimpleNamespace(access_key=None, secret_key=None, token=None)


airflow_providers_amazon_aws_hooks_s3.S3Hook = _S3Hook

deltalake_module = types.ModuleType("deltalake")
deltalake_module.write_deltalake = lambda *args, **kwargs: None


class _PostCommitHookPropertiesStub:
    def __init__(self, create_checkpoint=True, cleanup_expired_logs=None):
        self.create_checkpoint = create_checkpoint
        self.cleanup_expired_logs = cleanup_expired_logs


deltalake_module.PostCommitHookProperties = _PostCommitHookPropertiesStub
class _FirstWriteDeltaTableStub:
    """DeltaTable stub reporting a not-yet-existing table (first write)."""

    def __init__(self, *args, **kwargs):
        raise FileNotFoundError("_delta_log not found: no such file or directory")


deltalake_module.DeltaTable = _FirstWriteDeltaTableStub

postgres_helper_module = types.ModuleType("tasks.shared.postgres_helper")
postgres_helper_module.get_postgres_hook = lambda: None
postgres_helper_module.sync_serial_sequence = lambda *args, **kwargs: None

nickname_audit_module = types.ModuleType("tasks.shared.nickname_audit")
nickname_audit_module.log_match_nickname_mismatches = lambda *args, **kwargs: None

sys.modules["airflow"] = airflow_module
sys.modules["airflow.decorators"] = airflow_decorators
sys.modules["airflow.exceptions"] = airflow_exceptions
sys.modules["airflow.models"] = airflow_models
sys.modules["airflow.models.variable"] = airflow_models_variable
sys.modules["airflow.providers"] = airflow_providers
sys.modules["airflow.providers.amazon"] = airflow_providers_amazon
sys.modules["airflow.providers.amazon.aws"] = airflow_providers_amazon_aws
sys.modules["airflow.providers.amazon.aws.hooks"] = airflow_providers_amazon_aws_hooks
sys.modules["airflow.providers.amazon.aws.hooks.s3"] = airflow_providers_amazon_aws_hooks_s3
sys.modules["tasks.shared.postgres_helper"] = postgres_helper_module
sys.modules["tasks.shared.nickname_audit"] = nickname_audit_module

# The fake stands in for the installed package only while the modules under test are
# imported and during this file's tests (`_fake_deltalake`); left in sys.modules it
# would reach other test files.
with pytest.MonkeyPatch.context() as stubs:
    stubs.setitem(sys.modules, "deltalake", deltalake_module)
    from dags.tasks import demo_batch_context
    from dags.tasks import demo_processing_tasks_s3 as demo_tasks
    from dags.tasks import demo_processing_tasks_databricks as databricks_tasks
    from dags.tasks import parquet_conversion_tasks as parquet_tasks


# upload_parquet_to_minio builds LakeSettings.from_environment(), which fails
# closed without the five OVH_S3_* variables (no
# defaults). The Delta writes are stubbed, so each test injects non-secret
# fake settings instead of depending on the ambient environment.
_FAKE_LAKE_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "fake-access-key-id",
    "OVH_S3_SECRET_ACCESS_KEY": "fake-secret-access-key",
    "OVH_S3_BUCKET": "lake",
    "OVH_S3_REGION": "waw",
}


@pytest.fixture(autouse=True)
def _fake_deltalake(monkeypatch):
    monkeypatch.setitem(sys.modules, "deltalake", deltalake_module)


@pytest.fixture(autouse=True)
def _fake_lake_environment(monkeypatch):
    for name, value in _FAKE_LAKE_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)


class _FakeTaskInstance:
    def xcom_pull(self, key=None, task_ids=None):
        if key == "dem_file_key" and task_ids == "check_s3_already_processed":
            return "2389331-team-vs-team-m1-dust2.dem"
        return None


def test_check_s3_already_processed_bypasses_success_skip_for_force_reprocess(monkeypatch):
    class _Hook:
        def get_records(self, query, parameters=None):
            return [(1, "success", "2026-04-01T00:00:00Z", "s3://out")]

    pushed = {}

    class _TaskInstance:
        def xcom_push(self, key=None, value=None):
            pushed[key] = value

    monkeypatch.setattr(demo_tasks, "get_postgres_hook", lambda: _Hook())
    demo_processing_module = types.ModuleType("tasks.demo_processing_tasks")
    demo_processing_module.get_dem_file_key_from_s3_path = lambda value: Path(str(value)).name
    demo_processing_module.extract_match_id_from_filename = lambda value: 2389331
    monkeypatch.setitem(sys.modules, "tasks.demo_processing_tasks", demo_processing_module)
    context = {
        "dag_run": types.SimpleNamespace(
            conf={
                "match_id": 2389331,
                "demo_local_path": "/data/demos/2389331/map1.dem",
                "force_reprocess": True,
                "reprocess": {"enabled": True, "mode": "missing_delta_outputs"},
            }
        ),
        "ti": _TaskInstance(),
    }

    assert demo_tasks.check_s3_already_processed(**context) == 2389331
    assert pushed["dem_file_key"] == "map1.dem"
    assert pushed["demo_local_path"] == "/data/demos/2389331/map1.dem"


def test_resolve_match_date_prefers_match_datetime():
    result = demo_tasks._resolve_match_date(
        {
            "match_datetime": "2026-02-14T19:30:00Z",
            "match_date_key": 20260213,
        },
        None,
    )

    assert result.isoformat() == "2026-02-14"


def test_resolve_match_date_falls_back_to_match_date_key_then_logical_date():
    result = demo_tasks._resolve_match_date(
        {
            "match_datetime": "invalid",
            "match_date_key": 20260213,
        },
        datetime(2026, 3, 2, 12, 0, 0),
    )
    assert result.isoformat() == "2026-02-13"

    logical_fallback = demo_tasks._resolve_match_date({}, datetime(2026, 3, 2, 12, 0, 0))
    assert logical_fallback.isoformat() == "2026-03-02"


def test_apply_match_metadata_uses_utc_match_datetime_type():
    df = pd.DataFrame({"row_id": [1]})
    output = demo_tasks._apply_match_metadata(
        df,
        {
            "match_key": 10,
            "match_date_key": 20260323,
            "match_datetime": "2026-03-23T19:30:00Z",
            "event_key": 20,
            "event_name": "event",
            "team1_key": 30,
            "team2_key": 40,
            "team1_name": "A",
            "team2_name": "B",
            "team1_hltv_id": 1,
            "team2_hltv_id": 2,
        },
        ingest_date=date(2026, 3, 24),
        resolved_match_date=date(2026, 3, 23),
    )

    assert str(output["match_datetime"].dtype) == "datetime64[ns, UTC]"
    assert output["match_datetime"].iloc[0].isoformat() == "2026-03-23T19:30:00+00:00"


def test_map_partition_extractors_prefer_last_marker_when_team_name_contains_m_number():
    dem_file_key = "m80-vs-heroic-academy-m1-dust2.dem"

    assert demo_tasks._extract_map_partition(dem_file_key) == 1
    assert parquet_tasks._extract_map_partition(dem_file_key) == 1
    assert demo_tasks._extract_map_info_from_filename(dem_file_key)["map_partition"] == 1


def test_map_partition_extractors_ignore_second_team_m80_token():
    dem_file_key = "liquid-vs-m80-m1-ancient.dem"

    assert demo_tasks._extract_map_partition(dem_file_key) == 1
    assert parquet_tasks._extract_map_partition(dem_file_key) == 1
    assert demo_tasks._extract_map_info_from_filename(dem_file_key)["map_partition"] == 1


def test_map_partition_extractors_use_later_marker_after_second_team_m80_token():
    dem_file_key = "monte-vs-m80-m3-mirage.dem"

    assert demo_tasks._extract_map_partition(dem_file_key) == 3
    assert parquet_tasks._extract_map_partition(dem_file_key) == 3
    assert demo_tasks._extract_map_info_from_filename(dem_file_key)["map_partition"] == 3


def test_map_partition_extractors_default_missing_marker_to_one():
    dem_file_key = "ecstatic-vs-prestige-mirage.dem"

    assert demo_tasks._extract_map_partition(dem_file_key) == 1
    assert parquet_tasks._extract_map_partition(dem_file_key) == 1
    assert demo_tasks._extract_map_info_from_filename(dem_file_key)["map_partition"] == 1


def test_map_info_extracts_map_after_marker_and_before_suffix():
    map_info = demo_tasks._extract_map_info_from_filename(
        "2389000-team-a-vs-team-b-m3-mirage-p2.dem"
    )

    assert map_info["map_partition"] == 3
    assert map_info["map_name"] == "mirage"
    assert map_info["map_name_source"] == "filename"


def test_map_info_canonicalizes_dust2_to_dust():
    map_info = demo_tasks._extract_map_info_from_filename(
        "2388080-arcred-vs-fire-flux-m1-dust2_102900.dem"
    )

    assert map_info["map_partition"] == 1
    assert map_info["map_name"] == "dust"
    assert map_info["map_name_source"] == "filename"


def test_map_info_uses_hltv_maps_played_fallback_for_invalid_filename_token():
    map_info = demo_tasks._extract_map_info_from_filename(
        "2391508-fuzos-vs-mousquetaires-m1-infeno.dem",
        maps_played=["Inferno"],
    )

    assert map_info["map_partition"] == 1
    assert map_info["map_name"] == "inferno"
    assert map_info["map_name_source"] == "hltv_maps_played"


def test_map_info_does_not_resolve_malformed_m_marker():
    map_info = demo_tasks._extract_map_info_from_filename(
        "2390875-folha-amarela-vs-metanoia-m.dem",
        maps_played=["Dust2", "Inferno"],
    )

    assert map_info["map_partition"] == 1
    assert map_info["map_name"] is None
    assert map_info["map_name_source"] == "unresolved"


_HLTV_MAPS = ["Mirage", "Nuke", "Ancient"]


@pytest.mark.parametrize(
    "file_name, explicit_map_partition, map_partition, map_name",
    [
        # No readable name in the file: HLTV's list is read at the given partition.
        ("2389000-team-a-vs-team-b-m2-infeno.dem", 3, 3, "ancient"),
        # No marker in the file: the given partition still picks HLTV's map.
        ("2389000-team-a-vs-team-b-m2mirage.dem", 2, 2, "nuke"),
        ("2389000-team-a-vs-team-b-m2mirage.dem", 1, 1, "mirage"),
        # A map named in the file stays; only the number follows the given partition.
        ("2389000-team-a-vs-team-b-m2-inferno.dem", 3, 3, "inferno"),
        # No partition given: the file name alone, as before.
        ("2389000-team-a-vs-team-b-m2-infeno.dem", None, 2, "nuke"),
        ("2389000-team-a-vs-team-b-m2mirage.dem", None, 1, None),
    ],
)
def test_map_info_follows_an_explicit_map_partition(file_name, explicit_map_partition, map_partition, map_name):
    map_info = demo_tasks._extract_map_info_from_filename(
        file_name,
        maps_played=_HLTV_MAPS,
        explicit_map_partition=explicit_map_partition,
    )

    assert (map_info["map_partition"], map_info["map_name"]) == (map_partition, map_name)


@pytest.mark.parametrize("status", ["success", "failed"])
def test_ops_row_takes_map_number_and_name_from_an_explicit_map_partition(monkeypatch, status):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)
    monkeypatch.setattr(demo_tasks, "_load_maps_played_for_match", lambda _match_id: _HLTV_MAPS)
    demo_result = {
        "match_id": 2389331,
        "match_key": 11,
        "dem_file_key": "2389331-team-a-vs-team-b-m2mirage.dem",
        "s3_key": "2389331/2389331-team-a-vs-team-b-m2mirage.dem",
        "map_partition": 2,
        "explicit_map_partition": 2,
    }

    if status == "success":
        demo_tasks.update_processing_ops_success_s3(
            parse_result=demo_result, load_results={}, dag_run=types.SimpleNamespace(conf={})
        )
    else:
        demo_tasks.update_processing_ops_failure_s3(
            failed_demo=demo_result,
            match_id=2389331,
            match_key=11,
            dag_run=types.SimpleNamespace(conf={}),
        )

    map_name, map_number, parser_status = hook.insert_parameters[4:7]
    assert (map_name, map_number, parser_status) == ("nuke", 2, status)


def test_player_count_anomaly_row_takes_an_explicit_map_partition(monkeypatch):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)
    monkeypatch.setattr(demo_tasks, "_load_maps_played_for_match", lambda _match_id: _HLTV_MAPS)

    demo_tasks._log_player_count_anomaly(
        match_id=2389331,
        match_key=11,
        dem_file_key="2389331-team-a-vs-team-b-m2mirage.dem",
        distinct_players=[f"player_{index}" for index in range(11)],
        explicit_map_partition=2,
    )

    assert tuple(hook.insert_parameters[3:5]) == (2, "nuke")


def test_enrich_and_clean_stamps_the_map_of_an_explicit_map_partition(tmp_path, monkeypatch):
    local_parquet_dir = tmp_path / "parquet"
    local_parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = local_parquet_dir / "kill_events.parquet"
    pq.write_table(pa.table({"value": pa.array([1], type=pa.int64())}), parquet_path)
    monkeypatch.setattr(demo_tasks, "_load_match_metadata", lambda _match_id: {"maps_played": _HLTV_MAPS})
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", lambda: {})

    result = demo_tasks.enrich_and_clean_parquet_with_postgres(
        {
            "local_parquet_dir": str(local_parquet_dir),
            "parquet_files": [str(parquet_path)],
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-a-vs-team-b-m2-infeno.dem",
            "map_partition": 3,
            "explicit_map_partition": 3,
        }
    )

    output_df = pd.read_parquet(result["parquet_files"][0])
    assert output_df["map_partition"].tolist() == [3]
    assert output_df["map_name"].tolist() == ["ancient"]
    assert result["explicit_map_partition"] == 3


def test_databricks_map_info_uses_shared_parser_rules():
    map_info = databricks_tasks._extract_map_info_from_filename(
        "2389000-team-a-vs-team-b-m3-mirage-p2.dem"
    )

    assert map_info["map_number"] == 3
    assert map_info["map_name"] == "mirage"
    assert map_info["map_name_source"] == "filename"


def test_build_arrow_table_matches_bronze_v2_bomb_events_types():
    df = pd.DataFrame(
        {
            "bomb_plant_tick": [100.0, None],
            "start_tick": [200.0, 300.0],
            "end_tick": [400.0, 500.0],
            "match_date_key": [20260323, 20260323],
            "player_hltv_id": [101, 102],
            "team1_hltv_id": [1, 1],
            "team2_hltv_id": [2, 2],
            "match_datetime": [
                pd.Timestamp("2026-03-23T10:00:00Z"),
                pd.Timestamp("2026-03-23T10:00:01Z"),
            ],
        }
    )

    arrow_table, _ = demo_tasks._build_arrow_table_with_inventory_types(df, "bomb_events")
    schema = arrow_table.schema

    assert schema.field("bomb_plant_tick").type == pa.int64()
    assert schema.field("start_tick").type == pa.int64()
    assert schema.field("end_tick").type == pa.int64()
    assert schema.field("match_date_key").type == pa.int32()
    assert schema.field("player_hltv_id").type == pa.int32()
    assert schema.field("team1_hltv_id").type == pa.int32()
    assert schema.field("team2_hltv_id").type == pa.int32()
    assert schema.field("match_datetime").type == pa.timestamp("us", tz="UTC")


def test_arrow_inventory_normalization_and_schema_enforcement():
    table = pa.table(
        {
            "player_inventory_snapshot": pa.array(
                ['{"ak47": 2}', None],
                type=pa.string(),
            ),
        }
    )

    normalized = parquet_tasks._normalize_inventory_columns_arrow(table, "player_states")
    typed = parquet_tasks._ensure_inventory_schema_arrow(normalized, "player_states")

    assert typed.column("player_inventory_snapshot").type == pa.map_(pa.string(), pa.int64())
    assert dict(typed.column("player_inventory_snapshot").to_pylist()[0]) == {"ak47": 2}


def test_with_partition_columns_replaces_existing_values():
    table = pa.table(
        {
            "match_date": pa.array(["2026-02-14"]),
            "match_id": pa.array([999], type=pa.int64()),
            "map_partition": pa.array([9], type=pa.int64()),
        }
    )

    updated = parquet_tasks._with_partition_columns(table, 2389331, 2)

    assert updated.column("match_id").to_pylist() == [2389331]
    assert updated.column("map_partition").to_pylist() == [2]
    assert updated.column("match_id").type == pa.int64()
    assert updated.column("map_partition").type == pa.int64()


def test_upload_parquet_to_minio_uses_append_only_match_date_partition(tmp_path, monkeypatch):
    parquet_path = tmp_path / "kill_events.parquet"
    pq.write_table(
        pa.table(
            {
                "event_id": pa.array(["evt-1"], type=pa.string()),
                "match_date": pa.array(["2026-02-14"]),
                "map_name": pa.array(["dust2"]),
                "value": pa.array([1], type=pa.int64()),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
            }
        ),
        parquet_path,
    )

    calls = []

    def _fake_write_deltalake(*args, **kwargs):
        calls.append(kwargs)
        data = kwargs["data"]
        assert data.column("match_id").to_pylist() == [2389331]
        assert data.column("map_partition").to_pylist() == [1]

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert len(calls) == 1
    assert calls[0]["mode"] == "append"
    assert calls[0]["partition_by"] == ["match_date"]
    assert "predicate" not in calls[0]
    assert result["success"] is True
    assert result["contract_version"] == "upload_result.v1"
    assert result["stage"] == "upload"
    assert result["failure_class"] == "none"
    assert result["error_message"] is None
    assert result["match_id"] == 2389331
    assert result["match_date"] == "2026-02-14"
    assert set(result.keys()) >= {
        "success",
        "contract_version",
        "stage",
        "error_message",
        "failure_class",
        "match_id",
        "match_key",
        "uploaded_files",
        "table_metrics",
        "failed_tables",
    }


def test_upload_parquet_to_minio_requires_match_date_column(tmp_path):
    parquet_path = tmp_path / "kill_events.parquet"
    pq.write_table(
        pa.table(
            {
                "value": pa.array([1], type=pa.int64()),
            }
        ),
        parquet_path,
    )

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )
    assert result["success"] is False
    assert result["contract_version"] == "upload_result.v1"
    assert result["stage"] == "upload"
    assert result["failure_class"] == "validation_error"
    assert "missing required match_date column" in str(result["error_message"])
    assert result["match_id"] == 2389331


def test_upload_parquet_to_minio_requires_map_name_for_bronze_table(tmp_path):
    parquet_path = tmp_path / "kill_events.parquet"
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "value": pa.array([1], type=pa.int64()),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
            }
        ),
        parquet_path,
    )

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert result["failure_class"] == "schema_contract_violation"
    assert "missing required map_name column" in str(result["error_message"])


def test_upload_parquet_to_minio_requires_event_id_for_event_linked_bronze_table(tmp_path):
    parquet_path = tmp_path / "damage_events.parquet"
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "map_name": pa.array(["dust2"]),
                "value": pa.array([1], type=pa.int64()),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
            }
        ),
        parquet_path,
    )

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert result["failure_class"] == "schema_contract_violation"
    assert "damage_events missing required event_id column" in str(result["error_message"])


def test_upload_parquet_to_minio_requires_player_states_inventory_struct_type(tmp_path):
    parquet_path = tmp_path / "player_states.parquet"
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "map_name": pa.array(["dust2"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "inventory": pa.array(['{"has_defuse": true, "weapons": []}'], type=pa.string()),
            }
        ),
        parquet_path,
    )

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert result["failure_class"] == "schema_contract_violation"
    assert "player_states.inventory expected" in str(result["error_message"])


def test_upload_parquet_to_minio_requires_player_event_states_inventory_struct_type(tmp_path):
    parquet_path = tmp_path / "player_event_states.parquet"
    pq.write_table(
        pa.table(
            {
                "event_id": pa.array(["evt-1"], type=pa.string()),
                "match_date": pa.array(["2026-02-14"]),
                "map_name": pa.array(["dust2"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "inventory": pa.array(['{"has_defuse": true, "weapons": []}'], type=pa.string()),
            }
        ),
        parquet_path,
    )

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert result["failure_class"] == "schema_contract_violation"
    assert "player_event_states.inventory expected" in str(result["error_message"])


def test_upload_parquet_to_minio_emits_table_and_stage_metrics(tmp_path, monkeypatch, caplog):
    parquet_path = tmp_path / "kill_events.parquet"
    pq.write_table(
        pa.table(
            {
                "event_id": pa.array(["evt-1"], type=pa.string()),
                "match_date": pa.array(["2026-02-14"]),
                "map_name": pa.array(["dust2"]),
                "value": pa.array([1], type=pa.int64()),
                "match_id": pa.array([0], type=pa.int64()),
                "map_partition": pa.array([0], type=pa.int64()),
            }
        ),
        parquet_path,
    )

    def _fake_write_deltalake(*args, **kwargs):
        return None

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    with caplog.at_level(logging.INFO):
        parquet_tasks.upload_parquet_to_minio(
            {
                "local_parquet_dir": str(tmp_path),
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
            },
            ti=_FakeTaskInstance(),
        )

    table_metric_logs = [record.message for record in caplog.records if "UPLOAD_TABLE_METRIC" in record.message]
    stage_summary_logs = [record.message for record in caplog.records if "UPLOAD_STAGE_SUMMARY" in record.message]

    assert len(table_metric_logs) == 1
    assert "table=kill_events" in table_metric_logs[0]
    assert "status=success" in table_metric_logs[0]
    assert "failure_class=none" in table_metric_logs[0]
    assert len(stage_summary_logs) == 1
    assert "processed_tables=1" in stage_summary_logs[0]
    assert "succeeded_tables=1" in stage_summary_logs[0]
    assert "failed_tables=0" in stage_summary_logs[0]


def test_upload_parquet_to_minio_classifies_timeout_failures(tmp_path, monkeypatch, caplog):
    parquet_path = tmp_path / "kill_events.parquet"
    pq.write_table(
        pa.table(
            {
                "event_id": pa.array(["evt-1"], type=pa.string()),
                "match_date": pa.array(["2026-02-14"]),
                "map_name": pa.array(["dust2"]),
                "value": pa.array([1], type=pa.int64()),
                "match_id": pa.array([0], type=pa.int64()),
                "map_partition": pa.array([0], type=pa.int64()),
            }
        ),
        parquet_path,
    )

    def _fake_write_deltalake(*args, **kwargs):
        raise TimeoutError("upload operation timed out")

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    with caplog.at_level(logging.INFO):
        result = parquet_tasks.upload_parquet_to_minio(
            {
                "local_parquet_dir": str(tmp_path),
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
            },
            ti=_FakeTaskInstance(),
        )

    table_metric_logs = [record.message for record in caplog.records if "UPLOAD_TABLE_METRIC" in record.message]
    stage_summary_logs = [record.message for record in caplog.records if "UPLOAD_STAGE_SUMMARY" in record.message]

    assert result["success"] is False
    assert result["contract_version"] == "upload_result.v1"
    assert result["stage"] == "upload"
    assert result["failure_class"] == "timeout"
    assert "timed out" in str(result["error_message"]).lower()
    assert result["match_id"] == 2389331
    assert result["uploaded_files"] == []
    assert len(result["failed_tables"]) == 1
    assert result["failed_tables"][0]["failure_class"] == "timeout"

    assert len(table_metric_logs) == 1
    assert "status=failed" in table_metric_logs[0]
    assert "failure_class=timeout" in table_metric_logs[0]
    assert "is_timeout=true" in table_metric_logs[0]
    assert len(stage_summary_logs) == 1
    assert "failed_tables=1" in stage_summary_logs[0]
    assert "stage_failure_class=timeout" in stage_summary_logs[0]


def test_upload_parquet_to_minio_returns_deterministic_table_metrics_when_subset_fails(tmp_path, monkeypatch):
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")

    for table_name in ("kill_events", "round_events"):
        pq.write_table(
            pa.table(
                {
                    "match_date": pa.array(["2026-02-14"]),
                    "map_name": pa.array(["dust2"]),
                    "event_id": pa.array(["evt-1"], type=pa.string()),
                    "value": pa.array([1], type=pa.int64()),
                    "match_id": pa.array([2389331], type=pa.int64()),
                    "map_partition": pa.array([1], type=pa.int64()),
                }
            ),
            tmp_path / f"{table_name}.parquet",
        )

    def _fake_write_deltalake(*args, **kwargs):
        table_uri = str(kwargs.get("table_or_uri") or "")
        if table_uri.endswith("/round_events"):
            raise TimeoutError("round_events upload operation timed out")
        return None

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
            "inventory_schema_normalized": True,
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert result["contract_version"] == "upload_result.v1"
    assert result["failure_class"] == "timeout"
    assert result["uploaded_files"] == ["s3://example-legacy-lake-bucket/bronze_v3/kill_events"]
    assert [item["table_name"] for item in result["table_metrics"]] == ["kill_events", "round_events"]
    assert [item["status"] for item in result["table_metrics"]] == ["success", "failed"]
    assert [item["table_name"] for item in result["failed_tables"]] == ["round_events"]


def test_upload_parquet_to_minio_streams_when_schema_is_ready(tmp_path, monkeypatch):
    for table_name in ("kill_events", "round_events"):
        parquet_path = tmp_path / f"{table_name}.parquet"
        pq.write_table(
            pa.table(
                {
                    "match_date": pa.array(["2026-02-14"]),
                    "map_name": pa.array(["dust2"]),
                    "event_id": pa.array(["evt-1"], type=pa.string()),
                    "value": pa.array([1], type=pa.int64()),
                    "match_id": pa.array([2389331], type=pa.int64()),
                    "map_partition": pa.array([1], type=pa.int64()),
                }
            ),
            parquet_path,
        )

    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "2")
    monkeypatch.setenv("MINIO_UPLOAD_BATCH_ROWS", "2048")

    observed_readers = []

    def _fake_write_deltalake(*args, **kwargs):
        data = kwargs["data"]
        observed_readers.append(type(data).__name__)
        assert hasattr(data, "read_next_batch")
        first_batch = data.read_next_batch()
        assert first_batch.num_rows == 1

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
            "inventory_schema_normalized": True,
        },
        ti=_FakeTaskInstance(),
    )

    assert len(observed_readers) == 2
    assert len(result["uploaded_files"]) == 2


def test_upload_parquet_to_minio_normalizes_grenade_trajectory_and_damage_ticks(tmp_path, monkeypatch):
    parquet_path = tmp_path / "grenade_events.parquet"
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"], type=pa.string()),
                "map_name": pa.array(["inferno"], type=pa.string()),
                "event_id": pa.array(["evt-1"], type=pa.string()),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "trajectory": pa.array(
                    ['[{"x":1.0,"y":2.0,"z":3.0},{"x":4.5,"y":5.5,"z":6.5}]'],
                    type=pa.string(),
                ),
                "damage_ticks": pa.array(["[101, 202, 303]"], type=pa.string()),
            }
        ),
        parquet_path,
    )

    observed_tables = []

    def _fake_write_deltalake(*args, **kwargs):
        observed_tables.append(kwargs["data"])

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
            "inventory_schema_normalized": False,
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is True
    assert len(observed_tables) == 1

    written_table = observed_tables[0]
    point_type = pa.struct(
        [
            pa.field("x", pa.float64()),
            pa.field("y", pa.float64()),
            pa.field("z", pa.float64()),
        ]
    )
    assert written_table.column("trajectory").type == pa.list_(point_type)
    assert written_table.column("damage_ticks").type == pa.list_(pa.int64())
    assert written_table.column("trajectory").to_pylist()[0][0] == {"x": 1.0, "y": 2.0, "z": 3.0}
    assert written_table.column("damage_ticks").to_pylist()[0] == [101, 202, 303]


def test_upload_parquet_to_minio_returns_per_match_contracts_for_run_level_merge(tmp_path, monkeypatch):
    parquet_path = tmp_path / "kill_events.parquet"
    pq.write_table(
        pa.table(
            {
                "event_id": pa.array(["evt-1", "evt-2"], type=pa.string()),
                "match_date": pa.array(["2026-02-14", "2026-02-14"]),
                "map_name": pa.array(["dust2", "dust2"]),
                "value": pa.array([1, 2], type=pa.int64()),
                "match_id": pa.array([1001, 2002], type=pa.int64()),
                "map_partition": pa.array([1, 1], type=pa.int64()),
            }
        ),
        parquet_path,
    )

    calls = []

    def _fake_write_deltalake(*args, **kwargs):
        calls.append(kwargs)

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 1001,
            "resolved_match_date": "2026-02-14",
            "run_match_ids": [1001, 2002],
            "run_match_keys": [
                {"match_id": 1001, "match_key": 901},
                {"match_id": 2002, "match_key": 902},
            ],
        },
        ti=_FakeTaskInstance(),
    )

    assert len(calls) == 1
    assert isinstance(result, list)
    assert len(result) == 2
    assert {item["match_id"] for item in result} == {1001, 2002}
    assert {item["match_key"] for item in result} == {901, 902}
    assert all(item["success"] is True for item in result)
    assert all(item["contract_version"] == "upload_result.v1" for item in result)


def _write_bronze_contract_parquet(
    directory: Path,
    table_name: str,
    *,
    match_ids: list[int],
    map_partitions: list[int],
) -> Path:
    """Write a minimal parquet file satisfying the bronze schema contract."""
    row_count = len(match_ids)
    columns = {
        "event_id": pa.array([f"evt-{index}" for index in range(row_count)], type=pa.string()),
        "match_date": pa.array(["2026-02-14"] * row_count),
        "map_name": pa.array(["dust2"] * row_count, type=pa.string()),
        "value": pa.array(list(range(row_count)), type=pa.int64()),
        "match_id": pa.array(match_ids, type=pa.int64()),
        "map_partition": pa.array(map_partitions, type=pa.int64()),
    }
    parquet_path = directory / f"{table_name}.parquet"
    pq.write_table(pa.table(columns), parquet_path)
    return parquet_path


def test_upload_parquet_to_minio_deletes_existing_match_slice_before_append(tmp_path, monkeypatch):
    """Before appending, the upload must delete the exact slice it is
    about to write (scoped predicate, never a full-table operation), so any
    retry / force_reprocess re-run is idempotent."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    for table_name in ("bomb_events", "economy_events"):
        _write_bronze_contract_parquet(
            tmp_path,
            table_name,
            match_ids=[2389331],
            map_partitions=[1],
        )

    events = []
    hooks = []

    class _RecordingDeltaTable:
        def __init__(self, uri, storage_options=None):
            self.uri = str(uri)

        def delete(self, predicate, **kwargs):
            hooks.append(kwargs["post_commithook_properties"])
            events.append(("delete", self.uri, predicate))

    def _fake_write_deltalake(*args, **kwargs):
        hooks.append(kwargs["post_commithook_properties"])
        events.append(("write", str(kwargs["table_or_uri"]), kwargs["mode"]))

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _RecordingDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is True
    # Neither the slice delete nor the append deletes expired log files inside its commit.
    assert len(hooks) == len(events)
    assert all(hook.cleanup_expired_logs is False for hook in hooks)
    deleted_predicates = {uri: predicate for kind, uri, predicate in events if kind == "delete"}
    written_uris = [uri for kind, uri, _mode in events if kind == "write"]

    # Every appended table was pruned exactly once, and its delete came first.
    assert sorted(deleted_predicates) == sorted(written_uris)
    assert len(deleted_predicates) == len(written_uris)
    for index, (kind, uri, *_rest) in enumerate(events):
        if kind == "write":
            assert index > 0
            assert events[index - 1][0] == "delete"
            assert events[index - 1][1] == uri

    # Predicate is scoped to the written (match_id, map_partition) slice only.
    for predicate in deleted_predicates.values():
        assert predicate == "(match_id = 2389331 AND map_partition = 1)"

    assert all(
        metric["pre_append_deleted"] is True for metric in result["table_metrics"]
    )


def test_upload_parquet_to_minio_delete_predicate_covers_exact_written_slice(tmp_path, monkeypatch):
    """For a run-level merge spanning multiple matches/maps, the
    delete predicate must cover exactly the (match_id, map_partition) pairs
    present in the incoming slice -- no unwritten sibling pair may be pruned
    (a partial-map re-run must not wipe maps it did not reprocess)."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    _write_bronze_contract_parquet(
        tmp_path,
        "kill_events",
        match_ids=[1001, 1001, 2002],
        map_partitions=[1, 2, 1],
    )

    deleted_predicates = []

    class _RecordingDeltaTable:
        def __init__(self, uri, storage_options=None):
            pass

        def delete(self, predicate, **kwargs):
            deleted_predicates.append(predicate)

    def _fake_write_deltalake(*args, **kwargs):
        return None

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _RecordingDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 1001,
            "resolved_match_date": "2026-02-14",
            "run_match_ids": [1001, 2002],
            "run_match_keys": [
                {"match_id": 1001, "match_key": 901},
                {"match_id": 2002, "match_key": 902},
            ],
        },
        ti=_FakeTaskInstance(),
    )

    assert all(item["success"] is True for item in result)
    assert deleted_predicates == [
        "(match_id = 1001 AND map_partition = 1) OR "
        "(match_id = 1001 AND map_partition = 2) OR "
        "(match_id = 2002 AND map_partition = 1)"
    ]


def test_upload_parquet_to_minio_streams_slice_pairs_for_delete_predicate(tmp_path, monkeypatch):
    """The streaming upload path derives the same delete predicate
    from the parquet's partition columns without materializing the table."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    monkeypatch.setenv("MINIO_UPLOAD_BATCH_ROWS", "2048")
    _write_bronze_contract_parquet(
        tmp_path,
        "kill_events",
        match_ids=[2389331, 2389331],
        map_partitions=[1, 2],
    )

    events = []

    class _RecordingDeltaTable:
        def __init__(self, uri, storage_options=None):
            self.uri = str(uri)

        def delete(self, predicate, **kwargs):
            events.append(("delete", predicate))

    def _fake_write_deltalake(*args, **kwargs):
        data = kwargs["data"]
        assert hasattr(data, "read_next_batch")
        events.append(("write", type(data).__name__))

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _RecordingDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
            "inventory_schema_normalized": True,
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is True
    assert [kind for kind, *_ in events] == ["delete", "write"]
    assert events[0][1] == (
        "(match_id = 2389331 AND map_partition = 1) OR "
        "(match_id = 2389331 AND map_partition = 2)"
    )


def test_upload_parquet_to_minio_first_write_skips_delete_when_table_missing(tmp_path, monkeypatch):
    """On the very first upload of a table there is nothing to prune;
    the missing-table case must not fail the write nor record a delete."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    _write_bronze_contract_parquet(
        tmp_path,
        "kill_events",
        match_ids=[2389331],
        map_partitions=[1],
    )

    write_calls = []

    class _MissingDeltaTable:
        def __init__(self, *args, **kwargs):
            raise FileNotFoundError("_delta_log not found: no such file or directory")

    def _fake_write_deltalake(*args, **kwargs):
        write_calls.append(kwargs)

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _MissingDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is True
    assert len(write_calls) == 1
    assert all(
        metric["pre_append_deleted"] is False for metric in result["table_metrics"]
    )


def test_upload_parquet_to_minio_aborts_table_write_when_slice_delete_fails(tmp_path, monkeypatch):
    """A failed slice delete must abort that table's write (fail
    closed) -- appending without the delete is exactly how run 5 duplicated
    bomb_events/economy_events."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    _write_bronze_contract_parquet(
        tmp_path,
        "kill_events",
        match_ids=[2389331],
        map_partitions=[1],
    )

    write_calls = []

    class _FailingDeleteDeltaTable:
        def __init__(self, uri, storage_options=None):
            pass

        def delete(self, predicate, **kwargs):
            raise ConnectionError("S3 unreachable while pruning match slice")

    def _fake_write_deltalake(*args, **kwargs):
        write_calls.append(kwargs)

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _FailingDeleteDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert write_calls == []
    assert len(result["failed_tables"]) == 1
    assert result["failed_tables"][0]["table_name"] == "kill_events"
    assert result["failed_tables"][0]["failure_type"] == "ConnectionError"
    assert result["failed_tables"][0]["pre_append_deleted"] is False
    assert result["uploaded_files"] == []


def test_upload_parquet_to_minio_failure_payload_reports_tables_written_by_inflight_workers(
    tmp_path, monkeypatch
):
    """run-4 repro: with parallel table writers, a fast-failing table
    aborts the stage while slower in-flight writes still land in bronze. The
    old code reported uploaded_files: [] anyway; the failure payload must list
    every table actually uploaded so ops never sees a false clean state."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "2")
    for table_name in ("bomb_events", "damage_events"):
        _write_bronze_contract_parquet(
            tmp_path,
            table_name,
            match_ids=[2389331],
            map_partitions=[1],
        )

    damage_write_attempted = threading.Event()

    class _RecordingDeltaTable:
        def __init__(self, uri, storage_options=None):
            pass

        def delete(self, predicate, **kwargs):
            return None

    def _fake_write_deltalake(*args, **kwargs):
        uri = str(kwargs["table_or_uri"])
        if uri.endswith("/damage_events"):
            damage_write_attempted.set()
            raise TimeoutError("damage_events upload operation timed out")
        # The slow table must still be in flight when the fast one fails.
        assert damage_write_attempted.wait(timeout=30)

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _RecordingDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert result["failure_class"] == "timeout"
    assert result["uploaded_files"] == ["s3://example-legacy-lake-bucket/bronze_v3/bomb_events"]
    assert [item["table_name"] for item in result["failed_tables"]] == ["damage_events"]
    assert sorted(item["table_name"] for item in result["table_metrics"]) == [
        "bomb_events",
        "damage_events",
    ]


def test_upload_parquet_to_minio_failure_payload_counts_table_once_when_success_precedes_failure(
    tmp_path, monkeypatch, caplog
):
    """The real run-4 ordering: bomb_events succeeds
    BEFORE damage_events fails, so the main as_completed loop has already
    consumed the bomb success when the failure branch runs. The harvest must
    not re-record it: uploaded_files lists bomb_events exactly once and the
    stage summary counts the real 2-table stage (not processed_tables=3)."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "2")
    for table_name in ("bomb_events", "damage_events"):
        _write_bronze_contract_parquet(
            tmp_path,
            table_name,
            match_ids=[2389331],
            map_partitions=[1],
        )

    bomb_write_landed = threading.Event()

    class _RecordingDeltaTable:
        def __init__(self, uri, storage_options=None):
            pass

        def delete(self, predicate, **kwargs):
            return None

    def _fake_write_deltalake(*args, **kwargs):
        uri = str(kwargs["table_or_uri"])
        if uri.endswith("/bomb_events"):
            bomb_write_landed.set()
            return None
        # damage_events: fail only after the bomb write landed AND the main
        # loop had ample time to consume that success (the double-count
        # ordering from finding 1).
        assert bomb_write_landed.wait(timeout=30)
        time.sleep(0.5)
        raise TimeoutError("damage_events upload operation timed out")

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _RecordingDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    with caplog.at_level(logging.INFO):
        result = parquet_tasks.upload_parquet_to_minio(
            {
                "local_parquet_dir": str(tmp_path),
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
            },
            ti=_FakeTaskInstance(),
        )

    assert result["success"] is False
    assert result["failure_class"] == "timeout"
    assert result["uploaded_files"] == ["s3://example-legacy-lake-bucket/bronze_v3/bomb_events"]
    assert [item["table_name"] for item in result["failed_tables"]] == ["damage_events"]
    assert sorted(item["table_name"] for item in result["table_metrics"]) == [
        "bomb_events",
        "damage_events",
    ]

    stage_summary_logs = [
        record.message for record in caplog.records if "UPLOAD_STAGE_SUMMARY" in record.message
    ]
    assert len(stage_summary_logs) == 1
    assert "processed_tables=2" in stage_summary_logs[0]
    assert "succeeded_tables=1" in stage_summary_logs[0]
    assert "failed_tables=1" in stage_summary_logs[0]


def test_upload_parquet_to_minio_delete_fails_closed_on_ambiguous_not_found_error(tmp_path, monkeypatch):
    """A generic infra 'not found' (e.g. a proxy 404)
    at the DeltaTable open is NOT a missing table. Skipping the delete on such
    an error would append un-pruned rows, so the write must fail closed."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    _write_bronze_contract_parquet(
        tmp_path,
        "kill_events",
        match_ids=[2389331],
        map_partitions=[1],
    )

    write_calls = []

    class _AmbiguousNotFoundDeltaTable:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("HTTP 404 Not Found from storage proxy")

    def _fake_write_deltalake(*args, **kwargs):
        write_calls.append(kwargs)

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _AmbiguousNotFoundDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert write_calls == []
    assert result["uploaded_files"] == []
    assert len(result["failed_tables"]) == 1
    assert result["failed_tables"][0]["failure_type"] == "RuntimeError"
    assert result["failed_tables"][0]["pre_append_deleted"] is False


def test_upload_parquet_to_minio_first_write_skips_delete_for_table_not_found_error_type(
    tmp_path, monkeypatch
):
    """Positive control: deltalake's specific
    TableNotFoundError shape still means 'first write -- nothing to prune'."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    _write_bronze_contract_parquet(
        tmp_path,
        "kill_events",
        match_ids=[2389331],
        map_partitions=[1],
    )

    write_calls = []
    fake_table_not_found_error = type("TableNotFoundError", (Exception,), {})

    class _NotFoundDeltaTable:
        def __init__(self, *args, **kwargs):
            raise fake_table_not_found_error("Invalid table location")

    def _fake_write_deltalake(*args, **kwargs):
        write_calls.append(kwargs)

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _NotFoundDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is True
    assert len(write_calls) == 1
    assert all(
        metric["pre_append_deleted"] is False for metric in result["table_metrics"]
    )


def test_upload_parquet_to_minio_rejects_null_partition_keys_before_write(tmp_path, monkeypatch):
    """Rows with NULL match_id/map_partition are
    unreachable by the delete-before-append predicate, so appending them would
    duplicate them on every rerun. They must fail fast before any delete/write."""
    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    pq.write_table(
        pa.table(
            {
                "event_id": pa.array(["evt-1"], type=pa.string()),
                "match_date": pa.array(["2026-02-14"]),
                "map_name": pa.array(["dust2"], type=pa.string()),
                "value": pa.array([1], type=pa.int64()),
                "match_id": pa.array([None], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
            }
        ),
        tmp_path / "kill_events.parquet",
    )

    delete_calls = []
    write_calls = []

    class _RecordingDeltaTable:
        def __init__(self, uri, storage_options=None):
            pass

        def delete(self, predicate, **kwargs):
            delete_calls.append(predicate)

    def _fake_write_deltalake(*args, **kwargs):
        write_calls.append(kwargs)

    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _RecordingDeltaTable)
    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    result = parquet_tasks.upload_parquet_to_minio(
        {
            "local_parquet_dir": str(tmp_path),
            "match_id": 2389331,
            "resolved_match_date": "2026-02-14",
        },
        ti=_FakeTaskInstance(),
    )

    assert result["success"] is False
    assert result["failure_class"] == "validation_error"
    assert "NULL match_id/map_partition" in str(result["error_message"])
    assert delete_calls == []
    assert write_calls == []
    assert result["uploaded_files"] == []


def test_merge_match_tables_combines_multi_map_outputs(tmp_path):
    map1_dir = tmp_path / "map1"
    map2_dir = tmp_path / "map2"
    map1_dir.mkdir(parents=True, exist_ok=True)
    map2_dir.mkdir(parents=True, exist_ok=True)

    map1_kill = map1_dir / "kill_events.parquet"
    map2_kill = map2_dir / "kill_events.parquet"
    map1_round = map1_dir / "round_events.parquet"
    map2_round = map2_dir / "round_events.parquet"

    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "value": pa.array([10], type=pa.int64()),
            }
        ),
        map1_kill,
    )
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([2], type=pa.int64()),
                "value": pa.array([20], type=pa.int64()),
            }
        ),
        map2_kill,
    )
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "round_num": pa.array([1], type=pa.int64()),
            }
        ),
        map1_round,
    )
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([2], type=pa.int64()),
                "round_num": pa.array([1], type=pa.int64()),
            }
        ),
        map2_round,
    )

    result = parquet_tasks.merge_match_tables(
        [
            {
                "local_parquet_dir": str(map1_dir),
                "parquet_files": [str(map1_kill), str(map1_round)],
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
                "inventory_schema_normalized": True,
            },
            {
                "local_parquet_dir": str(map2_dir),
                "parquet_files": [str(map2_kill), str(map2_round)],
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
                "inventory_schema_normalized": True,
            },
        ]
    )

    assert result["match_id"] == 2389331
    assert result["resolved_match_date"] == "2026-02-14"
    assert result["merged_demo_count"] == 2
    assert len(result["parquet_files"]) == 2

    merged_kill = Path(result["local_parquet_dir"]) / "kill_events.parquet"
    merged_kill_df = pd.read_parquet(merged_kill).sort_values("map_partition")
    assert merged_kill_df["map_partition"].tolist() == [1, 2]
    assert merged_kill_df["value"].tolist() == [10, 20]


def test_merge_match_tables_supports_run_level_multi_match_inputs(tmp_path):
    match1_dir = tmp_path / "match1"
    match2_dir = tmp_path / "match2"
    match1_dir.mkdir(parents=True, exist_ok=True)
    match2_dir.mkdir(parents=True, exist_ok=True)

    match1_kill = match1_dir / "kill_events.parquet"
    match2_kill = match2_dir / "kill_events.parquet"

    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([1001], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "value": pa.array([11], type=pa.int64()),
            }
        ),
        match1_kill,
    )
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-15"]),
                "match_id": pa.array([2002], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "value": pa.array([22], type=pa.int64()),
            }
        ),
        match2_kill,
    )

    result = parquet_tasks.merge_match_tables(
        [
            {
                "local_parquet_dir": str(match1_dir),
                "parquet_files": [str(match1_kill)],
                "match_id": 1001,
                "match_key": 901,
                "resolved_match_date": "2026-02-14",
            },
            {
                "local_parquet_dir": str(match2_dir),
                "parquet_files": [str(match2_kill)],
                "match_id": 2002,
                "match_key": 902,
                "resolved_match_date": "2026-02-15",
            },
        ]
    )

    assert result["run_match_ids"] == [1001, 2002]
    assert result["run_resolved_match_dates"] == ["2026-02-14", "2026-02-15"]
    assert result["run_match_keys"] == [
        {"match_id": 1001, "match_key": 901},
        {"match_id": 2002, "match_key": 902},
    ]
    merged_kill = Path(result["local_parquet_dir"]) / "kill_events.parquet"
    merged_table = pq.read_table(merged_kill)
    assert sorted(merged_table.column("match_id").to_pylist()) == [1001, 2002]
    assert sorted(merged_table.column("value").to_pylist()) == [11, 22]


def test_merge_match_tables_harmonizes_killer_steam_id_double_to_int64(tmp_path):
    map1_dir = tmp_path / "map1"
    map2_dir = tmp_path / "map2"
    map1_dir.mkdir(parents=True, exist_ok=True)
    map2_dir.mkdir(parents=True, exist_ok=True)

    map1_kill = map1_dir / "kill_events.parquet"
    map2_kill = map2_dir / "kill_events.parquet"

    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "killer_steam_id": pa.array([123], type=pa.int64()),
            }
        ),
        map1_kill,
    )
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([2], type=pa.int64()),
                "killer_steam_id": pa.array([456.0], type=pa.float64()),
            }
        ),
        map2_kill,
    )

    result = parquet_tasks.merge_match_tables(
        [
            {
                "local_parquet_dir": str(map1_dir),
                "parquet_files": [str(map1_kill)],
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
            },
            {
                "local_parquet_dir": str(map2_dir),
                "parquet_files": [str(map2_kill)],
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
            },
        ]
    )

    merged_kill = Path(result["local_parquet_dir"]) / "kill_events.parquet"
    merged_table = pq.read_table(merged_kill)
    field_index = merged_table.schema.get_field_index("killer_steam_id")

    assert field_index >= 0
    assert merged_table.schema.field(field_index).type == pa.int64()
    assert sorted(merged_table.column("killer_steam_id").to_pylist()) == [123, 456]


def test_merge_match_tables_raises_on_non_integral_killer_steam_id_float(tmp_path):
    map1_dir = tmp_path / "map1"
    map2_dir = tmp_path / "map2"
    map1_dir.mkdir(parents=True, exist_ok=True)
    map2_dir.mkdir(parents=True, exist_ok=True)

    map1_kill = map1_dir / "kill_events.parquet"
    map2_kill = map2_dir / "kill_events.parquet"

    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "killer_steam_id": pa.array([123], type=pa.int64()),
            }
        ),
        map1_kill,
    )
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([2], type=pa.int64()),
                "killer_steam_id": pa.array([456.5], type=pa.float64()),
            }
        ),
        map2_kill,
    )

    with pytest.raises(ValueError, match="non-integral float values"):
        parquet_tasks.merge_match_tables(
            [
                {
                    "local_parquet_dir": str(map1_dir),
                    "parquet_files": [str(map1_kill)],
                    "match_id": 2389331,
                    "resolved_match_date": "2026-02-14",
                },
                {
                    "local_parquet_dir": str(map2_dir),
                    "parquet_files": [str(map2_kill)],
                    "match_id": 2389331,
                    "resolved_match_date": "2026-02-14",
                },
            ]
        )


def test_merge_match_tables_harmonizes_hltv_id_suffix_fields_to_int64(tmp_path):
    map1_dir = tmp_path / "map1"
    map2_dir = tmp_path / "map2"
    map1_dir.mkdir(parents=True, exist_ok=True)
    map2_dir.mkdir(parents=True, exist_ok=True)

    map1_weapon = map1_dir / "weapon_fire_events.parquet"
    map2_weapon = map2_dir / "weapon_fire_events.parquet"

    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([1], type=pa.int64()),
                "shooter_hltv_id": pa.array([501], type=pa.int64()),
            }
        ),
        map1_weapon,
    )
    pq.write_table(
        pa.table(
            {
                "match_date": pa.array(["2026-02-14"]),
                "match_id": pa.array([2389331], type=pa.int64()),
                "map_partition": pa.array([2], type=pa.int64()),
                "shooter_hltv_id": pa.array([777.0], type=pa.float64()),
            }
        ),
        map2_weapon,
    )

    result = parquet_tasks.merge_match_tables(
        [
            {
                "local_parquet_dir": str(map1_dir),
                "parquet_files": [str(map1_weapon)],
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
            },
            {
                "local_parquet_dir": str(map2_dir),
                "parquet_files": [str(map2_weapon)],
                "match_id": 2389331,
                "resolved_match_date": "2026-02-14",
            },
        ]
    )

    merged_weapon = Path(result["local_parquet_dir"]) / "weapon_fire_events.parquet"
    merged_table = pq.read_table(merged_weapon)
    field_index = merged_table.schema.get_field_index("shooter_hltv_id")

    assert field_index >= 0
    assert merged_table.schema.field(field_index).type == pa.int64()
    assert sorted(merged_table.column("shooter_hltv_id").to_pylist()) == [501, 777]


def test_cleanup_local_staging_dir_removes_merged_match_directory(tmp_path, monkeypatch):
    staging_root = tmp_path / "staging"
    monkeypatch.setattr(parquet_tasks, "LOCAL_STAGING_DIR", staging_root)

    merged_parquet_dir = staging_root / "2389331_merged_deadbeef" / "parquet"
    merged_parquet_dir.mkdir(parents=True, exist_ok=True)
    (merged_parquet_dir / "kill_events.parquet").write_bytes(b"parquet-bytes")

    parquet_tasks.cleanup_local_staging_dir(
        {
            "local_parquet_dir": str(merged_parquet_dir),
            "match_id": 2389331,
        },
        match_id=2389331,
    )

    assert not merged_parquet_dir.parent.exists()


class _CleanupTaskInstance:
    """XComs as the cleanup task sees them: only the already-processed check may have pushed one."""

    def __init__(self, checked_match_id=None):
        self.checked_match_id = checked_match_id

    def xcom_pull(self, key=None, task_ids=None):
        return self.checked_match_id if task_ids == "check_s3_already_processed" else None


def _staged_dir(path: Path) -> Path:
    path.mkdir(parents=True)
    (path / "kill_events.parquet").write_bytes(b"parquet-bytes")
    return path


def test_cleanup_local_staging_dir_succeeds_with_nothing_to_name_a_directory(tmp_path, monkeypatch):
    staging_root = tmp_path / "staging"
    monkeypatch.setattr(parquet_tasks, "LOCAL_STAGING_DIR", staging_root)
    other_runs_dir = _staged_dir(staging_root / "2389331_team-vs-team-m1-nuke" / "parquet")

    # The producer of the result and the already-processed check were skipped.
    parquet_tasks.cleanup_local_staging_dir(None, ti=_CleanupTaskInstance())

    assert other_runs_dir.exists()


def test_cleanup_local_staging_dir_removes_empty_match_directory_of_the_checked_match(tmp_path, monkeypatch):
    staging_root = tmp_path / "staging"
    monkeypatch.setattr(parquet_tasks, "LOCAL_STAGING_DIR", staging_root)
    match_dir = staging_root / "2389331"
    match_dir.mkdir(parents=True)

    parquet_tasks.cleanup_local_staging_dir(ti=_CleanupTaskInstance(checked_match_id=2389331))

    assert not match_dir.exists()


def test_cleanup_local_staging_dir_removes_the_directories_of_a_failed_map(tmp_path, monkeypatch):
    staging_root = tmp_path / "staging"
    parser_root = tmp_path / "parser"
    monkeypatch.setattr(parquet_tasks, "LOCAL_STAGING_DIR", staging_root)
    monkeypatch.setenv("PARSER_LOCAL_BASE_DIR", str(parser_root))
    parquet_dir = _staged_dir(staging_root / "2389331_team-vs-team-m1-nuke" / "parquet")
    parser_dir = _staged_dir(parser_root / "2389331_team-vs-team-m1-nuke")

    parquet_tasks.cleanup_local_staging_dir(
        {
            "success": False,
            "match_id": 2389331,
            "local_parquet_dir": str(parquet_dir),
            "local_parquet_path": str(parser_dir),
        },
        ti=_CleanupTaskInstance(),
    )

    assert not parquet_dir.parent.exists()
    assert not parser_dir.exists()


def test_cleanup_local_staging_dir_fails_for_a_result_without_a_match_id(tmp_path, monkeypatch):
    staging_root = tmp_path / "staging"
    monkeypatch.setattr(parquet_tasks, "LOCAL_STAGING_DIR", staging_root)
    parquet_dir = _staged_dir(staging_root / "2389331_team-vs-team-m1-nuke" / "parquet")

    with pytest.raises(ValueError, match="match_id not provided"):
        parquet_tasks.cleanup_local_staging_dir(
            {"local_parquet_dir": str(parquet_dir)},
            ti=_CleanupTaskInstance(),
        )


@pytest.mark.parametrize("locked_in", ["parquet_staging", "parser"])
def test_cleanup_local_staging_dir_fails_when_a_directory_stays_and_still_removes_the_others(
    tmp_path, monkeypatch, locked_in
):
    staging_root = tmp_path / "staging"
    parser_root = tmp_path / "parser"
    monkeypatch.setattr(parquet_tasks, "LOCAL_STAGING_DIR", staging_root)
    monkeypatch.setenv("PARSER_LOCAL_BASE_DIR", str(parser_root))
    parquet_dir = _staged_dir(staging_root / "2389331_team-vs-team-m1-nuke" / "parquet")
    parser_dir = _staged_dir(parser_root / "2389331_team-vs-team-m1-nuke")
    if locked_in == "parser":
        locked_file, removable_dir = parser_dir / "locked.parquet", parquet_dir.parent
    else:
        locked_file, removable_dir = parquet_dir / "locked.parquet", parser_dir
    locked_file.write_bytes(b"parquet-bytes")
    real_unlink = os.unlink

    def _unlink(path, *args, **kwargs):
        if os.path.basename(path) == "locked.parquet":
            raise PermissionError("locked.parquet cannot be deleted")
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", _unlink)

    with pytest.raises(RuntimeError, match="left directories on disk"):
        parquet_tasks.cleanup_local_staging_dir(
            {
                "match_id": 2389331,
                "local_parquet_dir": str(parquet_dir),
                "local_parquet_path": str(parser_dir),
            },
            ti=_CleanupTaskInstance(),
        )

    assert locked_file.exists()
    assert not removable_dir.exists()


def test_cleanup_local_staging_dir_succeeds_when_another_cleanup_removed_the_directory_first(
    tmp_path, monkeypatch
):
    staging_root = tmp_path / "staging"
    monkeypatch.setattr(parquet_tasks, "LOCAL_STAGING_DIR", staging_root)
    match_dir = staging_root / "2389331"
    match_dir.mkdir(parents=True)

    def _removed_elsewhere(path, *args, **kwargs):
        os.rmdir(path)
        raise FileNotFoundError(str(path))

    monkeypatch.setattr(parquet_tasks.shutil, "rmtree", _removed_elsewhere)

    parquet_tasks.cleanup_local_staging_dir(ti=_CleanupTaskInstance(checked_match_id=2389331))

    assert not match_dir.exists()


def test_enrich_and_clean_parquet_with_postgres_stamps_partition_columns(tmp_path, monkeypatch):
    local_parquet_dir = tmp_path / "parquet"
    local_parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = local_parquet_dir / "kill_events.parquet"
    pq.write_table(pa.table({"value": pa.array([1], type=pa.int64())}), parquet_path)

    monkeypatch.setattr(demo_tasks, "_load_match_metadata", lambda _match_id: {})
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", lambda: {})

    class _FakeEnrichTaskInstance:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "lookup_match_key":
                return 123
            if key == "dem_file_key" and task_ids == "check_s3_already_processed":
                return "2389331-team-vs-team-m2-dust2.dem"
            return None

    result = demo_tasks.enrich_and_clean_parquet_with_postgres(
        {
            "local_parquet_dir": str(local_parquet_dir),
            "parquet_files": [str(parquet_path)],
            "match_id": 2389331,
        },
        ti=_FakeEnrichTaskInstance(),
    )

    output_file = Path(result["parquet_files"][0])
    output_df = pd.read_parquet(output_file)

    assert output_df["match_id"].tolist() == [2389331]
    assert output_df["map_partition"].tolist() == [2]
    assert output_df["map_name"].tolist() == ["dust"]


def test_enrich_and_clean_parquet_with_postgres_normalizes_player_states_inventory_struct(tmp_path, monkeypatch):
    local_parquet_dir = tmp_path / "parquet"
    local_parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = local_parquet_dir / "player_states.parquet"
    pq.write_table(
        pa.table(
            {
                "player_name": pa.array(["player_a"], type=pa.string()),
                "inventory": pa.array(
                    ['{"has_defuse": true, "weapons": [{"name": "ak47", "type": "rifle", "ammo_in_clip": 30, "ammo_reserve": 90}]}'],
                    type=pa.string(),
                ),
            }
        ),
        parquet_path,
    )

    monkeypatch.setattr(demo_tasks, "_load_match_metadata", lambda _match_id: {})
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", lambda: {})

    class _FakeEnrichTaskInstance:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "lookup_match_key":
                return 123
            if key == "dem_file_key" and task_ids == "check_s3_already_processed":
                return "2389331-team-vs-team-m2-dust2.dem"
            return None

    result = demo_tasks.enrich_and_clean_parquet_with_postgres(
        {
            "local_parquet_dir": str(local_parquet_dir),
            "parquet_files": [str(parquet_path)],
            "match_id": 2389331,
        },
        ti=_FakeEnrichTaskInstance(),
    )

    assert result["success"] is True
    assert result["inventory_schema_normalized"] is True

    output_file = Path(result["parquet_files"][0])
    output_table = pq.read_table(output_file)
    inventory_idx = output_table.schema.get_field_index("inventory")
    assert inventory_idx >= 0
    weapon_type = pa.struct(
        [
            pa.field("ammo_in_clip", pa.int64()),
            pa.field("ammo_reserve", pa.int64()),
            pa.field("name", pa.string()),
            pa.field("type", pa.string()),
        ]
    )
    expected_type = pa.struct(
        [
            pa.field("has_defuse", pa.bool_()),
            pa.field("weapons", pa.list_(weapon_type)),
        ]
    )
    assert output_table.schema.field(inventory_idx).type == expected_type


def test_enrich_and_clean_parquet_with_postgres_normalizes_player_event_states_inventory_struct(
    tmp_path,
    monkeypatch,
):
    local_parquet_dir = tmp_path / "parquet"
    local_parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = local_parquet_dir / "player_event_states.parquet"
    pq.write_table(
        pa.table(
            {
                "player_name": pa.array(["player_a"], type=pa.string()),
                "inventory": pa.array(
                    ['{"has_defuse": true, "weapons": [{"name": "ak47", "type": "rifle", "ammo_in_clip": 30, "ammo_reserve": 90}]}'],
                    type=pa.string(),
                ),
            }
        ),
        parquet_path,
    )

    monkeypatch.setattr(demo_tasks, "_load_match_metadata", lambda _match_id: {})
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", lambda: {})

    class _FakeEnrichTaskInstance:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "lookup_match_key":
                return 123
            if key == "dem_file_key" and task_ids == "check_s3_already_processed":
                return "2389331-team-vs-team-m2-dust2.dem"
            return None

    result = demo_tasks.enrich_and_clean_parquet_with_postgres(
        {
            "local_parquet_dir": str(local_parquet_dir),
            "parquet_files": [str(parquet_path)],
            "match_id": 2389331,
        },
        ti=_FakeEnrichTaskInstance(),
    )

    assert result["success"] is True
    assert result["inventory_schema_normalized"] is True

    output_file = Path(result["parquet_files"][0])
    output_table = pq.read_table(output_file)
    inventory_idx = output_table.schema.get_field_index("inventory")
    assert inventory_idx >= 0
    assert output_table.schema.field(inventory_idx).type == demo_tasks._player_states_inventory_struct_type()


def test_player_event_states_identity_resolution_uses_steam_id64():
    df = pd.DataFrame(
        {
            "steam_id_64": [76561198012345678, 0],
            "player_hltv_id": [pd.NA, pd.NA],
        }
    )

    result = demo_tasks._apply_identity_resolution_metadata(
        df,
        "player_event_states",
        {"76561198012345678": 9001},
    )

    assert int(result.loc[0, "player_hltv_id"]) == 9001
    assert pd.isna(result.loc[1, "player_hltv_id"])


def test_enrich_and_clean_parquet_with_postgres_fails_on_malformed_player_states_inventory(tmp_path, monkeypatch):
    local_parquet_dir = tmp_path / "parquet"
    local_parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = local_parquet_dir / "player_states.parquet"
    pq.write_table(
        pa.table(
            {
                "player_name": pa.array(["player_a"], type=pa.string()),
                "inventory": pa.array(['{"has_defuse": true, "weapons": [INVALID_JSON]}'], type=pa.string()),
            }
        ),
        parquet_path,
    )

    monkeypatch.setattr(demo_tasks, "_load_match_metadata", lambda _match_id: {})
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", lambda: {})

    class _FakeEnrichTaskInstance:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "lookup_match_key":
                return 123
            if key == "dem_file_key" and task_ids == "check_s3_already_processed":
                return "2389331-team-vs-team-m2-dust2.dem"
            return None

    result = demo_tasks.enrich_and_clean_parquet_with_postgres(
        {
            "local_parquet_dir": str(local_parquet_dir),
            "parquet_files": [str(parquet_path)],
            "match_id": 2389331,
        },
        ti=_FakeEnrichTaskInstance(),
    )

    assert result["success"] is False
    assert result["inventory_schema_normalized"] is False
    assert "schema contract violation" in str(result["error_message"]).lower()
    assert result["parquet_files"] == []


def test_enrich_and_clean_parquet_with_postgres_preserves_nullable_assister_steam_id_precision(tmp_path, monkeypatch):
    local_parquet_dir = tmp_path / "parquet"
    local_parquet_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = local_parquet_dir / "kill_events.parquet"
    expected_assister = 76561198012345679
    pq.write_table(
        pa.table(
            {
                "assister_steam_id": pa.array([expected_assister, None], type=pa.int64()),
                "assister_name": pa.array(["player_a", None], type=pa.string()),
            }
        ),
        parquet_path,
    )

    monkeypatch.setattr(demo_tasks, "_load_match_metadata", lambda _match_id: {})
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", lambda: {})

    class _FakeEnrichTaskInstance:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "lookup_match_key":
                return 123
            if key == "dem_file_key" and task_ids == "check_s3_already_processed":
                return "2389331-team-vs-team-m2-dust2.dem"
            return None

    result = demo_tasks.enrich_and_clean_parquet_with_postgres(
        {
            "local_parquet_dir": str(local_parquet_dir),
            "parquet_files": [str(parquet_path)],
            "match_id": 2389331,
        },
        ti=_FakeEnrichTaskInstance(),
    )

    output_file = Path(result["parquet_files"][0])
    output_table = pq.read_table(output_file)
    field_index = output_table.schema.get_field_index("assister_steam_id")

    assert field_index >= 0
    assert output_table.schema.field(field_index).type == pa.int64()
    assert output_table.column("assister_steam_id").to_pylist() == [expected_assister, None]


def test_update_processing_ops_failure_s3_marks_load_phase_failure_message(monkeypatch):
    captured = {}

    class _FakeHook:
        def get_first(self, query, parameters=None):
            raise AssertionError("status update should use deterministic upsert without pre-read")

        def run(self, query, parameters=None):
            captured["query"] = query
            captured["parameters"] = parameters

    monkeypatch.setattr(postgres_helper_module, "get_postgres_hook", lambda: _FakeHook())
    monkeypatch.setattr(demo_tasks, "get_postgres_hook", lambda: _FakeHook())
    tasks_demo_module = sys.modules.get("tasks.demo_processing_tasks_s3")
    if tasks_demo_module is not None:
        monkeypatch.setattr(tasks_demo_module, "get_postgres_hook", lambda: _FakeHook(), raising=False)

    class _FakeFailureTI:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "parse_parser_output":
                return {
                    "success": True,
                    "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
                    "local_json_path": "/tmp/local-json",
                }
            return None

    demo_tasks.update_processing_ops_failure_s3(
        failed_demo={
            "match_id": 2389331,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
        },
        match_id=2389331,
        match_key=11,
        ti=_FakeFailureTI(),
        dag_run=types.SimpleNamespace(conf={}),
    )

    params = captured["parameters"]
    assert "CREATE UNIQUE INDEX IF NOT EXISTS uk_fact_demo_processing_ops_match_demo" not in captured["query"]
    assert "ON CONFLICT (hltv_match_id, dem_file_s3_key)" in captured["query"]
    assert params[6] == "failed"
    assert params[7] == "Match-level load phase failed before final write"
    assert params[8] == "/tmp/local-json"


def test_update_processing_ops_failure_s3_uses_parser_error_from_mapped_list(monkeypatch):
    captured = {}

    class _FakeHook:
        def get_first(self, query, parameters=None):
            raise AssertionError("status update should use deterministic upsert without pre-read")

        def run(self, query, parameters=None):
            captured["query"] = query
            captured["parameters"] = parameters

    monkeypatch.setattr(postgres_helper_module, "get_postgres_hook", lambda: _FakeHook())
    monkeypatch.setattr(demo_tasks, "get_postgres_hook", lambda: _FakeHook())
    tasks_demo_module = sys.modules.get("tasks.demo_processing_tasks_s3")
    if tasks_demo_module is not None:
        monkeypatch.setattr(tasks_demo_module, "get_postgres_hook", lambda: _FakeHook(), raising=False)

    class _FakeFailureTI:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "parse_parser_output":
                return [
                    {
                        "success": True,
                        "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
                        "local_json_path": "/tmp/map1",
                    },
                    {
                        "success": False,
                        "dem_file_key": "2389331-team-vs-team-m2-inferno.dem",
                        "error": "Parser output incomplete - missing JSON files",
                        "local_json_path": "/tmp/map2",
                    },
                ]
            return None

    demo_tasks.update_processing_ops_failure_s3(
        failed_demo={
            "match_id": 2389331,
            "dem_file_key": "2389331-team-vs-team-m2-inferno.dem",
            "s3_key": "2389331/2389331-team-vs-team-m2-inferno.dem",
        },
        match_id=2389331,
        match_key=12,
        ti=_FakeFailureTI(),
        dag_run=types.SimpleNamespace(conf={}),
    )

    params = captured["parameters"]
    assert "CREATE UNIQUE INDEX IF NOT EXISTS uk_fact_demo_processing_ops_match_demo" not in captured["query"]
    assert "ON CONFLICT (hltv_match_id, dem_file_s3_key)" in captured["query"]
    assert params[6] == "failed"
    assert params[7] == "Parser output incomplete - missing JSON files"
    assert params[8] == "/tmp/map2"


def test_slice12_update_processing_ops_failure_s3_writes_per_map_status_for_partial_failure(monkeypatch):
    captured_params = []

    class _FakeHook:
        def get_first(self, query, parameters=None):
            raise AssertionError("status update should use deterministic upsert without pre-read")

        def run(self, query, parameters=None):
            if parameters is not None:
                captured_params.append(parameters)

    monkeypatch.setattr(postgres_helper_module, "get_postgres_hook", lambda: _FakeHook())
    monkeypatch.setattr(demo_tasks, "get_postgres_hook", lambda: _FakeHook())
    tasks_demo_module = sys.modules.get("tasks.demo_processing_tasks_s3")
    if tasks_demo_module is not None:
        monkeypatch.setattr(tasks_demo_module, "get_postgres_hook", lambda: _FakeHook(), raising=False)

    parse_payloads = [
        {
            "success": True,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "local_json_path": "/tmp/map1",
        },
        {
            "success": False,
            "dem_file_key": "2389331-team-vs-team-m2-inferno.dem",
            "error": "Parser output incomplete - missing JSON files",
            "local_json_path": "/tmp/map2",
        },
        {
            "success": True,
            "dem_file_key": "2389331-team-vs-team-m3-nuke.dem",
            "local_json_path": "/tmp/map3",
        },
    ]

    class _FakeFailureTI:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "parse_parser_output":
                return parse_payloads
            return None

    failed_demos = [
        {
            "match_id": 2389331,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
        },
        {
            "match_id": 2389331,
            "dem_file_key": "2389331-team-vs-team-m2-inferno.dem",
            "s3_key": "2389331/2389331-team-vs-team-m2-inferno.dem",
        },
        {
            "match_id": 2389331,
            "dem_file_key": "2389331-team-vs-team-m3-nuke.dem",
            "s3_key": "2389331/2389331-team-vs-team-m3-nuke.dem",
        },
    ]

    for failed_demo in failed_demos:
        demo_tasks.update_processing_ops_failure_s3(
            failed_demo=failed_demo,
            match_id=2389331,
            match_key=99,
            ti=_FakeFailureTI(),
            dag_run=types.SimpleNamespace(conf={}),
        )

    assert len(captured_params) == 3

    message_by_dem = {
        params[2]: {"status": params[6], "error": params[7], "parser_output_path": params[8]}
        for params in captured_params
    }

    assert message_by_dem["2389331-team-vs-team-m1-dust2.dem"]["status"] == "failed"
    assert (
        message_by_dem["2389331-team-vs-team-m1-dust2.dem"]["error"]
        == "Match-level load phase failed before final write"
    )
    assert message_by_dem["2389331-team-vs-team-m1-dust2.dem"]["parser_output_path"] == "/tmp/map1"

    assert message_by_dem["2389331-team-vs-team-m2-inferno.dem"]["status"] == "failed"
    assert (
        message_by_dem["2389331-team-vs-team-m2-inferno.dem"]["error"]
        == "Parser output incomplete - missing JSON files"
    )
    assert message_by_dem["2389331-team-vs-team-m2-inferno.dem"]["parser_output_path"] == "/tmp/map2"

    assert message_by_dem["2389331-team-vs-team-m3-nuke.dem"]["status"] == "failed"
    assert (
        message_by_dem["2389331-team-vs-team-m3-nuke.dem"]["error"]
        == "Match-level load phase failed before final write"
    )
    assert message_by_dem["2389331-team-vs-team-m3-nuke.dem"]["parser_output_path"] == "/tmp/map3"


def test_update_processing_ops_success_s3_upserts_by_match_demo_natural_key(monkeypatch):
    captured = {}

    class _FakeHook:
        def get_first(self, query, parameters=None):
            raise AssertionError("status update should use deterministic upsert without pre-read")

        def run(self, query, parameters=None):
            if parameters is None:
                captured["guard_query"] = query
            else:
                captured["query"] = query
                captured["parameters"] = parameters

    fake_hook = _FakeHook()
    monkeypatch.setattr(postgres_helper_module, "get_postgres_hook", lambda: fake_hook)
    monkeypatch.setattr(demo_tasks, "get_postgres_hook", lambda: fake_hook)
    tasks_demo_module = sys.modules.get("tasks.demo_processing_tasks_s3")
    if tasks_demo_module is not None:
        monkeypatch.setattr(tasks_demo_module, "get_postgres_hook", lambda: fake_hook, raising=False)

    demo_tasks.update_processing_ops_success_s3(
        parse_result={
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
            "local_parquet_path": "/tmp/parquet",
        },
        load_results={"kills": 3},
        dag_run=types.SimpleNamespace(conf={}),
    )

    assert "CREATE UNIQUE INDEX IF NOT EXISTS uk_fact_demo_processing_ops_match_demo" in captured["guard_query"]
    assert "ON CONFLICT (hltv_match_id, dem_file_s3_key)" in captured["query"]
    assert "demo_parse_error = NULL" in captured["query"]
    assert "COALESCE(EXCLUDED.match_key, fact_demo_processing_ops.match_key)" in captured["query"]

    params = captured["parameters"]
    assert params[0] == 11
    assert params[1] == 2389331
    assert params[2] == "2389331-team-vs-team-m1-dust2.dem"
    assert params[6] == "success"
    assert params[8] == "/tmp/parquet"


def _patch_ops_hook(monkeypatch, fake_hook):
    monkeypatch.setattr(postgres_helper_module, "get_postgres_hook", lambda: fake_hook)
    monkeypatch.setattr(demo_tasks, "get_postgres_hook", lambda: fake_hook)
    tasks_demo_module = sys.modules.get("tasks.demo_processing_tasks_s3")
    if tasks_demo_module is not None:
        monkeypatch.setattr(tasks_demo_module, "get_postgres_hook", lambda: fake_hook, raising=False)


class _RecordingOpsHook:
    def __init__(self):
        self.ddl_queries = []
        self.insert_query = None
        self.insert_parameters = None

    def get_first(self, query, parameters=None):
        raise AssertionError("status update should use deterministic upsert without pre-read")

    def run(self, query, parameters=None):
        if parameters is None:
            self.ddl_queries.append(query)
        else:
            self.insert_query = query
            self.insert_parameters = parameters


def test_update_processing_ops_success_s3_records_parser_identity(monkeypatch):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    demo_tasks.update_processing_ops_success_s3(
        parse_result={
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
            "local_parquet_path": "/tmp/parquet",
            "parser_version": "v1.1.0",
            "parser_commit": "abc123def",
        },
        load_results={"kills": 3},
        dag_run=types.SimpleNamespace(conf={}),
    )

    query = hook.insert_query
    assert "parser_version, parser_commit" in query
    assert "COALESCE(NULLIF(EXCLUDED.parser_version, 'unknown'), fact_demo_processing_ops.parser_version)" in query
    assert "COALESCE(NULLIF(EXCLUDED.parser_commit, 'unknown'), fact_demo_processing_ops.parser_commit)" in query
    params = hook.insert_parameters
    assert params[13] == "v1.1.0"
    assert params[14] == "abc123def"

    alter_statements = [q for q in hook.ddl_queries if "ALTER TABLE" in q]
    assert alter_statements, "parser identity column ensure must run alongside the upsert"
    assert "ADD COLUMN IF NOT EXISTS parser_version" in alter_statements[0]
    assert "ADD COLUMN IF NOT EXISTS parser_commit" in alter_statements[0]


def test_update_processing_ops_success_s3_unresolved_identity_writes_unknown_sentinel(monkeypatch):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    demo_tasks.update_processing_ops_success_s3(
        parse_result={
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
            "local_parquet_path": "/tmp/parquet",
        },
        load_results={"kills": 3},
        dag_run=types.SimpleNamespace(conf={}),
    )

    # New rows must never insert NULL identity: unresolved -> 'unknown' sentinel.
    params = hook.insert_parameters
    assert params[13] == demo_tasks.PARSER_IDENTITY_UNKNOWN == "unknown"
    assert params[14] == demo_tasks.PARSER_IDENTITY_UNKNOWN
    # DO UPDATE treats the sentinel like absent: NULLIF turns incoming 'unknown'
    # into NULL so COALESCE keeps any previously recorded real version.
    assert "COALESCE(NULLIF(EXCLUDED.parser_version, 'unknown'), fact_demo_processing_ops.parser_version)" in hook.insert_query
    assert "COALESCE(NULLIF(EXCLUDED.parser_commit, 'unknown'), fact_demo_processing_ops.parser_commit)" in hook.insert_query


def test_update_processing_ops_success_s3_writes_parse_start_and_completion_timestamps(monkeypatch):
    """created_at=demo_parsed_at must be the upstream parse start/completion pair.

    Two DISTINCT, correctly-ordered timestamps -- not two datetime.now() calls
    microseconds apart inside one upsert (the run-health duration root cause).
    """
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    parse_started_at = datetime(2026, 8, 10, 10, 0, 0)
    parse_completed_at = datetime(2026, 8, 10, 10, 0, 10)

    demo_tasks.update_processing_ops_success_s3(
        parse_result={
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
            "local_parquet_path": "/tmp/parquet",
            "parse_started_at": parse_started_at.isoformat(),
            "parse_completed_at": parse_completed_at.isoformat(),
        },
        load_results={"kills": 3},
        dag_run=types.SimpleNamespace(conf={}),
    )

    params = hook.insert_parameters
    assert params[7] == parse_completed_at  # demo_parsed_at
    assert params[11] == parse_started_at  # created_at
    assert params[7] - params[11] == timedelta(seconds=10)
    assert params[7] > params[11]


def test_update_processing_ops_success_s3_conflict_refreshes_parse_start_on_reparse(monkeypatch):
    """On conflict the start timestamp must refresh too, so durations reflect
    the latest parse rather than the first insert (created_at kept the original
    value)."""
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    demo_tasks.update_processing_ops_success_s3(
        parse_result={
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
            "local_parquet_path": "/tmp/parquet",
            "parse_started_at": "2026-08-10T10:00:00",
            "parse_completed_at": "2026-08-10T10:00:10",
        },
        dag_run=types.SimpleNamespace(conf={}),
    )

    assert "created_at = EXCLUDED.created_at" in hook.insert_query
    assert "demo_parsed_at = EXCLUDED.demo_parsed_at" in hook.insert_query


def test_update_processing_ops_success_s3_falls_back_to_now_without_timing_info(monkeypatch):
    """Old callers without parse timing must keep the legacy now() behavior --
    never NULL/garbage timestamps."""
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    before = datetime.now()
    demo_tasks.update_processing_ops_success_s3(
        parse_result={
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
            "local_parquet_path": "/tmp/parquet",
        },
        dag_run=types.SimpleNamespace(conf={}),
    )
    after = datetime.now()

    params = hook.insert_parameters
    assert params[7] is not None  # demo_parsed_at
    assert params[11] is not None  # created_at
    assert before - timedelta(seconds=5) <= params[7] <= after + timedelta(seconds=5)
    assert before - timedelta(seconds=5) <= params[11] <= after + timedelta(seconds=5)


def test_update_processing_ops_success_s3_ignores_unparseable_timing_info(monkeypatch):
    """Garbage upstream timing must never be written -- fall back to now()."""
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    before = datetime.now()
    demo_tasks.update_processing_ops_success_s3(
        parse_result={
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
            "local_parquet_path": "/tmp/parquet",
            "parse_started_at": "not-a-timestamp",
            "parse_completed_at": "",
        },
        dag_run=types.SimpleNamespace(conf={}),
    )
    after = datetime.now()

    params = hook.insert_parameters
    assert before - timedelta(seconds=5) <= params[7] <= after + timedelta(seconds=5)
    assert before - timedelta(seconds=5) <= params[11] <= after + timedelta(seconds=5)


def test_update_processing_ops_failure_s3_records_parser_identity_from_parse_payload(monkeypatch):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    class _FakeFailureTI:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "parse_parser_output":
                return {
                    "success": False,
                    "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
                    "error": "Parser output incomplete - missing Parquet files",
                    "local_parquet_path": "/tmp/map1",
                    "parser_version": "v1.1.0",
                    "parser_commit": "abc123def",
                }
            return None

    demo_tasks.update_processing_ops_failure_s3(
        failed_demo={
            "match_id": 2389331,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
        },
        match_id=2389331,
        match_key=11,
        ti=_FakeFailureTI(),
        dag_run=types.SimpleNamespace(conf={}),
    )

    params = hook.insert_parameters
    assert params[6] == "failed"
    assert params[13] == "v1.1.0"
    assert params[14] == "abc123def"
    assert "parser_version, parser_commit" in hook.insert_query


def test_update_processing_ops_failure_s3_unresolved_identity_writes_unknown_sentinel(monkeypatch):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    class _FakeFailureTI:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "parse_parser_output":
                return {
                    "success": False,
                    "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
                    "error": "Parser output incomplete - missing Parquet files",
                    "local_parquet_path": "/tmp/map1",
                }
            return None

    demo_tasks.update_processing_ops_failure_s3(
        failed_demo={
            "match_id": 2389331,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
        },
        match_id=2389331,
        match_key=11,
        ti=_FakeFailureTI(),
        dag_run=types.SimpleNamespace(conf={}),
    )

    # New rows must never insert NULL identity: unresolved -> 'unknown' sentinel.
    params = hook.insert_parameters
    assert params[6] == "failed"
    assert params[13] == demo_tasks.PARSER_IDENTITY_UNKNOWN == "unknown"
    assert params[14] == demo_tasks.PARSER_IDENTITY_UNKNOWN


def test_ensure_demo_processing_ops_parser_identity_columns_is_idempotent():
    runs = []

    class _FakeHook:
        def run(self, query, parameters=None):
            runs.append(query)

    hook = _FakeHook()
    demo_tasks._ensure_demo_processing_ops_parser_identity_columns(hook)
    demo_tasks._ensure_demo_processing_ops_parser_identity_columns(hook)

    assert len(runs) == 2
    assert runs[0] == runs[1]
    assert "ALTER TABLE hltv_metadata_bronze.fact_demo_processing_ops" in runs[0]
    assert "ADD COLUMN IF NOT EXISTS parser_version" in runs[0]
    assert "ADD COLUMN IF NOT EXISTS parser_commit" in runs[0]


def test_parser_identity_upsert_expression_semantics_both_directions(monkeypatch):
    """Execute the DO UPDATE identity expression (via DuckDB, same NULLIF/
    COALESCE text semantics as Postgres) to prove both directions:
    an incoming 'unknown' never erases a recorded real version, and a real
    incoming version overwrites a recorded 'unknown'."""
    import duckdb

    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)
    demo_tasks.update_processing_ops_success_s3(
        parse_result={
            "match_id": 2389331,
            "match_key": 11,
            "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
            "local_parquet_path": "/tmp/parquet",
        },
        dag_run=types.SimpleNamespace(conf={}),
    )
    query = hook.insert_query
    version_expr = "COALESCE(NULLIF(EXCLUDED.parser_version, 'unknown'), fact_demo_processing_ops.parser_version)"
    commit_expr = "COALESCE(NULLIF(EXCLUDED.parser_commit, 'unknown'), fact_demo_processing_ops.parser_commit)"
    assert version_expr in query and commit_expr in query

    incoming_unknown, recorded_real = "unknown", "v1.1.0"
    incoming_real, recorded_unknown = "v1.1.1", "unknown"
    kept, overwritten = duckdb.sql(
        "SELECT "
        f"COALESCE(NULLIF('{incoming_unknown}', 'unknown'), '{recorded_real}') AS kept, "
        f"COALESCE(NULLIF('{incoming_real}', 'unknown'), '{recorded_unknown}') AS overwritten"
    ).fetchone()
    assert kept == recorded_real, "unknown retry must not erase a recorded version"
    assert overwritten == incoming_real, "a real version must overwrite the unknown sentinel"


def test_parser_identity_sentinel_and_column_type_parity_with_migration():
    """The 'unknown' sentinel and the nullable-add column types are typed in
    three places (runtime ensure SQL, builder DO UPDATE SQL, one-time
    migration script) -- pin them to one value so the surfaces cannot drift."""
    migration_path = (
        REPO_ROOT
        / "migrations"
        / "2026-08-04_fact_demo_processing_ops_parser_identity.sql"
    )
    assert migration_path.is_file(), f"migration script missing: {migration_path}"
    migration_sql = migration_path.read_text(encoding="utf-8")

    assert demo_tasks.PARSER_IDENTITY_UNKNOWN == "unknown"
    for column in ("parser_version", "parser_commit"):
        expected_add = f"ADD COLUMN IF NOT EXISTS {column} text"
        assert expected_add in demo_tasks.DEMO_PROCESSING_OPS_PARSER_IDENTITY_COLUMNS_SQL
        assert expected_add in migration_sql
    assert f"'{demo_tasks.PARSER_IDENTITY_UNKNOWN}'" in migration_sql


def test_update_processing_ops_failure_s3_logs_parser_version(monkeypatch, caplog):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    class _FakeFailureTI:
        def xcom_pull(self, key=None, task_ids=None):
            if task_ids == "parse_parser_output":
                return {
                    "success": False,
                    "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
                    "error": "Parser output incomplete - missing Parquet files",
                    "local_parquet_path": "/tmp/map1",
                    "parser_version": "v1.1.0",
                    "parser_commit": "abc123def",
                }
            return None

    with caplog.at_level(logging.INFO):
        demo_tasks.update_processing_ops_failure_s3(
            failed_demo={
                "match_id": 2389331,
                "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
                "s3_key": "2389331/2389331-team-vs-team-m1-dust2.dem",
            },
            match_id=2389331,
            match_key=11,
            ti=_FakeFailureTI(),
            dag_run=types.SimpleNamespace(conf={}),
        )

    # Failure forensics is exactly where the parser version matters: the
    # completion log must carry it, like the success builder's log does.
    assert "parser_version=v1.1.0" in caplog.text


# ---------------------------------------------------------------------------
# Chain regression: parser identity resolved at parse time must
# survive the normalize contract(s) and land in the exact params both ops
# upsert builders emit. An earlier change tested only the endpoints (payload builders);
# the first real exercise (match 2396236) showed ops rows with
# parser_version='unknown' because _normalize_map_result_contract rebuilt the
# map-result dict with a fixed key set and dropped the identity mid-chain.
# These tests drive the FULL chain: parse-result dict -> summarize ->
# normalize contract -> payload bundle -> ops upsert params.
# ---------------------------------------------------------------------------


def _run_status_update_chain(processed_results, upload_results):
    """Drive the DAG's real summarize->bundle chain around one parse result."""
    match_id = 2389331
    dem_file_key = "2389331-team-vs-team-m1-dust2.dem"
    grouped = demo_batch_context.summarize_match_map_results(
        [{"match_id": match_id, "dem_file_key": dem_file_key, "map_partition": 1}],
        processed_results,
        match_key_mapping={match_id: 11},
    )
    return demo_batch_context.build_status_update_payload_bundle(
        grouped,
        upload_results,
    )


def test_parser_identity_survives_normalize_chain_into_success_ops_params(monkeypatch):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    parse_result = {
        "success": True,
        "match_id": 2389331,
        "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
        "map_partition": 1,
        "local_parquet_dir": "/tmp/parquet",
        "parquet_files": ["/tmp/parquet/kill.parquet"],
        "parser_version": "v1.1.0",
        "parser_commit": "abc123def",
    }
    bundle = _run_status_update_chain(
        [parse_result],
        [
            {
                "match_id": 2389331,
                "match_key": 11,
                "success": True,
                "uploaded_files": ["/tmp/parquet/kill.parquet"],
                "table_metrics": [],
                "failed_tables": [],
            }
        ],
    )

    assert len(bundle["success_payloads"]) == 1
    chained_parse_result = bundle["success_payloads"][0]["parse_result"]
    # Mid-chain probe: the normalize contract must not drop the identity.
    assert chained_parse_result["parser_version"] == "v1.1.0"
    assert chained_parse_result["parser_commit"] == "abc123def"

    demo_tasks.update_processing_ops_success_s3(
        parse_result=chained_parse_result,
        load_results=bundle["success_payloads"][0]["load_results"],
        match_id=bundle["success_payloads"][0]["match_id"],
        match_key=bundle["success_payloads"][0]["match_key"],
        dag_run=types.SimpleNamespace(conf={}),
    )

    params = hook.insert_parameters
    assert params[6] == "success"
    assert params[13] == "v1.1.0"
    assert params[14] == "abc123def"


def test_parser_identity_survives_normalize_chain_into_failure_ops_params(monkeypatch):
    hook = _RecordingOpsHook()
    _patch_ops_hook(monkeypatch, hook)

    # Failure payloads get identity filled by the DAG's _resolve_parser_identity
    # (manifest fields or --version probe) just like success payloads.
    parse_result = {
        "success": False,
        "match_id": 2389331,
        "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
        "map_partition": 1,
        "local_parquet_dir": "/tmp/map1",
        "parquet_files": [],
        "error_message": "Parser command failed with exit code 1",
        "parser_version": "v1.1.0",
        "parser_commit": "abc123def",
    }
    bundle = _run_status_update_chain([parse_result], [])

    assert len(bundle["failure_payloads"]) == 1
    failed_payload = bundle["failure_payloads"][0]
    chained_failed_demo = failed_payload["failed_demo"]
    # Mid-chain probe: the failure side of the normalize contract must not
    # drop the identity either.
    assert chained_failed_demo["parser_version"] == "v1.1.0"
    assert chained_failed_demo["parser_commit"] == "abc123def"

    class _NoParsePayloadTI:
        # parse_parser_output XCom deliberately carries NO identity so the ops
        # params can only get it from the chain-carried failed_demo.
        def xcom_pull(self, key=None, task_ids=None):
            return None

    demo_tasks.update_processing_ops_failure_s3(
        failed_demo=chained_failed_demo,
        match_id=failed_payload["match_id"],
        match_key=failed_payload["match_key"],
        ti=_NoParsePayloadTI(),
        dag_run=types.SimpleNamespace(conf={}),
    )

    params = hook.insert_parameters
    assert params[6] == "failed"
    assert params[13] == "v1.1.0"
    assert params[14] == "abc123def"


def test_parser_identity_survives_forced_failure_branch_of_normalize_contract():
    # Twin branch inside the same contract: a "successful" parse result with
    # missing parquet artifacts is flipped to failure by
    # _normalize_map_result_contract itself; identity must survive that flip.
    parse_result = {
        "success": True,
        "match_id": 2389331,
        "dem_file_key": "2389331-team-vs-team-m1-dust2.dem",
        "map_partition": 1,
        "local_parquet_dir": "",
        "parquet_files": [],
        "parser_version": "v1.1.0",
        "parser_commit": "abc123def",
    }
    bundle = _run_status_update_chain([parse_result], [])

    assert len(bundle["failure_payloads"]) == 1
    chained_failed_demo = bundle["failure_payloads"][0]["failed_demo"]
    assert chained_failed_demo["success"] is False
    assert chained_failed_demo["error_message"] == "Processed map output missing parquet artifacts"
    assert chained_failed_demo["parser_version"] == "v1.1.0"
    assert chained_failed_demo["parser_commit"] == "abc123def"


def _aws_variables(monkeypatch, values):
    class _Variables:
        @staticmethod
        def get(key, default_var=None):
            return values.get(key, default_var)

    class _Hook:
        def __init__(self, **_kwargs):
            pass

        def get_credentials(self):
            return types.SimpleNamespace(access_key=None, secret_key=None, token=None)

    monkeypatch.setattr(demo_tasks, "Variable", _Variables)
    monkeypatch.setattr(demo_tasks, "S3Hook", _Hook)


def test_storage_config_takes_the_bucket_from_the_s3_base_url_variable(monkeypatch):
    _aws_variables(monkeypatch, {"s3_base_url": "s3://configured-lake/"})

    assert demo_tasks._get_cloud_storage_config()["bucket_name"] == "configured-lake"


@pytest.mark.parametrize("values", [{}, {"s3_base_url": " "}])
def test_storage_config_without_s3_base_url_fails_naming_the_variable(monkeypatch, values):
    _aws_variables(monkeypatch, values)

    with pytest.raises(ValueError, match="s3_base_url"):
        demo_tasks._get_cloud_storage_config()


def _record_ops_upserts(monkeypatch):
    """Stub every database read and write of the four ops-status tasks; return the upsert params."""
    written = []

    class _Hook:
        def run(self, _query, parameters=None):
            written.append(parameters)

    hook = _Hook()
    helper = types.ModuleType("tasks.shared.postgres_helper")
    helper.get_postgres_hook = lambda: hook
    monkeypatch.setitem(sys.modules, "tasks.shared.postgres_helper", helper)
    monkeypatch.setattr(demo_tasks, "_resolve_postgres_hook", lambda _caller: hook)
    monkeypatch.setattr(demo_tasks, "_ensure_demo_processing_ops_parser_identity_columns", lambda _h: None)
    monkeypatch.setattr(demo_tasks, "assert_local_bronze_writes_enabled", lambda _table: None)
    for module in (demo_tasks, databricks_tasks):
        monkeypatch.setattr(module, "_ensure_demo_processing_ops_natural_key_guard", lambda _h: None)
        monkeypatch.setattr(module, "_extract_map_info_from_filename", lambda *_a, **_k: {})
        monkeypatch.setattr(module, "_load_maps_played_for_match", lambda _match_id: None)
    return written


class _OpsTaskInstance:
    def xcom_pull(self, key=None, task_ids=None):
        return {"dem_file_key": "a.dem", "s3_key": "7/a.dem"}.get(key)


_DEMO = {"match_id": 7, "match_key": 70, "dem_file_key": "a.dem", "s3_key": "7/a.dem"}
_OPS_TASKS = {
    "success_s3": lambda: demo_tasks.update_processing_ops_success_s3(
        match_id=7, match_key=70, parse_result=dict(_DEMO), load_results={}
    ),
    "failure_s3": lambda: demo_tasks.update_processing_ops_failure_s3(failed_demo=dict(_DEMO)),
    "success_databricks": lambda: databricks_tasks.update_processing_ops_success(
        7, 70, parse_result={}, load_results={}, ti=_OpsTaskInstance()
    ),
    "failure_databricks": lambda: databricks_tasks.update_processing_ops_failure(7, 70, ti=_OpsTaskInstance()),
}


@pytest.mark.parametrize("task_name", sorted(_OPS_TASKS))
def test_ops_status_records_the_demo_in_the_configured_bucket(monkeypatch, task_name):
    written = _record_ops_upserts(monkeypatch)
    monkeypatch.setenv("S3_BUCKET_DEMOS", "configured-demos")

    _OPS_TASKS[task_name]()

    assert written[0][3] == "s3://configured-demos/7/a.dem"


@pytest.mark.parametrize("task_name", sorted(_OPS_TASKS))
def test_ops_status_without_a_demo_bucket_fails_naming_the_variable(monkeypatch, task_name):
    written = _record_ops_upserts(monkeypatch)
    monkeypatch.delenv("S3_BUCKET_DEMOS", raising=False)

    with pytest.raises(ValueError, match="S3_BUCKET_DEMOS"):
        _OPS_TASKS[task_name]()
    assert written == []
