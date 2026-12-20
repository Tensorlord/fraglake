import sys
import types
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


airflow_module = types.ModuleType("airflow")
airflow_decorators = types.ModuleType("airflow.decorators")
airflow_decorators.task = lambda f=None, **_: f if f is not None else (lambda fn: fn)
airflow_operators = types.ModuleType("airflow.operators")
airflow_operators_python = types.ModuleType("airflow.operators.python")
airflow_operators_python.get_current_context = lambda: {}

airflow_module.decorators = airflow_decorators
airflow_module.operators = airflow_operators
airflow_operators.python = airflow_operators_python

sys.modules.setdefault("airflow", airflow_module)
sys.modules.setdefault("airflow.decorators", airflow_decorators)
sys.modules.setdefault("airflow.operators", airflow_operators)
sys.modules.setdefault("airflow.operators.python", airflow_operators_python)

from dags.tasks import bronze_v2_maintenance_tasks as maintenance_tasks


@pytest.fixture(autouse=True)
def _bronze_bucket(monkeypatch):
    monkeypatch.setenv("S3_BUCKET_BRONZE", "test-bronze")


@pytest.mark.parametrize("value", [None, "", "  "])
def test_build_runtime_config_fails_naming_the_missing_bronze_bucket(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("S3_BUCKET_BRONZE")
    else:
        monkeypatch.setenv("S3_BUCKET_BRONZE", value)

    with pytest.raises(ValueError, match="S3_BUCKET_BRONZE"):
        maintenance_tasks._build_runtime_config(conf={}, params={})


def test_build_runtime_config_defaults(monkeypatch):
    monkeypatch.delenv("BRONZE_V2_MAINTENANCE_TABLES", raising=False)
    monkeypatch.delenv("BRONZE_V2_MAINTENANCE_RETENTION_HOURS", raising=False)
    monkeypatch.delenv("BRONZE_V2_MAINTENANCE_MIN_RETENTION_HOURS", raising=False)
    monkeypatch.delenv("S3_BRONZE_PREFIX", raising=False)

    config = maintenance_tasks._build_runtime_config(conf={}, params={})

    assert config["tables"] == [
        "player_states",
        "team_states",
        "economy_events",
        "weapon_fire_events",
    ]
    assert config["retention_hours"] == 168
    assert config["min_retention_hours"] == 24
    assert config["table_uris"] == [
        "s3://test-bronze/bronze_v2/player_states",
        "s3://test-bronze/bronze_v2/team_states",
        "s3://test-bronze/bronze_v2/economy_events",
        "s3://test-bronze/bronze_v2/weapon_fire_events",
    ]


def test_build_runtime_config_enforces_retention_guard(monkeypatch):
    monkeypatch.setenv("BRONZE_V2_MAINTENANCE_RETENTION_HOURS", "6")
    monkeypatch.setenv("BRONZE_V2_MAINTENANCE_MIN_RETENTION_HOURS", "24")

    with pytest.raises(ValueError, match="Retention guard violated"):
        maintenance_tasks._build_runtime_config(conf={}, params={})


def test_execute_maintenance_plan_dry_run_reports_preview(monkeypatch):
    config = maintenance_tasks._build_runtime_config(
        conf={
            "dry_run": True,
            "tables": ["player_states"],
            "partition_preview_limit": 5,
        },
        params={},
    )

    class _FakeClient:
        pass

    def _fake_collect(*args, **kwargs):
        return {
            "object_count": 25,
            "total_bytes": 4096,
            "delta_log_count": 7,
            "partition_preview": [
                "match_date=2026-03-14/match_id=2389331/map_partition=1",
                "match_date=2026-03-14/match_id=2389331/map_partition=2",
            ],
            "latest_object_modified": "2026-03-15T01:00:00+00:00",
            "latest_delta_log_modified": "2026-03-15T00:50:00+00:00",
        }

    monkeypatch.setattr(maintenance_tasks, "_create_s3_client", lambda: _FakeClient())
    monkeypatch.setattr(maintenance_tasks, "_build_storage_options", lambda: {})
    monkeypatch.setattr(maintenance_tasks, "_collect_table_storage_snapshot", _fake_collect)
    monkeypatch.setattr(
        maintenance_tasks,
        "_open_delta_table",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("dry-run should not open DeltaTable")),
    )

    report = maintenance_tasks._execute_maintenance_plan(config)

    assert report["summary"]["table_count"] == 1
    assert report["summary"]["failed"] == 0
    assert report["tables"][0]["status"] == "dry_run"
    assert report["log_cleanup"] == {}
    assert report["tables"][0]["before"]["delta_log_count"] == 7
    assert report["tables"][0]["before"]["partition_preview"][0].startswith("match_date=2026-03-14")


def test_execute_maintenance_plan_runs_compaction_and_vacuum(monkeypatch):
    config = maintenance_tasks._build_runtime_config(
        conf={
            "dry_run": False,
            "skip_if_recent_writes": False,
            "tables": ["player_states"],
        },
        params={},
    )

    class _FakeOptimize:
        @staticmethod
        def compact(**_kwargs):
            return {"files_compacted": 3}

    calls = []
    cleaned = {"player_states": {"status": "cleaned", "attempts": 1, "error": None}}

    class _FakeDeltaTable:
        optimize = _FakeOptimize()

        @staticmethod
        def version():
            return 42

        @staticmethod
        def vacuum(**_kwargs):
            calls.append("vacuum")
            return ["part-000.parquet"]

    class _FakeClient:
        pass

    snapshots = [
        {
            "object_count": 100,
            "total_bytes": 10000,
            "delta_log_count": 10,
            "partition_preview": ["match_date=2026-03-14/match_id=2389331/map_partition=1"],
            "latest_object_modified": "2026-03-15T00:00:00+00:00",
            "latest_delta_log_modified": "2026-03-15T00:00:00+00:00",
        },
        {
            "object_count": 80,
            "total_bytes": 7000,
            "delta_log_count": 12,
            "partition_preview": ["match_date=2026-03-14/match_id=2389331/map_partition=1"],
            "latest_object_modified": "2026-03-15T00:10:00+00:00",
            "latest_delta_log_modified": "2026-03-15T00:10:00+00:00",
        },
    ]

    def _fake_collect(*_args, **_kwargs):
        return snapshots.pop(0)

    monkeypatch.setattr(maintenance_tasks, "_create_s3_client", lambda: _FakeClient())
    monkeypatch.setattr(maintenance_tasks, "_build_storage_options", lambda: {})
    monkeypatch.setattr(maintenance_tasks, "_collect_table_storage_snapshot", _fake_collect)
    monkeypatch.setattr(maintenance_tasks, "_open_delta_table", lambda *_args, **_kwargs: _FakeDeltaTable())
    monkeypatch.setattr(
        maintenance_tasks, "_cleanup_bronze_logs", lambda *_args: calls.append("log_cleanup") or cleaned
    )

    report = maintenance_tasks._execute_maintenance_plan(config)
    table_report = report["tables"][0]

    # The log cleanup runs before the commits of compaction and vacuum.
    assert calls == ["log_cleanup", "vacuum"]
    assert report["log_cleanup"] == cleaned

    assert table_report["status"] == "success"
    assert table_report["compaction"]["status"] == "executed"
    assert table_report["vacuum"]["status"] == "executed"
    assert table_report["before"]["object_count"] == 100
    assert table_report["after"]["object_count"] == 80
    assert table_report["before"]["delta_log_count"] == 10
    assert table_report["after"]["delta_log_count"] == 12


def test_bronze_log_cleanup_covers_every_table_and_reports_a_failure(monkeypatch):
    """Cleanup is not limited to the compaction scope, and a failed table is a report entry."""
    listed = []
    results = {
        "s3://test-bronze/bronze/kill": {"status": "failed", "attempts": 5, "error": "timed out"},
        "s3://test-bronze/bronze/round": {"status": "cleaned", "attempts": 2, "error": None},
    }
    monkeypatch.setattr(
        maintenance_tasks,
        "list_delta_table_uris",
        lambda _client, root: listed.append(root) or sorted(results),
    )
    monkeypatch.setattr(maintenance_tasks, "cleanup_expired_logs", lambda uri, _options: results[uri])

    report = maintenance_tasks._cleanup_bronze_logs(
        {"output_bucket": "test-bronze", "bronze_prefix": "bronze", "tables": ["player_states"]},
        {},
        object(),
    )

    assert listed == ["s3://test-bronze/bronze"]
    assert report == {
        "kill": results["s3://test-bronze/bronze/kill"],
        "round": results["s3://test-bronze/bronze/round"],
    }
