import hashlib
import json
import sys
import types
from datetime import datetime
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
# NOTE: this module is stubbed unconditionally (module scope, no teardown) and
# therefore stays resident in sys.modules for the rest of the pytest session.
# It must expose the FULL airflow.exceptions surface other test files rely on
# (not just what this file itself needs) -- an incomplete stub here silently
# wins the collection-order race against other files' sys.modules.setdefault()
# stub installers and breaks their `from airflow.exceptions import
# AirflowFailException` at test-run time.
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
# imported; left in sys.modules it would reach other test files.
with pytest.MonkeyPatch.context() as stubs:
    stubs.setitem(sys.modules, "deltalake", deltalake_module)
    from dags.tasks import demo_processing_tasks_s3 as demo_tasks
    from dags.tasks import parser_payload_contract as contract


class _FakePostgresHook:
    def __init__(self, match_metadata: dict):
        self.match_metadata = match_metadata
        self.queries: list[tuple[str, tuple | None]] = []

    def get_pandas_df(self, query, parameters=None):
        self.queries.append((query, parameters))
        if "hltv_metadata_bronze.dim_matches" in query:
            return pd.DataFrame([self.match_metadata])
        raise AssertionError(f"Unexpected Postgres query: {query}")


def _write_parquet(path: Path, values: list[int] | None = None) -> None:
    values = values if values is not None else [1, 2]
    table = pa.table(
        {
            "round_num": pa.array(values, type=pa.int64()),
            "damage": pa.array([value * 10 for value in values], type=pa.int64()),
        }
    )
    pq.write_table(table, path)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_manifest(staging_dir: Path, files: list[Path]) -> Path:
    manifest = {
        "version": "1.0.0",
        "commit": "abc123",
        "build_date": "2026-05-22T00:00:00Z",
        "schema_version": "bronze-v1",
        "match_id": "2389331",
        "output_format": "parquet",
        "feature_flags": {"game_flow_events": False},
        "success": True,
        "files": [
            {
                "path": path.name,
                "row_count": pq.ParquetFile(path).metadata.num_rows,
                "sha256": _sha256(path),
            }
            for path in files
        ],
        "row_counts": {
            path.name: pq.ParquetFile(path).metadata.num_rows
            for path in files
        },
        "checksums": {path.name: _sha256(path) for path in files},
    }
    manifest_path = staging_dir / contract.PARSER_MANIFEST_FILENAME
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return manifest_path


def _parser_context(staging_dir: Path) -> dict:
    return {
        "local_parquet_path": str(staging_dir),
        "match_id": 2389331,
        "match_key": 9001,
        "dem_file_key": "2389331-fable-vs-vanguard-m2-inferno.dem",
        "map_partition": 2,
        "s3_key": "demos/2389331-fable-vs-vanguard-m2-inferno.dem",
        "demo_local_path": str(staging_dir / "input.dem"),
    }


def test_parser_manifest_payload_hands_off_to_postgres_enrichment_without_json(
    tmp_path,
    monkeypatch,
):
    staging_dir = tmp_path / "parser_native_parquet"
    staging_dir.mkdir()
    parquet_path = staging_dir / "damage_events.parquet"
    _write_parquet(parquet_path, [1, 2])
    manifest_path = _write_manifest(staging_dir, [parquet_path])

    parser_payload = contract.evaluate_main_parser_output_payload(
        _parser_context(staging_dir),
        parser_outputs_include_parquet=True,
        required_parquet_files=["damage_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert parser_payload["success"] is True
    assert parser_payload["parser_manifest_used"] is True
    assert parser_payload["parser_manifest_path"] == str(manifest_path)
    assert parser_payload["parser_output_format"] == "parquet"
    assert "local_json_path" not in parser_payload

    hook = _FakePostgresHook(
        {
            "match_key": 9001,
            "hltv_match_id": 2389331,
            "match_date_key": 20260520,
            "match_datetime": "2026-05-21T19:30:00Z",
            "event_key": 77,
            "event_name": "IEM Dallas",
            "team1_key": 10,
            "team2_key": 20,
            "team1_name": "Fable",
            "team2_name": "Vanguard",
            "team1_hltv_id": 6667,
            "team2_hltv_id": 9100006,
            "maps_played": None,
        }
    )
    monkeypatch.setattr(demo_tasks, "_resolve_postgres_hook", lambda _caller: hook)
    monkeypatch.setattr(demo_tasks, "_run_identity_resolution_for_map", lambda **_kwargs: None)
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", lambda: {})

    enriched_payload = demo_tasks.enrich_and_clean_parquet_with_postgres(
        parser_payload,
        logical_date=datetime(2026, 5, 22, 12, 0, 0),
    )

    output_path = Path(enriched_payload["parquet_files"][0])
    output_df = pd.read_parquet(output_path)

    assert enriched_payload["success"] is True
    assert enriched_payload["parser_manifest_used"] is True
    assert enriched_payload["parser_schema_version"] == "bronze-v1"
    assert enriched_payload["parser_output_format"] == "parquet"
    assert enriched_payload["resolved_match_date"] == "2026-05-21"
    assert output_df["match_id"].tolist() == [2389331, 2389331]
    assert output_df["match_key"].tolist() == [9001, 9001]
    assert output_df["match_date_key"].tolist() == [20260520, 20260520]
    assert output_df["event_name"].tolist() == ["IEM Dallas", "IEM Dallas"]
    assert output_df["team1_name"].tolist() == ["Fable", "Fable"]
    assert output_df["team2_name"].tolist() == ["Vanguard", "Vanguard"]
    assert output_df["map_partition"].tolist() == [2, 2]
    assert output_df["map_name"].tolist() == ["inferno", "inferno"]
    assert hook.queries and hook.queries[0][1] == (2389331,)


def test_manifest_failure_payload_stops_before_postgres_enrichment(tmp_path, monkeypatch):
    staging_dir = tmp_path / "parser_native_parquet_failure"
    staging_dir.mkdir()
    parquet_path = staging_dir / "damage_events.parquet"
    _write_parquet(parquet_path, [1])
    _write_manifest(staging_dir, [parquet_path])

    parser_payload = contract.evaluate_main_parser_output_payload(
        _parser_context(staging_dir),
        parser_outputs_include_parquet=True,
        required_parquet_files=["damage_events.parquet", "round_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert parser_payload["success"] is False
    assert parser_payload["parser_manifest_used"] is True
    assert "round_events.parquet" in parser_payload["error_message"]

    def _unexpected_postgres(*_args, **_kwargs):
        raise AssertionError("Postgres should not be queried for parser failure payloads")

    monkeypatch.setattr(demo_tasks, "_resolve_postgres_hook", _unexpected_postgres)
    monkeypatch.setattr(demo_tasks, "_load_player_lookup", _unexpected_postgres)

    enriched_payload = demo_tasks.enrich_and_clean_parquet_with_postgres(parser_payload)

    assert enriched_payload["success"] is False
    assert enriched_payload["parquet_files"] == []
    assert enriched_payload["parser_manifest_used"] is True
    assert "round_events.parquet" in enriched_payload["error_message"]
    assert enriched_payload["local_parquet_dir"] == str(staging_dir)
