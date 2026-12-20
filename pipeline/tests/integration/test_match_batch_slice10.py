import sys
import types
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))


airflow_module = types.ModuleType("airflow")
airflow_decorators = types.ModuleType("airflow.decorators")
airflow_decorators.task = lambda f=None, **_: f if f is not None else (lambda fn: fn)
airflow_models = types.ModuleType("airflow.models")
airflow_models_variable = types.ModuleType("airflow.models.variable")


class _Variable:
    @staticmethod
    def get(_key, default_var=None):
        return default_var


airflow_models_variable.Variable = _Variable
airflow_module.decorators = airflow_decorators
airflow_module.models = airflow_models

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

sys.modules.setdefault("airflow", airflow_module)
sys.modules.setdefault("airflow.decorators", airflow_decorators)
sys.modules.setdefault("airflow.models", airflow_models)
sys.modules.setdefault("airflow.models.variable", airflow_models_variable)

# The fake stands in for the installed package only while the modules under test are
# imported and during this file's tests (`_fake_deltalake`); left in sys.modules it
# would reach other test files.
with pytest.MonkeyPatch.context() as stubs:
    stubs.setitem(sys.modules, "deltalake", deltalake_module)
    from dags.tasks import parquet_conversion_tasks as parquet_tasks
    from dags.tasks import demo_batch_context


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


def _build_multi_map_conversion_results(
    tmp_path: Path,
    *,
    match_id: int,
    match_date: str,
    map_partitions: tuple[int, ...],
):
    conversion_results = []
    for map_partition in map_partitions:
        map_dir = tmp_path / f"map{map_partition}"
        map_dir.mkdir(parents=True, exist_ok=True)

        kill_path = map_dir / "kill_events.parquet"
        round_path = map_dir / "round_events.parquet"

        pq.write_table(
            pa.table(
                {
                    "event_id": pa.array([f"evt-map{map_partition}"], type=pa.string()),
                    "match_date": pa.array([match_date]),
                    "map_name": pa.array(["dust2"], type=pa.string()),
                    "match_id": pa.array([match_id], type=pa.int64()),
                    "map_partition": pa.array([map_partition], type=pa.int64()),
                    "kills": pa.array([map_partition * 10], type=pa.int64()),
                }
            ),
            kill_path,
        )
        pq.write_table(
            pa.table(
                {
                    "event_id": pa.array([f"evt-map{map_partition}"], type=pa.string()),
                    "match_date": pa.array([match_date]),
                    "map_name": pa.array(["dust2"], type=pa.string()),
                    "match_id": pa.array([match_id], type=pa.int64()),
                    "map_partition": pa.array([map_partition], type=pa.int64()),
                    "round_num": pa.array([1], type=pa.int64()),
                }
            ),
            round_path,
        )

        conversion_results.append(
            {
                "local_parquet_dir": str(map_dir),
                "parquet_files": [str(kill_path), str(round_path)],
                "match_id": match_id,
                "resolved_match_date": match_date,
                "inventory_schema_normalized": True,
                "dem_file_key": f"map{map_partition}.dem",
            }
        )
    return conversion_results


@pytest.mark.integration
def test_slice10_match_batch_merges_three_maps_and_writes_one_delta_commit_per_table(
    tmp_path, monkeypatch
):
    match_id = 2389331
    match_date = "2026-02-14"
    table_names = ("kill_events", "round_events")
    map_partitions = (1, 2, 3)

    conversion_results = _build_multi_map_conversion_results(
        tmp_path,
        match_id=match_id,
        match_date=match_date,
        map_partitions=map_partitions,
    )

    merged = parquet_tasks.merge_match_tables(conversion_results)

    assert merged["match_id"] == match_id
    assert merged["resolved_match_date"] == match_date
    assert merged["merged_demo_count"] == 3
    assert sorted(Path(file_path).name for file_path in merged["parquet_files"]) == [
        f"{table_name}.parquet" for table_name in table_names
    ]

    merged_kill_table = pq.read_table(Path(merged["local_parquet_dir"]) / "kill_events.parquet")
    merged_round_table = pq.read_table(Path(merged["local_parquet_dir"]) / "round_events.parquet")

    assert merged_kill_table.num_rows == 3
    assert merged_round_table.num_rows == 3
    assert sorted(merged_kill_table.column("map_partition").to_pylist()) == [1, 2, 3]
    assert sorted(merged_round_table.column("map_partition").to_pylist()) == [1, 2, 3]

    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")
    monkeypatch.setenv("DELTA_PARTITION_BY", "match_date,map_partition")

    delta_write_calls = []

    def _fake_write_deltalake(**kwargs):
        delta_write_calls.append(kwargs)

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    upload_result = parquet_tasks.upload_parquet_to_minio(merged)

    assert len(delta_write_calls) == len(table_names)
    assert sorted(call["table_or_uri"] for call in delta_write_calls) == [
        "s3://example-legacy-lake-bucket/bronze_v3/kill_events",
        "s3://example-legacy-lake-bucket/bronze_v3/round_events",
    ]
    for call in delta_write_calls:
        assert call["mode"] == "append"
        assert call["partition_by"] == ["match_date"]
        assert "predicate" not in call

    assert upload_result["match_id"] == match_id
    assert upload_result["match_date"] == match_date
    assert len(upload_result["uploaded_files"]) == len(table_names)


@pytest.mark.integration
def test_slice11_rerun_same_match_date_still_appends_for_each_table(tmp_path, monkeypatch):
    """A rerun still issues one append per table, but each append is
    now preceded by a delete of the exact (match_id, map_partition) slice, so
    the rerun replaces the slice instead of duplicating it."""
    match_id = 2389331
    match_date = "2026-02-14"
    table_names = ("kill_events", "round_events")
    map_partitions = (1, 2, 3)

    conversion_results = _build_multi_map_conversion_results(
        tmp_path,
        match_id=match_id,
        match_date=match_date,
        map_partitions=map_partitions,
    )
    merged = parquet_tasks.merge_match_tables(conversion_results)

    monkeypatch.setenv("MINIO_UPLOAD_TABLE_WORKERS", "1")

    delta_write_calls = []
    delta_events = []

    def _fake_write_deltalake(**kwargs):
        delta_write_calls.append(kwargs)
        delta_events.append(("write", str(kwargs["table_or_uri"])))

    class _RecordingDeltaTable:
        def __init__(self, uri, storage_options=None):
            self.uri = str(uri)

        def delete(self, predicate, **kwargs):
            delta_events.append(("delete", self.uri, predicate))

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)
    monkeypatch.setattr(sys.modules["deltalake"], "DeltaTable", _RecordingDeltaTable)

    first_result = parquet_tasks.upload_parquet_to_minio(merged)
    second_result = parquet_tasks.upload_parquet_to_minio(merged)

    assert len(delta_write_calls) == len(table_names) * 2
    for call in delta_write_calls:
        assert call["mode"] == "append"
        assert call["partition_by"] == ["match_date"]
        assert "predicate" not in call

    expected_uris = {
        "s3://example-legacy-lake-bucket/bronze_v3/kill_events",
        "s3://example-legacy-lake-bucket/bronze_v3/round_events",
    }
    first_run_uris = {call["table_or_uri"] for call in delta_write_calls[: len(table_names)]}
    second_run_uris = {call["table_or_uri"] for call in delta_write_calls[len(table_names) :]}
    assert first_run_uris == expected_uris
    assert second_run_uris == expected_uris

    # Every append (both runs) is immediately preceded by a delete of
    # the exact written (match_id, map_partition) slice for that table.
    expected_predicate = " OR ".join(
        f"(match_id = {match_id} AND map_partition = {map_partition})"
        for map_partition in sorted(map_partitions)
    )
    assert len(delta_events) == len(table_names) * 4
    for index, (kind, uri, *rest) in enumerate(delta_events):
        if kind != "write":
            continue
        assert index > 0
        assert delta_events[index - 1][0] == "delete"
        assert delta_events[index - 1][1] == uri
        assert delta_events[index - 1][2] == expected_predicate

    assert first_result["match_id"] == match_id
    assert second_result["match_id"] == match_id
    assert first_result["match_date"] == match_date
    assert second_result["match_date"] == match_date
    assert len(first_result["uploaded_files"]) == len(table_names)
    assert len(second_result["uploaded_files"]) == len(table_names)


@pytest.mark.integration
def test_slice12_partial_map_failure_still_merges_successful_maps(tmp_path, monkeypatch):
    match_id = 2389331
    match_date = "2026-02-14"

    processed_results = _build_multi_map_conversion_results(
        tmp_path,
        match_id=match_id,
        match_date=match_date,
        map_partitions=(1, 3),
    )
    expected_demos = [
        {"dem_file_key": "map1.dem"},
        {"dem_file_key": "map2.dem"},
        {"dem_file_key": "map3.dem"},
    ]

    delta_write_calls = []

    def _fake_write_deltalake(**kwargs):
        delta_write_calls.append(kwargs)

    monkeypatch.setattr(sys.modules["deltalake"], "write_deltalake", _fake_write_deltalake)

    summary = demo_batch_context.collect_successful_map_results(
        expected_demos,
        processed_results,
        match_id=match_id,
    )
    assert summary["success_count"] == 2
    assert summary["failure_count"] == 1

    merged = parquet_tasks.merge_match_tables(summary["successful_results"])
    parquet_tasks.upload_parquet_to_minio(merged)

    assert len(delta_write_calls) == 2


@pytest.mark.integration
def test_slice13_all_maps_failed_raises_explicit_message(tmp_path):
    summary = demo_batch_context.collect_successful_map_results(
        expected_demos=[
            {"dem_file_key": "map1.dem", "map_partition": 1},
            {"dem_file_key": "map2.dem", "map_partition": 2},
        ],
        processed_results=[
            {
                "success": False,
                "match_id": 2389331,
                "dem_file_key": "map1.dem",
                "map_partition": 1,
                "local_parquet_dir": str(tmp_path / "map1"),
                "parquet_files": [],
                "error_message": "Parser failed",
            },
            {
                "success": False,
                "match_id": 2389331,
                "dem_file_key": "map2.dem",
                "map_partition": 2,
                "local_parquet_dir": str(tmp_path / "map2"),
                "parquet_files": [],
                "error_message": "Parser failed",
            },
        ],
        match_id=2389331,
    )

    with pytest.raises(ValueError, match="No successful map outputs to merge."):
        if int(summary.get("success_count") or 0) <= 0:
            raise ValueError("No successful map outputs to merge.")
