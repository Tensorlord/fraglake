import hashlib
import json
import sys
from pathlib import Path

import pytest
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "dags"))

from dags.tasks import parser_payload_contract as contract


CONTRACT_KEYS = {
    "success",
    "match_id",
    "dem_file_key",
    "map_partition",
    "local_parquet_dir",
    "local_parquet_path",
    "parquet_files",
    "error_message",
}


def _map_partition_from_group_key(_map_group_key: str) -> int:
    return 7


def _write_parquet(path: Path, values: list[int] | None = None) -> None:
    values = values if values is not None else [1, 2]
    table = pa.table({"value": pa.array(values, type=pa.int64())})
    pq.write_table(table, path)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_manifest(
    staging_dir: Path,
    *,
    files: list[str],
    success: bool = True,
    output_format: str = "parquet",
    row_counts: dict[str, int] | None = None,
    checksums: dict[str, str] | None = None,
) -> Path:
    manifest = {
        "version": "1.0.0",
        "commit": "abc123",
        "build_date": "2026-05-22T00:00:00Z",
        "schema_version": "bronze-v1",
        "match_id": "2389642",
        "output_format": output_format,
        "feature_flags": {"game_flow_events": False},
        "success": success,
        "files": [
            {
                "path": name,
                "row_count": (row_counts or {}).get(name),
                "sha256": (checksums or {}).get(name),
            }
            for name in files
        ],
        "row_counts": row_counts or {},
        "checksums": checksums or {},
        "started_at": "2026-05-22T00:00:00Z",
        "ended_at": "2026-05-22T00:00:01Z",
    }
    manifest_path = staging_dir / contract.PARSER_MANIFEST_FILENAME
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return manifest_path


def test_build_main_parser_failure_payload_contract_keys_and_context_passthrough():
    payload = contract.build_main_parser_failure_payload(
        {
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "local_parquet_path": "  /tmp/map_1  ",
            "s3_key": "2389642/faze-vs-3dmax-m1-inferno.dem",
            "demo_local_path": "/tmp/faze-vs-3dmax-m1-inferno.dem",
        },
        "parser failed",
    )

    assert payload["success"] is False
    assert payload["match_id"] == 2389642
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert payload["local_parquet_dir"] == "/tmp/map_1"
    assert payload["local_parquet_path"] == "/tmp/map_1"
    assert payload["parquet_files"] == []
    assert payload["error_message"] == "parser failed"
    assert payload["resolved_match_date"] is None
    assert payload["s3_key"] == "2389642/faze-vs-3dmax-m1-inferno.dem"
    assert payload["demo_local_path"] == "/tmp/faze-vs-3dmax-m1-inferno.dem"
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_main_parser_output_payload_success_uses_parser_manifest(tmp_path: Path):
    staging_dir = tmp_path / "map_manifest"
    staging_dir.mkdir(parents=True, exist_ok=True)
    kill_path = staging_dir / "kill_events.parquet"
    round_path = staging_dir / "round_events.parquet"
    _write_parquet(kill_path, [1, 2, 3])
    pq.write_table(pa.table({"winner_team": pa.array([3], type=pa.int32())}), round_path)
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    manifest_path = _write_manifest(
        staging_dir,
        files=["kill_events.parquet", "round_events.parquet"],
        row_counts={"kill_events.parquet": 3, "round_events.parquet": 1},
        checksums={
            "kill_events.parquet": _sha256(kill_path),
            "round_events.parquet": _sha256(round_path),
        },
    )

    payload = contract.evaluate_main_parser_output_payload(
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

    assert payload["success"] is True
    assert payload["parser_manifest_used"] is True
    assert payload["parser_manifest_path"] == str(manifest_path)
    assert payload["parser_schema_version"] == "bronze-v1"
    assert payload["parser_version"] == "1.0.0"
    assert payload["parser_commit"] == "abc123"
    assert payload["parquet_files"] == [
        str(kill_path),
        str(round_path),
    ]
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_main_parser_output_payload_success_contract_with_normalized_parquet_list(tmp_path: Path):
    staging_dir = tmp_path / "map_1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "z_round_events.parquet").write_bytes(b"PAR1")
    (staging_dir / "a_kill_events.parquet").write_bytes(b"PAR1")
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")

    payload = contract.evaluate_main_parser_output_payload(
        {
            "local_parquet_path": str(staging_dir),
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "s3_key": "2389642/faze-vs-3dmax-m1-inferno.dem",
            "demo_local_path": "/tmp/faze-vs-3dmax-m1-inferno.dem",
        },
        parser_outputs_include_parquet=True,
        required_parquet_files=["a_kill_events.parquet", "z_round_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is True
    assert payload["match_id"] == 2389642
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert payload["local_parquet_dir"] == str(staging_dir)
    assert payload["local_parquet_path"] == str(staging_dir)
    assert payload["parquet_files"] == [
        str(staging_dir / "a_kill_events.parquet"),
        str(staging_dir / "z_round_events.parquet"),
    ]
    assert payload["error_message"] is None
    assert payload["parser_manifest_used"] is False
    assert "rollout fallback" in payload["parser_validation_fallback"]
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_main_parser_output_payload_propagates_match_key_from_parser_context(tmp_path: Path):
    staging_dir = tmp_path / "map_match_key"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")

    payload = contract.evaluate_main_parser_output_payload(
        {
            "local_parquet_path": str(staging_dir),
            "match_id": 2389642,
            "match_key": 987654,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
        },
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is True
    assert payload["match_id"] == 2389642
    assert payload["match_key"] == 987654


def test_evaluate_main_parser_output_payload_parser_exit_code_failure_preserves_dem_and_partition(tmp_path: Path):
    staging_dir = tmp_path / "map_1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "kill_events.parquet").write_bytes(b"PAR1")
    (staging_dir / "_parser_exit_code.txt").write_text("9", encoding="utf-8")

    payload = contract.evaluate_main_parser_output_payload(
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
    assert "exit code 9" in payload["error_message"]
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_main_parser_output_payload_manifest_checksum_mismatch_fails(tmp_path: Path):
    staging_dir = tmp_path / "map_checksum_mismatch"
    staging_dir.mkdir(parents=True, exist_ok=True)
    _write_parquet(staging_dir / "kill_events.parquet", [1])
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    _write_manifest(
        staging_dir,
        files=["kill_events.parquet"],
        row_counts={"kill_events.parquet": 1},
        checksums={"kill_events.parquet": "0" * 64},
    )

    payload = contract.evaluate_main_parser_output_payload(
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
    assert payload["parser_manifest_used"] is True
    assert "checksum mismatches" in payload["error_message"]
    assert "kill_events.parquet" in payload["error_message"]
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_main_parser_output_payload_manifest_row_count_mismatch_fails(tmp_path: Path):
    staging_dir = tmp_path / "map_row_count_mismatch"
    staging_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = staging_dir / "kill_events.parquet"
    _write_parquet(parquet_path, [1, 2])
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    _write_manifest(
        staging_dir,
        files=["kill_events.parquet"],
        row_counts={"kill_events.parquet": 3},
        checksums={"kill_events.parquet": _sha256(parquet_path)},
    )

    payload = contract.evaluate_main_parser_output_payload(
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
    assert payload["parser_manifest_used"] is True
    assert "row-count mismatches" in payload["error_message"]
    assert "expected rows=3, actual rows=2" in payload["error_message"]
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_main_parser_output_payload_manifest_missing_required_file_fails(tmp_path: Path):
    staging_dir = tmp_path / "map_missing_required_manifest"
    staging_dir.mkdir(parents=True, exist_ok=True)
    kill_path = staging_dir / "kill_events.parquet"
    _write_parquet(kill_path, [1])
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    _write_manifest(
        staging_dir,
        files=["kill_events.parquet"],
        row_counts={"kill_events.parquet": 1},
        checksums={"kill_events.parquet": _sha256(kill_path)},
    )

    payload = contract.evaluate_main_parser_output_payload(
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
    assert payload["parser_manifest_used"] is True
    assert "manifest missing configured required Parquet file entries" in payload["error_message"]
    assert "round_events.parquet" in payload["error_message"]
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_main_parser_output_payload_game_flow_events_optional_unless_configured(
    tmp_path: Path,
):
    staging_dir = tmp_path / "map_optional_game_flow"
    staging_dir.mkdir(parents=True, exist_ok=True)
    kill_path = staging_dir / "kill_events.parquet"
    _write_parquet(kill_path, [1])
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    _write_manifest(
        staging_dir,
        files=["kill_events.parquet"],
        row_counts={"kill_events.parquet": 1},
        checksums={"kill_events.parquet": _sha256(kill_path)},
    )
    parser_context = {
        "local_parquet_path": str(staging_dir),
        "match_id": 2389642,
        "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
        "map_partition": 1,
    }

    payload = contract.evaluate_main_parser_output_payload(
        parser_context,
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
    )
    assert payload["success"] is True
    assert payload["parser_manifest_used"] is True

    configured_payload = contract.evaluate_main_parser_output_payload(
        parser_context,
        parser_outputs_include_parquet=True,
        required_parquet_files=["kill_events.parquet", "game_flow_events.parquet"],
        retry_attempts=1,
        sleep_seconds=0,
    )
    assert configured_payload["success"] is False
    assert "game_flow_events.parquet" in configured_payload["error_message"]


def test_evaluate_main_parser_output_payload_missing_required_parquet_failure_lists_missing_files(tmp_path: Path):
    staging_dir = tmp_path / "map_1"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "_parser_exit_code.txt").write_text("0", encoding="utf-8")

    payload = contract.evaluate_main_parser_output_payload(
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
    assert "missing Parquet files" in payload["error_message"]
    assert "['kill_events.parquet', 'round_events.parquet']" in payload["error_message"]
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert CONTRACT_KEYS.issubset(payload.keys())


@pytest.mark.parametrize(
    "local_parquet_path,expected_error",
    [
        ("", "local_parquet_path not found in parser context"),
        ("__MISSING__", "Local staging directory does not exist"),
    ],
)
def test_evaluate_main_parser_output_payload_local_dir_failures(
    tmp_path: Path,
    local_parquet_path: str,
    expected_error: str,
):
    local_path_value = (
        str(tmp_path / "does_not_exist")
        if local_parquet_path == "__MISSING__"
        else local_parquet_path
    )

    payload = contract.evaluate_main_parser_output_payload(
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
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_build_split_parser_failure_payload_derives_dem_key_and_partition_when_missing():
    payload = contract.build_split_parser_failure_payload(
        {
            "match_id": "2389642",
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "run_dir": "/tmp/split_run",
            "s3_keys": ["2389642/faze-vs-3dmax-m1-inferno-p1.dem"],
            "part_dirs": ["/tmp/split_run/part_1"],
        },
        "split parser failed",
        parser_output_format_default="parquet",
        map_partition_from_group_key=_map_partition_from_group_key,
    )

    assert payload["success"] is False
    assert payload["match_id"] == 2389642
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 7
    assert payload["local_parquet_dir"] == "/tmp/split_run"
    assert payload["local_parquet_path"] == "/tmp/split_run"
    assert payload["parquet_files"] == []
    assert payload["error_message"] == "split parser failed"
    assert payload["parser_output_format"] == "parquet"
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_split_parser_output_payload_parse_failures_file_failure_preserves_dem_and_partition(
    tmp_path: Path,
):
    run_dir = tmp_path / "split_run"
    part_1 = run_dir / "part_1"
    failures_file = run_dir / "split_parser_failures.log"
    run_dir.mkdir(parents=True, exist_ok=True)
    part_1.mkdir(parents=True, exist_ok=True)
    failures_file.write_text("part_1\npart_2\n", encoding="utf-8")

    payload = contract.evaluate_split_parser_output_payload(
        {
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "s3_keys": ["2389642/faze-vs-3dmax-m1-inferno-p1.dem"],
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(part_1)],
            "parse_failures_file": str(failures_file),
            "parser_output_format": "parquet",
        },
        parser_output_format_default="parquet",
        required_json_files=[],
        required_parquet_files=["kill_events.parquet"],
        require_json_merge=False,
        detect_missing_artifacts=lambda *_args, **_kwargs: {
            "missing_json_files": [],
            "missing_parquet_files": [],
        },
        list_available_artifacts=lambda _path: {"json": [], "parquet": []},
        map_partition_from_group_key=_map_partition_from_group_key,
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is False
    assert "Split parser failed for 2 part(s)" in payload["error_message"]
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert CONTRACT_KEYS.issubset(payload.keys())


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
    run_dir = tmp_path / "split_run"
    run_dir.mkdir(parents=True, exist_ok=True)
    local_path_value = (
        str(tmp_path / "does_not_exist")
        if local_parquet_path == "__MISSING__"
        else local_parquet_path
    )

    payload = contract.evaluate_split_parser_output_payload(
        {
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "s3_keys": ["2389642/faze-vs-3dmax-m1-inferno-p1.dem"],
            "run_dir": str(run_dir),
            "local_parquet_path": local_path_value,
            "part_dirs": [str(run_dir / "part_1")],
        },
        parser_output_format_default="parquet",
        required_json_files=[],
        required_parquet_files=["kill_events.parquet"],
        require_json_merge=False,
        detect_missing_artifacts=lambda *_args, **_kwargs: {
            "missing_json_files": [],
            "missing_parquet_files": [],
        },
        list_available_artifacts=lambda _path: {"json": [], "parquet": []},
        map_partition_from_group_key=_map_partition_from_group_key,
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is False
    assert expected_error in payload["error_message"]
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_evaluate_split_parser_output_payload_success_contract_has_normalized_parquet_files(tmp_path: Path):
    run_dir = tmp_path / "split_run"
    part_1 = run_dir / "part_1"
    part_2 = run_dir / "part_2"
    run_dir.mkdir(parents=True, exist_ok=True)
    part_1.mkdir(parents=True, exist_ok=True)
    part_2.mkdir(parents=True, exist_ok=True)

    (part_1 / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    (part_2 / "_parser_exit_code.txt").write_text("0", encoding="utf-8")
    (part_1 / "z_round_events.parquet").write_bytes(b"PAR1")
    (part_2 / "a_kill_events.parquet").write_bytes(b"PAR1")

    payload = contract.evaluate_split_parser_output_payload(
        {
            "match_id": 2389642,
            "dem_file_key": "faze-vs-3dmax-m1-inferno.dem",
            "map_partition": 1,
            "map_group_key": "faze-vs-3dmax-m1-inferno",
            "s3_keys": [
                "2389642/faze-vs-3dmax-m1-inferno-p1.dem",
                "2389642/faze-vs-3dmax-m1-inferno-p2.dem",
            ],
            "run_dir": str(run_dir),
            "local_parquet_path": str(run_dir),
            "part_dirs": [str(part_2), str(part_1)],
            "parse_failures_file": str(run_dir / "split_parser_failures.log"),
            "parser_output_format": "parquet",
        },
        parser_output_format_default="parquet",
        required_json_files=[],
        required_parquet_files=["a_kill_events.parquet", "z_round_events.parquet"],
        require_json_merge=False,
        detect_missing_artifacts=lambda *_args, **_kwargs: {
            "missing_json_files": [],
            "missing_parquet_files": [],
        },
        list_available_artifacts=lambda _path: {"json": [], "parquet": []},
        map_partition_from_group_key=_map_partition_from_group_key,
        retry_attempts=1,
        sleep_seconds=0,
    )

    assert payload["success"] is True
    assert payload["match_id"] == 2389642
    assert payload["dem_file_key"] == "faze-vs-3dmax-m1-inferno.dem"
    assert payload["map_partition"] == 1
    assert payload["local_parquet_dir"] == str(run_dir)
    assert payload["local_parquet_path"] == str(run_dir)
    assert payload["parquet_files"] == sorted(
        [
            str((part_1 / "z_round_events.parquet").resolve()),
            str((part_2 / "a_kill_events.parquet").resolve()),
        ]
    )
    assert payload["error_message"] is None
    assert CONTRACT_KEYS.issubset(payload.keys())


def test_parse_parser_version_output_extracts_identity_fields():
    output = (
        "version=v1.1.0\n"
        "commit=abc123def456\n"
        "build_date=2026-08-01T00:00:00Z\n"
        "schema_version=bronze_parser_v1.0\n"
    )

    assert contract.parse_parser_version_output(output) == {
        "parser_version": "v1.1.0",
        "parser_commit": "abc123def456",
    }


def test_parse_parser_version_output_ignores_garbage_blank_and_empty_values():
    output = "\nbanner text without separator\nversion=\ncommit=abc123\n=no-key\n"

    assert contract.parse_parser_version_output(output) == {"parser_commit": "abc123"}


def test_parse_parser_version_output_empty_or_non_string_returns_empty():
    assert contract.parse_parser_version_output("") == {}
    assert contract.parse_parser_version_output(None) == {}
    assert contract.parse_parser_version_output("   \n   ") == {}


def _evaluate_recording(staging_dir: Path, winners: list[int]):
    """A parsed demo whose flash table is empty (0 bytes), with one round row per winner code."""
    pq.write_table(pa.table({"winner_team": pa.array(winners, type=pa.int32())}), staging_dir / "round_events.parquet")
    (staging_dir / "flash_events.parquet").write_bytes(b"")
    files = ["round_events.parquet", "flash_events.parquet"]
    _write_manifest(staging_dir, files=files, row_counts={"round_events.parquet": len(winners), "flash_events.parquet": 0})
    return contract.evaluate_main_parser_output_payload(
        {"local_parquet_path": str(staging_dir), "match_id": 2401328},
        parser_outputs_include_parquet=True,
        required_parquet_files=files,
        sleep_seconds=0,
    )


def test_recording_without_a_finished_round_is_rejected_with_the_reason(tmp_path: Path):
    payload = _evaluate_recording(tmp_path, [0, 0])

    assert payload["success"] is False
    assert payload["error_message"] == "Demo recording is incomplete: no round finished before it ends"


def _evaluate_round_table(staging_dir: Path, content: bytes | None = None, winners: list[int] | None = None):
    """A parsed demo that is only its round table: the given bytes, or one row per winner code."""
    path = staging_dir / "round_events.parquet"
    if winners is None:
        path.write_bytes(content)
    else:
        pq.write_table(pa.table({"winner_team": pa.array(winners, type=pa.int32())}), path)
    _write_manifest(staging_dir, files=[path.name], row_counts={path.name: len(winners or [0])})
    return contract.evaluate_main_parser_output_payload(
        {"local_parquet_path": str(staging_dir), "match_id": 2401328},
        parser_outputs_include_parquet=True,
        required_parquet_files=[path.name],
        sleep_seconds=0,
    )


@pytest.mark.parametrize("winners", [[3, 0], [0, 2]])
def test_recording_with_one_finished_round_of_either_side_is_accepted(tmp_path: Path, winners):
    assert _evaluate_round_table(tmp_path, winners=winners)["success"] is True


def test_empty_round_table_is_rejected_as_an_incomplete_recording(tmp_path: Path):
    payload = _evaluate_round_table(tmp_path, content=b"")

    assert payload["success"] is False
    assert payload["error_message"] == "Demo recording is incomplete: no round finished before it ends"


def test_damaged_round_table_is_a_failure_that_names_the_file(tmp_path: Path):
    payload = _evaluate_round_table(tmp_path, content=b"PAR1 truncated")

    assert payload["success"] is False
    assert "round_events.parquet" in payload["error_message"]
    assert "incomplete" not in payload["error_message"]
