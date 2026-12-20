"""Expired Delta log cleanup stays out of writer commits and runs on its own.

Expectations come from the Delta log rules: a log file is expired when it is older than
``delta.logRetentionDuration`` and below the newest checkpoint. A writer commit must leave them,
and the cleanup must delete exactly them. Local Delta tables stand in for the lake.
"""

from __future__ import annotations

import os
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from cs_platform_common.lake_access import (
    cleanup_delta_logs,
    cleanup_expired_logs,
    delta_log_cleanup,
    list_delta_table_uris,
    maintenance_storage_options,
    writer_post_commit_properties,
)
from cs_platform_common.redaction import RedactedOptions

LAKE_ENVIRONMENT = {
    "OVH_S3_ENDPOINT_URL": "https://lake.invalid",
    "OVH_S3_ACCESS_KEY_ID": "test-access-key",
    "OVH_S3_SECRET_ACCESS_KEY": "test-secret-key",
    "OVH_S3_BUCKET": "test-bucket",
    "OVH_S3_REGION": "test-region",
}


def _rows(value: int) -> Any:
    """One-row data from ``arro3``, which deltalake itself depends on."""
    arro3 = pytest.importorskip("arro3.core")
    return arro3.Table.from_pydict({"v": arro3.Array([value], type=arro3.DataType.int64())})


def _commits(table: Path) -> list[str]:
    return sorted(path.name for path in (table / "_delta_log").glob("*.json"))


def _commit_names(*versions: int) -> list[str]:
    return [f"{version:020d}.json" for version in versions]


def _table_with_expired_logs(path: Path) -> str:
    """Versions 0..3 and a checkpoint at 3, every log file an hour old, retention one second."""
    deltalake = pytest.importorskip("deltalake")
    uri = str(path)
    deltalake.write_deltalake(
        uri, _rows(1), configuration={"delta.logRetentionDuration": "interval 1 second"}
    )
    for _ in range(3):
        deltalake.write_deltalake(uri, _rows(1), mode="append")
    deltalake.DeltaTable(uri).create_checkpoint()
    past = time.time() - 3600
    for log_file in (path / "_delta_log").iterdir():
        os.utime(log_file, (past, past))
    return uri


def _append(uri: str, **kwargs: Any) -> None:
    deltalake = pytest.importorskip("deltalake")
    deltalake.write_deltalake(uri, _rows(2), mode="append", **kwargs)


def test_a_commit_with_delta_rs_defaults_deletes_the_expired_files(tmp_path: Path):
    """The premise of the tests below: this table does have files a plain commit deletes."""
    uri = _table_with_expired_logs(tmp_path / "table")

    _append(uri)

    assert _commits(tmp_path / "table") == _commit_names(3, 4)


def test_a_writer_commit_leaves_the_expired_files(tmp_path: Path):
    uri = _table_with_expired_logs(tmp_path / "table")

    _append(uri, post_commithook_properties=writer_post_commit_properties())

    assert _commits(tmp_path / "table") == _commit_names(0, 1, 2, 3, 4)


def test_the_cleanup_deletes_the_files_below_the_checkpoint_and_keeps_the_rest(tmp_path: Path):
    uri = _table_with_expired_logs(tmp_path / "table")
    _append(uri, post_commithook_properties=writer_post_commit_properties())

    result = cleanup_expired_logs(uri, None)

    assert result == {"status": "cleaned", "attempts": 1, "error": None}
    assert _commits(tmp_path / "table") == _commit_names(3, 4)


def test_a_directory_without_a_table_is_reported_at_once(tmp_path: Path):
    pytest.importorskip("deltalake")

    result = cleanup_expired_logs(str(tmp_path), None)

    assert (result["status"], result["attempts"]) == ("no_table", 1)


@pytest.mark.parametrize(
    ("failures", "expected"),
    [
        (2, {"status": "cleaned", "attempts": 3, "error": None}),
        (99, {"status": "failed", "attempts": 5, "error": "operation timed out"}),
    ],
)
def test_the_cleanup_repeats_a_bounded_number_of_times_and_never_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failures: int, expected: dict[str, Any]
):
    deltalake = pytest.importorskip("deltalake")
    uri = _table_with_expired_logs(tmp_path / "table")
    calls: list[int] = []

    def slow_store(self: Any) -> None:
        calls.append(1)
        if len(calls) <= failures:
            raise OSError("operation timed out")

    monkeypatch.setattr(deltalake.DeltaTable, "cleanup_metadata", slow_store)

    assert cleanup_expired_logs(uri, None) == expected
    assert len(calls) == expected["attempts"]


def test_maintenance_options_add_the_request_timeout_and_stay_redacted():
    options = RedactedOptions(
        {"AWS_SECRET_ACCESS_KEY": "test-secret-key"}, secret_keys={"AWS_SECRET_ACCESS_KEY"}
    )

    extended = maintenance_storage_options(options)

    assert dict(extended) == {"AWS_SECRET_ACCESS_KEY": "test-secret-key", "timeout": "300s"}
    assert "test-secret-key" not in repr(extended)
    assert "timeout" not in options


class _FakeS3:
    """``list_objects_v2`` with a delimiter over a fixed set of keys."""

    def __init__(self, *keys: str) -> None:
        self.keys = keys

    def get_paginator(self, _operation: str) -> _FakeS3:
        return self

    def paginate(self, *, Bucket: str, Prefix: str, Delimiter: str) -> Iterator[dict[str, Any]]:  # noqa: N803
        children = {
            Prefix + key.removeprefix(Prefix).split(Delimiter)[0] + Delimiter
            for key in self.keys
            if key.startswith(Prefix) and Delimiter in key.removeprefix(Prefix)
        }
        yield {"CommonPrefixes": [{"Prefix": child} for child in sorted(children)]}


LAKE_KEYS = (
    "bronze/kill/_delta_log/00000000000000000000.json",
    "bronze/round/_delta_log/00000000000000000000.json",
    "bronze/staging/part-0.parquet",
    "silver/rounds/_delta_log/00000000000000000000.json",
)


@pytest.mark.parametrize(
    ("root", "tables"),
    [
        ("s3://lake/bronze", ["s3://lake/bronze/kill", "s3://lake/bronze/round"]),
        ("s3://lake/bronze/", ["s3://lake/bronze/kill", "s3://lake/bronze/round"]),
        ("s3://lake/bronze/kill", ["s3://lake/bronze/kill"]),
        ("s3://lake/gold", []),
    ],
)
def test_tables_at_or_under_a_root_are_listed(root: str, tables: list[str]):
    assert list_delta_table_uris(_FakeS3(*LAKE_KEYS), root) == tables


def test_a_root_that_is_not_s3_is_refused():
    with pytest.raises(ValueError, match="s3://"):
        list_delta_table_uris(_FakeS3(), "lake/bronze")


@pytest.fixture
def command(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The command over two fake tables, one of which fails; returns the cleaned table URIs."""
    boto3 = pytest.importorskip("boto3")
    for name, value in LAKE_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(boto3, "client", lambda *_args, **_kwargs: _FakeS3(*LAKE_KEYS))
    cleaned: list[str] = []

    def cleanup(table_uri: str, _options: Any) -> delta_log_cleanup.LogCleanupResult:
        cleaned.append(table_uri)
        if table_uri.endswith("kill"):
            return {"status": "failed", "attempts": 5, "error": "operation timed out"}
        return {"status": "cleaned", "attempts": 1, "error": None}

    monkeypatch.setattr(cleanup_delta_logs, "cleanup_expired_logs", cleanup)
    return cleaned


def test_the_command_goes_on_after_a_failed_table_and_exits_nonzero(command: list[str]):
    assert cleanup_delta_logs.main(["s3://lake/bronze", "s3://lake/silver"]) == 1
    assert command == [
        "s3://lake/bronze/kill",
        "s3://lake/bronze/round",
        "s3://lake/silver/rounds",
    ]


def test_the_command_succeeds_when_every_table_is_cleaned(command: list[str]):
    assert cleanup_delta_logs.main(["s3://lake/silver"]) == 0


def test_the_command_fails_for_a_root_without_a_table(command: list[str]):
    assert cleanup_delta_logs.main(["s3://lake/gold"]) == 1
    assert command == []


def test_listing_deletes_nothing(command: list[str], capsys: pytest.CaptureFixture[str]):
    assert cleanup_delta_logs.main(["--list", "s3://lake/silver"]) == 0
    assert capsys.readouterr().out.split() == ["s3://lake/silver/rounds"]
    assert command == []
