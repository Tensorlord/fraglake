"""Delta snapshot identity: the highest commit file of every table's ``_delta_log``."""

from __future__ import annotations

from pathlib import Path

import pytest

from cs_platform_common.lake_access import DeltaLogMissingError, delta_log_versions

duckdb = pytest.importorskip("duckdb")

BEHIND = ["00000000000000000000.json", "00000000000000000009.json"]
OTHER_FILES = [
    "00000000000000000010.checkpoint.parquet",
    "00000000000000000012.crc",
    "_last_checkpoint",
]


def _delta_logs(root: Path, files_by_table: dict[str, list[str]]) -> None:
    for table, names in files_by_table.items():
        log = root / table / "_delta_log"
        log.mkdir(parents=True)
        for name in names:
            (log / name).write_text("{}", encoding="utf-8")


def test_the_highest_commit_of_every_table_is_its_version(tmp_path: Path) -> None:
    _delta_logs(
        tmp_path,
        {
            "a": [*BEHIND, *OTHER_FILES],
            "b": [*BEHIND, "00000000000000000010.json", *OTHER_FILES],
            "c": ["00000000000000000123.json"],
        },
    )

    versions = delta_log_versions(duckdb.connect(), tmp_path.as_posix(), ("a", "b", "c"))

    assert versions == {"a": "9", "b": "10", "c": "123"}
    assert list(versions) == ["a", "b", "c"]


def test_commit_numbers_compare_as_numbers_not_as_names(tmp_path: Path) -> None:
    _delta_logs(tmp_path, {"a": ["00000000000000000002.json", "00000000000000000011.json"]})

    assert delta_log_versions(duckdb.connect(), tmp_path.as_posix(), ("a",)) == {"a": "11"}


def test_a_table_without_commit_files_names_the_table_and_the_root(tmp_path: Path) -> None:
    _delta_logs(tmp_path, {"a": ["00000000000000000003.json"], "b": ["_last_checkpoint"]})

    with pytest.raises(DeltaLogMissingError) as raised:
        delta_log_versions(duckdb.connect(), tmp_path.as_posix(), ("a", "b"))

    assert raised.value.table == "b"
    assert raised.value.root == tmp_path.as_posix()


def test_a_table_without_a_log_directory_is_missing_too(tmp_path: Path) -> None:
    with pytest.raises(DeltaLogMissingError) as raised:
        delta_log_versions(duckdb.connect(), tmp_path.as_posix(), ("absent",))

    assert raised.value.table == "absent"


def test_no_tables_need_no_listing() -> None:
    assert delta_log_versions(object(), "s3://bucket/prefix", ()) == {}


def test_a_quote_in_the_root_stays_inside_the_listing_pattern(tmp_path: Path) -> None:
    root = tmp_path / "it's"
    _delta_logs(root, {"a": ["00000000000000000004.json"]})

    assert delta_log_versions(duckdb.connect(), root.as_posix(), ("a",)) == {"a": "4"}
