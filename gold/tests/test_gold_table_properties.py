"""gold_v2 table properties: ``delta.checkpointInterval = 10`` on new tables and the command for old ones.

Requirements (the gold window speed-up, "Gold table checkpoints"):
- a table ``write_gold_delta`` creates carries ``delta.checkpointInterval = 10``;
- a table that already exists keeps the properties it has when ``write_gold_delta`` writes to it;
- the maintenance command sets the property on existing tables and is a dry run unless ``--apply``;
- the command is idempotent (a second run commits nothing) and changes no other table property.

The tables live under pytest's ``tmp_path``: delta-rs treats a local path like the object store.
"""

from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

GOLD_DIR = Path(__file__).resolve().parent.parent
if str(GOLD_DIR) not in sys.path:
    sys.path.insert(0, str(GOLD_DIR))

from gold_pipeline.delta_writer import write_gold_delta  # noqa: E402
from gold_pipeline.table_properties import (  # noqa: E402
    main as properties_main,
    set_checkpoint_interval,
    set_checkpoint_interval_on_tables,
)

PROPERTY = "delta.checkpointInterval"
OTHER_PROPERTIES = {
    "delta.logRetentionDuration": "interval 720 hours",
    "delta.deletedFileRetentionDuration": "interval 168 hours",
}
DAY = dt.date(2026, 1, 1)


def _rows(day: dt.date, n: int = 3) -> pa.Table:
    return pa.table(
        {
            "match_date": pa.array([day] * n, pa.date32()),
            "v": pa.array(range(n), pa.int64()),
        }
    )


def _predicate(day: dt.date) -> str:
    return f"match_date >= DATE '{day}' AND match_date <= DATE '{day}'"


def _gold_write(path: Path, day: dt.date = DAY) -> None:
    write_gold_delta(
        _rows(day),
        str(path),
        _predicate(day),
        storage_options={},
        lock_dir=str(path.parent),
        model_name=path.name,
    )


def _legacy_table(path: Path, configuration: dict[str, str] | None = None) -> Path:
    """A table as the gold writer made it before the property existed."""
    write_deltalake(
        str(path),
        _rows(DAY),
        partition_by=["match_date"],
        configuration=configuration,
    )
    return path


def _configuration(path: Path) -> dict[str, str]:
    return dict(DeltaTable(str(path)).metadata().configuration)


def _version(path: Path) -> int:
    return DeltaTable(str(path)).version()


def _checkpoint_files(path: Path) -> list[Path]:
    return sorted((path / "_delta_log").glob("*.checkpoint.parquet"))


# --- new tables ------------------------------------------------------------------------------


def test_write_gold_delta_creates_the_table_with_checkpoint_interval_10(tmp_path):
    path = tmp_path / "fact_new"
    _gold_write(path)

    assert _configuration(path)[PROPERTY] == "10"


def test_new_table_checkpoints_within_twelve_commits_and_a_default_table_does_not(tmp_path):
    gold = tmp_path / "fact_new"
    default = _legacy_table(tmp_path / "fact_default")
    for i in range(12):
        day = dt.date(2026, 1, 1) + dt.timedelta(days=i)
        _gold_write(gold, day)
        write_deltalake(
            str(default),
            _rows(day),
            mode="overwrite",
            predicate=_predicate(day),
            partition_by=["match_date"],
        )

    assert _checkpoint_files(gold), "10 commits is the interval: a checkpoint exists after 12"
    assert not _checkpoint_files(default), "the delta-rs default interval is 100"


def test_write_gold_delta_leaves_an_existing_tables_properties_alone(tmp_path):
    without = _legacy_table(tmp_path / "fact_without")
    with_other = _legacy_table(tmp_path / "fact_other", configuration=OTHER_PROPERTIES)
    before = _configuration(without), _configuration(with_other)

    _gold_write(without)
    _gold_write(with_other)

    assert (_configuration(without), _configuration(with_other)) == before
    assert PROPERTY not in _configuration(without)


# --- the command on existing tables ----------------------------------------------------------


def test_command_sets_the_property_on_an_existing_table(tmp_path):
    path = _legacy_table(tmp_path / "fact_old")

    result = set_checkpoint_interval(str(path), {}, apply=True)

    assert (result.outcome, result.before, result.after) == ("set", None, "10")
    assert _configuration(path)[PROPERTY] == "10"


def test_command_is_idempotent_and_commits_nothing_the_second_time(tmp_path):
    path = _legacy_table(tmp_path / "fact_old")
    set_checkpoint_interval(str(path), {}, apply=True)
    version_after_first = _version(path)

    second = set_checkpoint_interval(str(path), {}, apply=True)

    assert second.outcome == "ok"
    assert _version(path) == version_after_first
    assert _configuration(path)[PROPERTY] == "10"


def test_command_replaces_another_interval_value(tmp_path):
    path = _legacy_table(tmp_path / "fact_old", configuration={PROPERTY: "100"})

    result = set_checkpoint_interval(str(path), {}, apply=True)

    assert (result.outcome, result.before, result.after) == ("set", "100", "10")


def test_command_changes_no_other_table_property_nor_the_data(tmp_path):
    path = _legacy_table(tmp_path / "fact_old", configuration=OTHER_PROPERTIES)
    rows_before = DeltaTable(str(path)).to_pyarrow_table().sort_by("v")
    schema_before = DeltaTable(str(path)).schema().to_arrow()

    set_checkpoint_interval(str(path), {}, apply=True)

    assert _configuration(path) == {**OTHER_PROPERTIES, PROPERTY: "10"}
    table = DeltaTable(str(path))
    assert table.to_pyarrow_table().sort_by("v") == rows_before
    assert table.schema().to_arrow() == schema_before


def test_dry_run_reports_and_commits_nothing(tmp_path):
    path = _legacy_table(tmp_path / "fact_old")
    version = _version(path)

    result = set_checkpoint_interval(str(path), {}, apply=False)

    assert (result.outcome, result.before) == ("would set", None)
    assert _version(path) == version
    assert PROPERTY not in _configuration(path)


def test_an_unreadable_table_fails_without_stopping_the_others(tmp_path):
    good = _legacy_table(tmp_path / "fact_old")
    missing = tmp_path / "not_a_table"

    results = set_checkpoint_interval_on_tables([str(missing), str(good)], {}, apply=True)

    assert [r.outcome for r in results] == ["FAILED", "set"]
    assert results[0].error
    assert _configuration(good)[PROPERTY] == "10"


# --- the command line ------------------------------------------------------------------------


def test_cli_is_a_dry_run_unless_apply_is_given(tmp_path, capsys):
    path = _legacy_table(tmp_path / "fact_old")

    code = properties_main(["--path", str(path)], storage_options={})

    out = capsys.readouterr().out
    assert code == 0
    assert "would set" in out and str(path) in out
    assert "Dry run: no table was changed" in out and "--apply" in out
    assert PROPERTY not in _configuration(path)


def test_cli_apply_sets_every_named_table_and_a_rerun_reports_ok(tmp_path, capsys):
    first = _legacy_table(tmp_path / "fact_a")
    second = _legacy_table(tmp_path / "fact_b", configuration={PROPERTY: "100"})
    argv = ["--path", str(first), "--path", str(second), "--apply"]

    assert properties_main(argv, storage_options={}) == 0
    assert _configuration(first)[PROPERTY] == _configuration(second)[PROPERTY] == "10"
    assert "2 set" in capsys.readouterr().out.splitlines()[-1]

    versions = _version(first), _version(second)
    assert properties_main(argv, storage_options={}) == 0
    assert (_version(first), _version(second)) == versions
    assert "2 already at 10" in capsys.readouterr().out.splitlines()[-1]


def test_cli_reports_when_no_gold_v2_table_is_found(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("OVH_S3_BUCKET", "scratch-bucket")
    monkeypatch.delenv("GOLD_V2_PREFIX", raising=False)

    code = properties_main(
        [], storage_options={}, list_tables=lambda: []
    )

    assert code == 1
    assert "no gold_v2 table found" in capsys.readouterr().out


def test_cli_table_name_resolves_inside_the_gold_v2_prefix(monkeypatch):
    from gold_pipeline.table_properties import resolve_targets

    # A table name resolves its bucket through the lake contract, which wants every variable.
    for name, value in {
        "OVH_S3_ENDPOINT_URL": "https://s3.example.com",
        "OVH_S3_ACCESS_KEY_ID": "FAKE-ACCESS-KEY-FOR-TEST-ONLY",
        "OVH_S3_SECRET_ACCESS_KEY": "FAKE-SECRET-KEY-FOR-TEST-ONLY",
        "OVH_S3_BUCKET": "scratch-bucket",
        "OVH_S3_REGION": "test-region",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("GOLD_V2_BUCKET", raising=False)
    monkeypatch.setenv("GOLD_V2_PREFIX", "scratch/gold_v2")

    assert resolve_targets(["fact_clutch"], []) == ["s3://scratch-bucket/scratch/gold_v2/fact_clutch"]
    assert resolve_targets([], [], list_tables=lambda: ["fact_a", "fact_b"]) == [
        "s3://scratch-bucket/scratch/gold_v2/fact_a",
        "s3://scratch-bucket/scratch/gold_v2/fact_b",
    ]


def test_cli_rejects_a_table_name_that_is_not_an_identifier(monkeypatch):
    from gold_pipeline.table_properties import resolve_targets

    monkeypatch.setenv("OVH_S3_BUCKET", "scratch-bucket")

    with pytest.raises(ValueError):
        resolve_targets(["../other/fact"], [])
