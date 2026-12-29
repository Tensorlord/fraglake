"""Unit tests for the code-level guards in
silver/maintenance/silver_delta_maintenance.py -- retention floor,
full=True enforcement, in-flight-rebuild detection, the standing
live-config-vs-manifest check, the
pre-commit vacuum/compaction guards (M3),
and the negative control proving that an in-flight guard pass does
NOT block a writer that starts immediately after.
All fast and infra-free: the S3 client is faked, and both the config-drift
check and the pre-commit guards run against fake DeltaTable-like objects
rather than a live one. The AC1 test uses a real throwaway Delta
table in a pytest-managed tmp_path directory with a fake S3 client that
reports the _delta_log file mtimes -- no MinIO, no real silver table.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

import silver.maintenance.compact_silver_zstd as compaction_tool
import silver.maintenance.delta_ops as delta_ops
import silver.maintenance.set_silver_table_properties as properties_tool
import silver.maintenance.silver_delta_maintenance as sdm
import silver.maintenance.vacuum_silver_orphans as orphans_tool
from silver.maintenance.silver_delta_maintenance import (
    RETENTION_FLOOR_HOURS,
    PreCommitGuardError,
    RebuildInFlightError,
    RetentionGuardError,
    assert_live_configuration_matches_manifest,
    assert_no_rebuild_in_flight,
    assert_retention_guard,
    retention_hours_from_manifest,
    run_compaction_stage,
    run_vacuum_stage,
)
from silver.pipeline.delta_table_properties import load_properties
from silver.pipeline.unfinished_windows import UNFINISHED_DATES_TABLE, UnfinishedWindow


def test_retention_hours_from_manifest_matches_hard_floor():
    """AC1/AC2: the manifest value and the code-level floor must not
    silently drift apart. n2: assert the invariant (manifest == code-level
    floor), not a hardcoded cardinality -- the manifest-vs-code equality
    alone carries the meaning; a trailing `== 168` literal would just be a
    maintenance tax that has to be edited in lockstep with any future
    floor change instead of being a real signal."""
    assert retention_hours_from_manifest() == RETENTION_FLOOR_HOURS


@pytest.mark.parametrize(
    "retention_hours,full",
    [(0, True), (1, True), (167, True), (168, False), (0, False)],
)
def test_assert_retention_guard_blocks_below_floor_or_lite_mode(retention_hours, full):
    with pytest.raises(RetentionGuardError):
        assert_retention_guard(retention_hours, full)


def test_assert_retention_guard_allows_floor_and_above_with_full_true():
    assert_retention_guard(168, True)  # must not raise
    assert_retention_guard(720, True)  # must not raise


class _FakeS3:
    """Minimal boto3-paginator-shaped fake returning fixed LastModified
    times per table's _delta_log/ prefix."""

    def __init__(self, commit_times: dict[str, datetime | None]):
        self._commit_times = commit_times

    def get_paginator(self, _name):
        return self

    def paginate(self, Bucket, Prefix):  # noqa: N803 - matches boto3's signature casing
        for table, when in self._commit_times.items():
            if f"silver/{table}/_delta_log/" == Prefix:
                if when is None:
                    yield {"Contents": []}
                else:
                    yield {"Contents": [{"Key": Prefix + "00001.json", "LastModified": when}]}
                return
        yield {"Contents": []}


class _FakeConfig:
    bucket = "example-legacy-lake-bucket"


def test_assert_no_rebuild_in_flight_passes_for_stale_commits():
    now = datetime.now(timezone.utc)
    stale = now - timedelta(hours=2)
    s3 = _FakeS3({"player_states": stale})
    result = assert_no_rebuild_in_flight(s3, _FakeConfig(), ["player_states"], quiet_minutes=30)
    assert result["player_states"] == stale.isoformat()


def test_assert_no_rebuild_in_flight_blocks_recent_commit():
    now = datetime.now(timezone.utc)
    fresh = now - timedelta(minutes=5)
    s3 = _FakeS3({"player_states": fresh})
    with pytest.raises(RebuildInFlightError, match="player_states"):
        assert_no_rebuild_in_flight(s3, _FakeConfig(), ["player_states"], quiet_minutes=30)


def test_assert_no_rebuild_in_flight_checks_every_table_not_just_the_first():
    """Regression guard against a partial/short-circuit implementation:
    a fresh commit on the SECOND table must still trip the guard."""
    now = datetime.now(timezone.utc)
    stale = now - timedelta(hours=2)
    fresh = now - timedelta(minutes=1)
    s3 = _FakeS3({"team_states": stale, "player_states": fresh})
    with pytest.raises(RebuildInFlightError, match="player_states"):
        assert_no_rebuild_in_flight(
            s3, _FakeConfig(), ["team_states", "player_states"], quiet_minutes=30
        )


def test_assert_no_rebuild_in_flight_none_commit_time_is_treated_as_safe():
    s3 = _FakeS3({"dq_rejected_maps": None})
    result = assert_no_rebuild_in_flight(s3, _FakeConfig(), ["dq_rejected_maps"], quiet_minutes=30)
    assert result["dq_rejected_maps"] is None


def test_assert_no_rebuild_in_flight_rejects_quiet_minutes_below_hard_floor():
    """m5: `--quiet-minutes 0` must not be able to disable AC4's in-flight
    guard. The floor is enforced in code (MIN_QUIET_MINUTES), before any S3
    call -- so a caller cannot reach the comparison at all with a window
    small enough to be meaningless. Previously asserted only in a docstring."""
    s3 = _FakeS3({"player_states": datetime.now(timezone.utc)})
    for quiet_minutes in (0, 1, sdm.MIN_QUIET_MINUTES - 1):
        with pytest.raises(sdm.QuietPeriodGuardError, match="MIN_QUIET_MINUTES"):
            assert_no_rebuild_in_flight(
                s3, _FakeConfig(), ["player_states"], quiet_minutes=quiet_minutes
            )


def test_quiet_minutes_override_forbidden_on_ovh_allowed_on_minio():
    """m5/AC11: on OVH, AWS_S3_ALLOW_UNSAFE_RENAME is set with no lock client,
    which makes assert_no_rebuild_in_flight correctness-critical, so ANY
    override -- narrower OR wider -- is refused there, while the documented
    MinIO demo knob keeps working. m6 (round 4): this function itself is a
    start-of-run check of committed writes, not a lease, so this refusal
    maximises the one check's margin. The DAG runs are kept apart separately,
    by the Airflow pool `lake_runs` -- a lake run started by hand and an
    ad-hoc CLI invocation bypass that and have this guard alone. This test
    asserts the refusal, not the coverage claim."""
    with pytest.raises(sdm.QuietPeriodGuardError, match="not permitted for target=ovh"):
        sdm._assert_quiet_minutes_allowed_for_target("ovh", sdm.MIN_QUIET_MINUTES)
    with pytest.raises(sdm.QuietPeriodGuardError, match="not permitted for target=ovh"):
        sdm._assert_quiet_minutes_allowed_for_target("ovh", sdm.WRITER_QUIET_PERIOD_MINUTES * 2)
    # default on ovh, and any allowed value on minio, must not raise
    sdm._assert_quiet_minutes_allowed_for_target("ovh", sdm.WRITER_QUIET_PERIOD_MINUTES)
    sdm._assert_quiet_minutes_allowed_for_target("minio", sdm.MIN_QUIET_MINUTES)


class _LocalDeltaLogS3:
    """S3-shaped fake that reads a local Delta table's _delta_log/ directory
    and returns file mtimes as S3 LastModified. Lets AC1 exercise a
    real throwaway Delta table without MinIO or a real silver table."""

    def __init__(self, table_path: Path, table_name: str = "probe"):
        self.table_path = table_path
        self.table_name = table_name

    def get_paginator(self, _name):
        assert _name == "list_objects_v2"
        return self

    def paginate(self, Bucket, Prefix):  # noqa: N803 - matches boto3's signature casing
        # Prefix is "silver/<table>/_delta_log/" -- we ignore it and mirror
        # the local _delta_log/ directory, which is the throwaway table state.
        log_dir = self.table_path / "_delta_log"
        contents = []
        for path in log_dir.iterdir():
            if path.is_file():
                contents.append(
                    {
                        "Key": f"silver/{self.table_name}/_delta_log/{path.name}",
                        "LastModified": datetime.fromtimestamp(
                            path.stat().st_mtime, tz=timezone.utc
                        ),
                    }
                )
        yield {"Contents": contents}


def test_assert_no_rebuild_in_flight_negative_control_allows_immediate_writer(tmp_path):
    """Negative control: a passing in-flight guard does NOT make
    the two jobs mutually exclusive -- it is a start-of-run check, not a
    lease. We prove this with a real throwaway Delta table under pytest's
    tmp_path (no MinIO, no real silver table): backdate the first commit so
    the guard passes, then immediately append a second commit. The second
    commit succeeds and the guard now FAILS, showing a writer could start
    right after the guard passed."""
    table_path = tmp_path / "probe"
    write_deltalake(str(table_path), pa.table({"a": [1, 2, 3]}))

    # Backdate the initial commit so the guard considers it stale.
    stale = datetime.now(timezone.utc) - timedelta(hours=1)
    for log_file in (table_path / "_delta_log").iterdir():
        os.utime(log_file, (stale.timestamp(), stale.timestamp()))

    s3 = _LocalDeltaLogS3(table_path, table_name="probe")
    result = assert_no_rebuild_in_flight(
        s3, _FakeConfig(), ["probe"], quiet_minutes=sdm.WRITER_QUIET_PERIOD_MINUTES
    )
    assert result["probe"] is not None

    # Simulate a writer starting immediately after the guard passed.
    write_deltalake(
        str(table_path), pa.table({"a": [4, 5, 6]}), mode="append"
    )

    # The table now has a second version.
    dt = DeltaTable(str(table_path))
    assert dt.version() == 1

    # The guard now detects the recent commit -- proving the earlier pass
    # did not block the writer.
    with pytest.raises(RebuildInFlightError, match="probe"):
        assert_no_rebuild_in_flight(
            s3, _FakeConfig(), ["probe"], quiet_minutes=sdm.WRITER_QUIET_PERIOD_MINUTES
        )


def test_run_maintenance_report_records_the_effective_quiet_period_not_the_default(monkeypatch):
    """Round-3 honesty regression test. run_maintenance()'s report used to
    hardcode `"writer_quiet_period_minutes": WRITER_QUIET_PERIOD_MINUTES`, so
    a run narrowed via `--quiet-minutes` wrote a manifest claiming the full
    30-minute margin it never applied. (Caught on a real artifact: the
    2026-07-25T11:39:41Z run-result manifest recorded 30 alongside its own
    record of a table commit at 11:34:12.) The report must state the window
    the run ACTUALLY enforced, with the default reported separately."""
    narrowed = sdm.MIN_QUIET_MINUTES
    assert narrowed != sdm.WRITER_QUIET_PERIOD_MINUTES, "test would be vacuous otherwise"

    seen: dict[str, int] = {}

    def _fake_no_rebuild(s3, config, tables, quiet_minutes):
        seen["quiet_minutes"] = quiet_minutes
        return {t: None for t in tables}

    monkeypatch.setattr(sdm, "build_s3_client", lambda config: object())
    monkeypatch.setattr(sdm, "assert_no_rebuild_in_flight", _fake_no_rebuild)
    monkeypatch.setattr(sdm, "assert_endpoint_matches_target", lambda cfg, target: None)
    monkeypatch.setattr(sdm, "open_delta_table", lambda cfg, t: object())
    monkeypatch.setattr(sdm, "run_log_cleanup_stage", lambda cfg, t, expected_target: {})
    monkeypatch.setattr(sdm, "assert_live_configuration_matches_manifest", lambda dt, t: None)
    monkeypatch.setattr(
        sdm, "run_compaction_stage", lambda cfg, t, expected_target: {"rows_after": 0}
    )
    monkeypatch.setattr(
        sdm,
        "run_vacuum_stage",
        lambda *a, **kw: {
            "physically_removed_count": 0,
            "removed_count": 0,
            "phantom_redelete_count": 0,
        },
    )

    report = sdm.run_maintenance(
        config=object(), target="minio", tables=["dq_rejected_maps"], quiet_minutes=narrowed
    )

    assert seen["quiet_minutes"] == narrowed, "guard must receive the requested window"
    assert report["writer_quiet_period_minutes"] == narrowed
    assert report["writer_quiet_period_default_minutes"] == sdm.WRITER_QUIET_PERIOD_MINUTES


def test_cmd_guard_check_report_records_the_effective_quiet_period_not_the_default(monkeypatch):
    """n1 (round 4): the run_maintenance() twin above was tested, but
    cmd_guard_check()'s identical reporting line was NOT -- mutating it from
    `quiet_minutes` back to the module constant WRITER_QUIET_PERIOD_MINUTES
    left the whole suite green. That matters because the DAG's `dry_run` path
    returns exactly this report (`silver_delta_maintenance_tasks.py::
    run_silver_maintenance` -> `{"dry_run": True, **cmd_guard_check(...)}`),
    so a narrowed dry-run could publish a manifest overstating the guard
    window it actually applied -- the same defect the round-3 honesty fix
    caught on the real path.

    Also asserts the value the GUARD received, so the report and the guard
    cannot drift apart in opposite directions.
    """
    narrowed = sdm.MIN_QUIET_MINUTES
    assert narrowed != sdm.WRITER_QUIET_PERIOD_MINUTES, "test would be vacuous otherwise"

    seen: dict[str, int] = {}

    def _fake_no_rebuild(s3, config, tables, quiet_minutes):
        seen["quiet_minutes"] = quiet_minutes
        return {t: None for t in tables}

    monkeypatch.setattr(sdm, "build_s3_client", lambda config: object())
    monkeypatch.setattr(sdm, "assert_no_rebuild_in_flight", _fake_no_rebuild)
    monkeypatch.setattr(sdm, "assert_endpoint_matches_target", lambda cfg, target: None)

    report = sdm.cmd_guard_check(
        config=object(), target="minio", tables=["dq_rejected_maps"], quiet_minutes=narrowed
    )

    assert seen["quiet_minutes"] == narrowed, "guard must receive the requested window"
    assert report["writer_quiet_period_minutes"] == narrowed
    assert report["writer_quiet_period_default_minutes"] == sdm.WRITER_QUIET_PERIOD_MINUTES


class _FakeMetadata:
    def __init__(self, configuration: dict[str, str]):
        self.configuration = configuration


class _FakeDeltaTable:
    def __init__(self, configuration: dict[str, str]):
        self._configuration = configuration

    def metadata(self):
        return _FakeMetadata(self._configuration)


def test_assert_live_configuration_matches_manifest_passes_when_matching():
    from silver.maintenance.set_silver_table_properties import load_properties

    expected = load_properties()
    dt = _FakeDeltaTable(dict(expected))
    assert_live_configuration_matches_manifest(dt, "player_states")  # must not raise


def test_assert_live_configuration_matches_manifest_detects_drift():
    """Carry-forward: this is the STANDING check that must
    run on every recurring maintenance cycle, not just a one-time static
    test -- prove it actually detects a live/manifest mismatch."""
    dt = _FakeDeltaTable({"delta.targetFileSize": "999999999"})
    with pytest.raises(RuntimeError, match="drifted"):
        assert_live_configuration_matches_manifest(dt, "player_states")


def test_assert_live_configuration_matches_manifest_detects_missing_configuration():
    dt = _FakeDeltaTable({})
    with pytest.raises(RuntimeError, match="drifted"):
        assert_live_configuration_matches_manifest(dt, "player_states")


# --- M3: PreCommitGuardError, previously untested (carried over from an
# earlier review). Pure fakes -- no MinIO, no network, no real Delta table -- so
# there is no data-loss risk in exercising these failure paths for real, and
# no reason it required "deliberately corrupting a real Delta table" (the
# round-1 packet's stated reason for not testing this at all). Adapted from
# a reviewer probe that confirmed both guards fire and abort correctly.


class _FakeDT:
    """Fakes just enough of deltalake.DeltaTable's surface for
    run_vacuum_stage/run_compaction_stage: get_add_actions (active files),
    vacuum (dry-run and real), version/restore (compaction rollback), and
    the optimize.compact() facade."""

    def __init__(self, active, dry_run_files, version=7):
        self._active, self._dry, self._v = active, dry_run_files, version
        self.restored_to = None
        self.real_vacuum_called = False

    def get_add_actions(self, flatten=True):
        return pa.table({"path": self._active, "size_bytes": [1] * len(self._active)})

    def vacuum(self, retention_hours, dry_run, full, **kw):
        if dry_run:
            return list(self._dry)
        self.real_vacuum_called = True
        return list(self._dry)

    def version(self):
        return self._v

    def restore(self, v, **kw):
        self.restored_to = v

    class _Opt:
        def compact(self_inner, **kw):
            return "compacted"

    optimize = _Opt()


def test_vacuum_precommit_disjointness_guard_fires_and_deletes_nothing(monkeypatch):
    """run_vacuum_stage must abort BEFORE the real (non-dry-run) vacuum call
    if the dry-run removal list overlaps a currently-ACTIVE file -- this is
    the guard that prevents deleting a live file. Proves the guard is
    REACHABLE and actually fires, not merely present as dead code."""
    live = "match_date=2026-06-30/part-LIVE.parquet"
    fake = _FakeDT(active=[live], dry_run_files=[live])  # dry-run overlaps ACTIVE
    monkeypatch.setattr(sdm, "open_delta_table", lambda cfg, t: fake)
    monkeypatch.setattr(sdm, "row_count_via_add_actions", lambda dt: 397)
    monkeypatch.setattr(sdm, "assert_endpoint_matches_target", lambda cfg, target: None)
    with pytest.raises(PreCommitGuardError, match="still ACTIVE"):
        run_vacuum_stage(
            config=object(),
            table="probe",
            retention_hours=168,
            full=True,
            expected_target="minio",
            s3_client=object(),  # never reached -- overlap raises first
        )
    assert fake.real_vacuum_called is False, "guard must abort BEFORE the real vacuum"


def test_compaction_rowcount_mismatch_restores_and_raises(monkeypatch):
    """run_compaction_stage must restore the pre-compaction version and
    raise if optimize.compact() somehow changed the row count -- the
    prevention guard for the defect class that emptied player_event_states
    during an earlier compaction run (recovered via DeltaTable.restore)."""
    fake = _FakeDT(active=["a.parquet"], dry_run_files=[], version=11)
    monkeypatch.setattr(sdm, "open_delta_table", lambda cfg, t: fake)
    counts = iter([397, 12])  # rows changed across compaction
    monkeypatch.setattr(sdm, "row_count_via_add_actions", lambda dt: next(counts))
    monkeypatch.setattr(sdm, "assert_endpoint_matches_target", lambda cfg, target: None)
    with pytest.raises(PreCommitGuardError, match="changed row count"):
        run_compaction_stage(config=object(), table="probe", expected_target="minio")
    assert fake.restored_to == 11, "must restore the pre-compaction version"


def test_compaction_bounds_concurrent_tasks_and_commits_each_bin(monkeypatch):
    """delta-rs runs one compaction task per CPU and commits once at the end unless told
    otherwise: the memory bound needs 2 tasks, and an interrupted run keeps its finished bins only
    with a commit interval of 0."""
    calls = []
    fake = _FakeDT(active=["a.parquet"], dry_run_files=[])
    fake.optimize = SimpleNamespace(compact=lambda **kwargs: calls.append(kwargs) or "compacted")
    monkeypatch.setattr(sdm, "open_delta_table", lambda cfg, t: fake)
    monkeypatch.setattr(sdm, "row_count_via_add_actions", lambda dt: 397)
    monkeypatch.setattr(sdm, "assert_endpoint_matches_target", lambda cfg, target: None)

    run_compaction_stage(config=object(), table="probe", expected_target="ovh")

    assert len(calls) == 1
    assert calls[0]["max_concurrent_tasks"] == 2
    assert calls[0]["min_commit_interval"] == 0


def test_run_maintenance_cleans_logs_before_compaction_and_only_reports_a_failure(monkeypatch):
    """The writers delete no log files, so every run cleans each table, before the commits of the
    run; a table whose cleanup fails is in the report and does not fail the run."""
    events = []
    failed = {"status": "failed", "attempts": 5, "error": "operation timed out"}

    def _cleanup(uri, storage_options):
        events.append(("log_cleanup", uri))
        return failed

    config = SimpleNamespace(bucket="lake", storage_options=lambda: {})
    monkeypatch.setattr(sdm, "build_s3_client", lambda config: object())
    monkeypatch.setattr(
        sdm, "assert_no_rebuild_in_flight", lambda s3, config, tables, quiet_minutes: {}
    )
    monkeypatch.setattr(sdm, "assert_endpoint_matches_target", lambda cfg, target: None)
    monkeypatch.setattr(sdm, "cleanup_expired_logs", _cleanup)
    monkeypatch.setattr(sdm, "open_delta_table", lambda cfg, t: object())
    monkeypatch.setattr(sdm, "assert_live_configuration_matches_manifest", lambda dt, t: None)
    monkeypatch.setattr(
        sdm,
        "run_compaction_stage",
        lambda cfg, t, expected_target: events.append(("compact", t)) or {"rows_after": 0},
    )
    monkeypatch.setattr(
        sdm,
        "run_vacuum_stage",
        lambda *a, **kw: {
            "physically_removed_count": 0,
            "removed_count": 0,
            "phantom_redelete_count": 0,
        },
    )

    report = sdm.run_maintenance(config=config, target="ovh", tables=["b", "a"])

    assert events == [
        ("log_cleanup", "s3://lake/silver/a/"),
        ("log_cleanup", "s3://lake/silver/b/"),
        ("compact", "a"),
        ("compact", "b"),
    ]
    assert report["log_cleanup"] == {"a": failed, "b": failed}
    assert report["failed_tables"] == []


# --- A table without files. The record of unfinished window dates holds none once every run has
# finished, and every maintenance tool takes every table under silver/.


@pytest.fixture
def emptied_record_lake(tmp_path, monkeypatch):
    """A local lake of two tables: the record as a finished window run leaves it, and a player_states
    table with one row (the compaction tool reports on player_states)."""
    manifests = tmp_path / "manifests"
    manifests.mkdir()
    baseline = manifests / "vacuum_orphans_baseline.json"
    rows = {UNFINISHED_DATES_TABLE: 0, "player_states": 1}
    baseline.write_text(json.dumps({"tables": {t: {"row_count": n} for t, n in rows.items()}}), encoding="utf-8")

    run = UnfinishedWindow(
        str(tmp_path / UNFINISHED_DATES_TABLE), match_date_start="2026-06-30", match_date_end="2026-06-30"
    )
    run.record(list)
    run.clear(every_run=True)
    assert DeltaTable(str(tmp_path / UNFINISHED_DATES_TABLE)).file_uris() == []
    write_deltalake(
        str(tmp_path / "player_states"),
        pa.table({"match_date": ["2026-06-30"], "health": [100]}),
        partition_by=["match_date"],
        configuration=load_properties(),
    )

    def local_uri(config, table, root="silver"):
        return str(tmp_path / table)

    for module in (delta_ops, sdm, compaction_tool):
        monkeypatch.setattr(module, "table_uri", local_uri)
    for module in (sdm, orphans_tool, compaction_tool):
        monkeypatch.setattr(module, "build_s3_client", lambda config: _FakeS3({}))
    for module in (sdm, orphans_tool, properties_tool, compaction_tool):
        monkeypatch.setattr(module, "build_duckdb_connection", lambda config: duckdb.connect())
    for module in (orphans_tool, properties_tool, compaction_tool):
        monkeypatch.setattr(module, "MANIFEST_DIR", manifests)
    monkeypatch.setattr(sdm, "VACUUM_ORPHANS_BASELINE", baseline)
    monkeypatch.setattr(compaction_tool, "VACUUM_ORPHANS_BASELINE", baseline)
    monkeypatch.setattr(properties_tool, "BASELINE_MANIFEST", baseline)
    monkeypatch.setattr(sdm, "assert_endpoint_matches_target", lambda config, target: None)

    config = SimpleNamespace(bucket=_FakeConfig.bucket, storage_options=lambda: {})
    return SimpleNamespace(config=config, manifests=manifests, tables=[UNFINISHED_DATES_TABLE, "player_states"])


def _manifest(lake, name):
    return json.loads((lake.manifests / name).read_text(encoding="utf-8"))


def test_recurring_maintenance_passes_on_a_table_without_files(emptied_record_lake):
    lake = emptied_record_lake

    report = sdm.run_maintenance(lake.config, "minio", lake.tables)
    verified = sdm.verify_maintenance(lake.config, "minio", lake.tables)

    assert report["failed_tables"] == []
    assert report["tables"][UNFINISHED_DATES_TABLE]["compaction"]["rows_after"] == 0
    assert report["tables"][UNFINISHED_DATES_TABLE]["vacuum"]["rows_after"] == 0
    assert verified["tables"][UNFINISHED_DATES_TABLE]["row_count"] == 0


def test_vacuum_and_property_tools_pass_on_a_table_without_files(emptied_record_lake):
    lake = emptied_record_lake

    orphans_tool.cmd_baseline(lake.config, [UNFINISHED_DATES_TABLE])
    orphans_tool.cmd_dryrun(lake.config, [UNFINISHED_DATES_TABLE])
    orphans_tool.cmd_vacuum(lake.config, [UNFINISHED_DATES_TABLE])
    properties_tool.cmd_apply(lake.config, [UNFINISHED_DATES_TABLE])
    properties_tool.cmd_verify(lake.config, [UNFINISHED_DATES_TABLE])

    inventory = _manifest(lake, "vacuum_orphans_baseline.json")["tables"][UNFINISHED_DATES_TABLE]
    assert (inventory["row_count"], inventory["active_file_count"], inventory["active_bytes"]) == (0, 0, 0)


def test_compaction_tool_passes_on_a_table_without_files(emptied_record_lake, monkeypatch):
    lake = emptied_record_lake
    # The value probes and the footer sample are of player_states and of its stored files.
    probe = {"n_rows": 1, "distinct_steam": 1, "avg_health": 100.0}
    monkeypatch.setattr(compaction_tool, "ac5_probe", lambda con, config: (probe, 0.0))
    monkeypatch.setattr(compaction_tool, "ac5_multiset_checksum", lambda con, config: 1)

    def sample_footer(s3, config, table, path):
        assert path.endswith(".parquet"), f"{table}: no file to sample"
        return {"codecs": ["ZSTD"], "max_row_group_rows": 1}

    monkeypatch.setattr(compaction_tool, "sample_parquet_metadata", sample_footer)

    compaction_tool.cmd_baseline(lake.config, lake.tables)
    compaction_tool.cmd_compact(lake.config, lake.tables)
    compaction_tool.cmd_vacuum(lake.config, lake.tables)
    compaction_tool.cmd_verify(lake.config, lake.tables)

    assert _manifest(lake, "zstd_compaction_result.json")["tables"][UNFINISHED_DATES_TABLE]["reason"] == "no files"
    assert _manifest(lake, "zstd_compaction_verify.json")["tables"][UNFINISHED_DATES_TABLE]["row_count"] == 0
