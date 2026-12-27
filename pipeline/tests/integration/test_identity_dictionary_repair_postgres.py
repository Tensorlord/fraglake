"""Repair of identity dictionary rows that older reruns moved back (real Postgres).

Previously a rerun of an older date overwrote newer state of
``player_steam_identities``. The repair replays the newest and the earliest
promotable evidence observation of each such row through the dictionary writer.
A stale row is made here the way the old writer left it: observations written
through the repository, then the row moved back by a direct UPDATE.

Needs ``POSTGRES_TEST_DSN`` (see ``identity_postgres``).
"""

import csv
import importlib.util
import json
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from cs_data_pipeline.identity_resolution import (  # noqa: E402
    METHOD_NORMALIZED_EXACT,
    STATUS_AUTO_CONFIDENT,
    STATUS_CONFIRMED,
    STATUS_NEEDS_REVIEW,
    DoNotMapEntry,
    IdentityResolutionResult,
    PlayerResolution,
    PostgresIdentityRepository,
)
from cs_data_pipeline.identity_resolution.postgres_repository._sql import (  # noqa: E402
    IDENTITY_WRITE_LOCK_SQL,
)
from tests.integration.identity_postgres import (  # noqa: E402
    POSTGRES_DSN,
    execute,
    identity_database,
    rows,
)

pytestmark = pytest.mark.integration

if not POSTGRES_DSN:
    pytest.skip("POSTGRES_TEST_DSN not set for integration tests", allow_module_level=True)

STEAM_ID = "76561198990000008"
SECOND_STEAM_ID = "76561198990000009"
PLAYER = 100

# Match ids run against the dates: the older match has the higher id.
OLDER = 2399000  # 2026-04-11
MIDDLE = 2395000  # 2026-05-15
NEWER = 2391000  # 2026-06-20
MATCH_DATES = {
    OLDER: "2026-04-11 12:00",
    MIDDLE: "2026-05-15 12:00",
    NEWER: "2026-06-20 12:00",
}

TABLE = "identity_resolution.player_steam_identities"
SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "repair_identity_dictionary.py"


@pytest.fixture
def dsn():
    with identity_database(MATCH_DATES) as database_dsn:
        yield database_dsn


@pytest.fixture
def repository(dsn):
    repository = PostgresIdentityRepository(lambda: psycopg2.connect(dsn))
    repository.ensure_schema()
    return repository


# --- what the repair changes -------------------------------------------------------


def test_dry_run_reports_the_stale_row_and_changes_nothing(dsn, repository):
    _stale_last_seen(repository, dsn)
    before = _snapshot(dsn)

    result = repository.repair_player_dictionary(apply=False)

    assert _snapshot(dsn) == before
    assert result.applied is False
    (row,) = result.rows
    assert row.steam_id_64 == STEAM_ID
    assert set(row.changed_columns) == {"last_seen", "canonical_nickname", "status", "source"}
    assert row.before["last_seen_match_id"] == OLDER
    assert row.after["last_seen_match_id"] == NEWER
    assert row.after["canonical_nickname"] == "newnick"
    assert result.changed_column_counts() == {
        "last_seen": 1,
        "first_seen": 0,
        "canonical_nickname": 1,
        "status": 1,
        "source": 1,
        "confidence": 0,
    }


def test_apply_writes_the_state_of_the_newest_observation(dsn, repository):
    _stale_last_seen(repository, dsn)

    result = repository.repair_player_dictionary(apply=True, write_backup=lambda rows: None)

    assert result.applied is True
    row = _player_row(dsn)
    assert {key: row[key] for key in _STATE_COLUMNS} == {
        "hltv_player_id": PLAYER,
        "canonical_nickname": "newnick",
        "confidence": Decimal("0.9500"),
        "status": STATUS_AUTO_CONFIDENT,
        "source": "parser_dag",
        "first_seen_match_id": OLDER,
        "first_seen_map_partition": 1,
        "last_seen_match_id": NEWER,
        "last_seen_map_partition": 1,
    }


def test_second_apply_finds_nothing_and_keeps_updated_at(dsn, repository):
    _stale_last_seen(repository, dsn)
    repository.repair_player_dictionary(apply=True, write_backup=lambda rows: None)
    repaired = _snapshot(dsn)

    backups = []
    result = repository.repair_player_dictionary(apply=True, write_backup=backups.append)

    assert result.rows == ()
    assert backups == []
    assert _snapshot(dsn) == repaired


def test_apply_moves_first_seen_back_to_the_earliest_observation(dsn, repository):
    _observe(repository, OLDER, nickname="oldnick")
    _observe(repository, NEWER, nickname="newnick")
    # The old writer kept the first processed match as first_seen.
    execute(dsn, f"UPDATE {TABLE} SET first_seen_match_id = %s", (NEWER,))
    stale = _player_row(dsn)

    result = repository.repair_player_dictionary(apply=True, write_backup=lambda rows: None)

    (row,) = result.rows
    assert row.changed_columns == ("first_seen",)
    # An older observation changes nothing but first_seen, not even updated_at.
    assert _player_row(dsn) == {**stale, "first_seen_match_id": OLDER}


def test_apply_moves_last_seen_to_a_later_map_of_the_same_match(dsn, repository):
    _observe(repository, NEWER, map_partition=1)
    _observe(repository, NEWER, map_partition=2)
    execute(dsn, f"UPDATE {TABLE} SET last_seen_map_partition = 1")

    repository.repair_player_dictionary(apply=True, write_backup=lambda rows: None)

    row = _player_row(dsn)
    assert (row["last_seen_match_id"], row["last_seen_map_partition"]) == (NEWER, 2)


# --- backup and transaction ---------------------------------------------------------


def test_backup_holds_the_rows_before_any_change(dsn, repository):
    _stale_last_seen(repository, dsn)
    stored = rows(dsn, f"SELECT to_jsonb(s) AS row FROM {TABLE} s")
    backups = []

    repository.repair_player_dictionary(apply=True, write_backup=backups.append)

    assert backups == [[stored[0]["row"]]]


def test_failed_backup_leaves_the_table_unchanged(dsn, repository):
    _stale_last_seen(repository, dsn)
    before = _snapshot(dsn)

    def failing_backup(rows):
        raise OSError("disk full")

    with pytest.raises(OSError, match="disk full"):
        repository.repair_player_dictionary(apply=True, write_backup=failing_backup)

    assert _snapshot(dsn) == before


def test_apply_needs_a_backup(repository):
    with pytest.raises(ValueError, match="backup"):
        repository.repair_player_dictionary(apply=True)


def test_apply_waits_for_a_writer_that_holds_the_write_lock(dsn, repository):
    _stale_last_seen(repository, dsn, steam_ids=(STEAM_ID, SECOND_STEAM_ID))
    # A parser or lake run part way through its write: it takes the two rows in the reverse of the repair's order.
    touch = f"UPDATE {TABLE} SET updated_at = updated_at WHERE steam_id_64 = %s"
    writer = psycopg2.connect(dsn)
    try:
        cursor = writer.cursor()
        cursor.execute(IDENTITY_WRITE_LOCK_SQL)
        cursor.execute(touch, (SECOND_STEAM_ID,))
        with ThreadPoolExecutor(max_workers=1) as pool:
            repair = pool.submit(repository.repair_player_dictionary, apply=True, write_backup=lambda rows: None)
            _wait_for_a_blocked_session(dsn)
            cursor.execute(touch, (STEAM_ID,))
            writer.commit()
            repaired = repair.result()
    finally:
        writer.close()

    assert {row.steam_id_64 for row in repaired.rows} == {STEAM_ID, SECOND_STEAM_ID}


# --- rows the repair leaves alone ---------------------------------------------------


def _needs_review(repository, dsn):
    execute(dsn, f"UPDATE {TABLE} SET status = %s", (STATUS_NEEDS_REVIEW,))


def _manual_source(repository, dsn):
    execute(dsn, f"UPDATE {TABLE} SET source = 'manual_hltv_mapper_csv'")


def _do_not_map(repository, dsn):
    _add_do_not_map(repository)


def _override_of_another_player(repository, dsn):
    execute(
        dsn,
        "INSERT INTO identity_resolution.player_identity_overrides (steam_id_64, hltv_player_id)"
        " VALUES (%s, 999)",
        (STEAM_ID,),
    )


def _no_evidence(repository, dsn):
    execute(dsn, "DELETE FROM identity_resolution.player_resolution_evidence")


def _newest_names_another_player(repository, dsn):
    _observe(repository, NEWER, map_partition=2, hltv_player_id=200)
    # The row as an older writer left it: state of OLDER, not flagged.
    execute(
        dsn,
        f"UPDATE {TABLE} SET status = %s, last_seen_match_id = %s, last_seen_map_partition = 1,"
        " evidence = '{}'::jsonb",
        (STATUS_CONFIRMED, OLDER),
    )


@pytest.mark.parametrize(
    ("make_excluded", "reason"),
    [
        (_needs_review, "needs_review"),
        (_manual_source, "source_not_pipeline"),
        (_do_not_map, "do_not_map"),
        (_override_of_another_player, "override_names_other_player"),
        (_no_evidence, "no_evidence"),
        (_newest_names_another_player, "newest_names_other_player"),
    ],
)
def test_excluded_stale_row_is_left_unchanged(dsn, repository, make_excluded, reason):
    _stale_last_seen(repository, dsn)
    make_excluded(repository, dsn)
    before = _snapshot(dsn)

    result = repository.repair_player_dictionary(apply=True, write_backup=lambda rows: None)

    assert result.rows == ()
    assert _reasons(result) == {STEAM_ID: reason}
    assert _snapshot(dsn) == before


def test_row_ahead_of_its_evidence_is_left_unchanged(dsn, repository):
    _observe(repository, OLDER)
    _observe(repository, NEWER)
    # The evidence of NEWER is gone; first_seen would move back if the row were repaired.
    execute(
        dsn,
        "DELETE FROM identity_resolution.player_resolution_evidence e"
        " USING identity_resolution.identity_resolution_runs r"
        " WHERE r.resolution_run_id = e.resolution_run_id AND r.match_id = %s",
        (NEWER,),
    )
    execute(dsn, f"UPDATE {TABLE} SET first_seen_match_id = %s", (NEWER,))
    before = _snapshot(dsn)

    result = repository.repair_player_dictionary(apply=True, write_backup=lambda rows: None)

    assert result.rows == ()
    assert _reasons(result) == {STEAM_ID: "ahead_of_evidence"}
    assert _snapshot(dsn) == before


def _inactive_do_not_map(repository, dsn):
    _add_do_not_map(repository)
    repository.deactivate_do_not_map_entry(STEAM_ID)


def _no_do_not_map_table(repository, dsn):
    execute(dsn, "DROP TABLE identity_resolution.player_do_not_map")


def _override_of_the_same_player(repository, dsn):
    execute(
        dsn,
        "INSERT INTO identity_resolution.player_identity_overrides (steam_id_64, hltv_player_id)"
        " VALUES (%s, %s)",
        (STEAM_ID, PLAYER),
    )


def _inactive_override_of_another_player(repository, dsn):
    execute(
        dsn,
        "INSERT INTO identity_resolution.player_identity_overrides"
        " (steam_id_64, hltv_player_id, is_active) VALUES (%s, 999, false)",
        (STEAM_ID,),
    )


@pytest.mark.parametrize(
    "make_entry",
    [
        _inactive_do_not_map,
        _no_do_not_map_table,
        _override_of_the_same_player,
        _inactive_override_of_another_player,
    ],
)
def test_entries_that_do_not_exclude_the_row(dsn, repository, make_entry):
    _stale_last_seen(repository, dsn)
    make_entry(repository, dsn)

    result = repository.repair_player_dictionary(apply=True, write_backup=lambda rows: None)

    assert [row.steam_id_64 for row in result.rows] == [STEAM_ID]
    assert _player_row(dsn)["last_seen_match_id"] == NEWER


def test_do_not_map_table_without_steam_ids_stops_the_repair(dsn, repository):
    _stale_last_seen(repository, dsn)
    execute(dsn, "DROP TABLE identity_resolution.player_do_not_map")
    execute(
        dsn,
        "CREATE TABLE identity_resolution.player_do_not_map"
        " (nickname_normalized TEXT PRIMARY KEY, is_active BOOLEAN NOT NULL)",
    )
    before = _snapshot(dsn)

    with pytest.raises(RuntimeError, match="player_do_not_map"):
        repository.repair_player_dictionary(apply=True, write_backup=lambda rows: None)

    assert _snapshot(dsn) == before


def test_up_to_date_row_is_neither_repaired_nor_excluded(dsn, repository):
    _observe(repository, OLDER)
    _observe(repository, NEWER)

    result = repository.repair_player_dictionary(apply=False)

    assert result.rows == ()
    assert result.excluded == ()


# --- command line -------------------------------------------------------------------


def test_command_needs_the_dsn_variable(monkeypatch, tmp_path):
    monkeypatch.delenv("IDENTITY_RESOLUTION_POSTGRES_DSN", raising=False)

    assert _script().main(["--output-dir", str(tmp_path / "out")]) == 2
    assert not (tmp_path / "out").exists()


def test_command_reports_by_default_and_applies_with_a_backup(dsn, repository, monkeypatch, tmp_path):
    _stale_last_seen(repository, dsn)
    stored = rows(dsn, f"SELECT to_jsonb(s) AS row FROM {TABLE} s")
    monkeypatch.setenv("IDENTITY_RESOLUTION_POSTGRES_DSN", dsn)
    script = _script()

    assert script.main(["--output-dir", str(tmp_path / "report")]) == 0
    assert _player_row(dsn)["last_seen_match_id"] == OLDER
    assert sorted(path.name for path in (tmp_path / "report").iterdir()) == [
        "before_after.csv",
        "excluded.csv",
        "summary.json",
    ]
    summary = json.loads((tmp_path / "report" / "summary.json").read_text(encoding="utf-8"))
    assert summary["applied"] is False
    assert summary["rows"] == 1
    assert summary["changed_columns"]["last_seen"] == 1
    (line,) = _csv(tmp_path / "report" / "before_after.csv")
    assert (line["steam_id_64"], line["before_last_seen_match_id"], line["after_last_seen_match_id"]) == (
        STEAM_ID,
        str(OLDER),
        str(NEWER),
    )

    assert script.main(["--output-dir", str(tmp_path / "apply"), "--apply"]) == 0
    assert _player_row(dsn)["last_seen_match_id"] == NEWER
    backup = json.loads((tmp_path / "apply" / "backup.json").read_text(encoding="utf-8"))
    assert backup == [stored[0]["row"]]


def test_command_refuses_an_output_dir_that_holds_files(dsn, monkeypatch, tmp_path):
    monkeypatch.setenv("IDENTITY_RESOLUTION_POSTGRES_DSN", dsn)
    (tmp_path / "backup.json").write_text("[]", encoding="utf-8")

    assert _script().main(["--output-dir", str(tmp_path), "--apply"]) == 2
    assert (tmp_path / "backup.json").read_text(encoding="utf-8") == "[]"


# --- helpers ------------------------------------------------------------------------

_STATE_COLUMNS = (
    "hltv_player_id",
    "canonical_nickname",
    "confidence",
    "status",
    "source",
    "first_seen_match_id",
    "first_seen_map_partition",
    "last_seen_match_id",
    "last_seen_map_partition",
)


def _wait_for_a_blocked_session(dsn):
    blocked = "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
    deadline = time.monotonic() + 10
    while not rows(dsn, blocked):
        assert time.monotonic() < deadline, "the repair never waited for the writer"
        time.sleep(0.05)


def _stale_last_seen(repository, dsn, steam_ids=(STEAM_ID,)):
    """Rows whose state is that of OLDER although NEWER was observed later."""

    for steam_id in steam_ids:
        _observe(repository, OLDER, steam_id=steam_id, nickname="oldnick", status=STATUS_CONFIRMED,
                 source="silver_backfill", score=0.9)
        _observe(repository, NEWER, steam_id=steam_id, nickname="newnick", status=STATUS_AUTO_CONFIDENT,
                 source="parser_dag", score=0.95)
    execute(
        dsn,
        f"UPDATE {TABLE} SET last_seen_match_id = %s, last_seen_map_partition = 1,"
        " canonical_nickname = 'oldnick', status = %s, source = 'silver_backfill'",
        (OLDER, STATUS_CONFIRMED),
    )


def _add_do_not_map(repository):
    repository.add_do_not_map_entry(DoNotMapEntry(STEAM_ID, "coach", "team coach", "operator"))


def _observe(
    repository,
    match_id,
    *,
    steam_id=STEAM_ID,
    map_partition=1,
    source="parser_dag",
    hltv_player_id=PLAYER,
    nickname="orbit",
    status=STATUS_CONFIRMED,
    score=0.9,
):
    player = PlayerResolution(
        steam_id_64=steam_id,
        hltv_player_id=hltv_player_id,
        hltv_team_id=9100003,
        canonical_nickname=nickname,
        score=score,
        status=status,
        method=METHOD_NORMALIZED_EXACT,
        raw_aliases=(nickname or "",),
    )
    run_id = repository.start_run(match_id, map_partition, source, "v1")
    repository.write_resolution_result(run_id, IdentityResolutionResult((player,), (), {}), source)


def _player_row(dsn):
    (row,) = rows(dsn, f"SELECT * FROM {TABLE}")
    return row


def _snapshot(dsn):
    return {
        "dictionary": rows(dsn, f"SELECT * FROM {TABLE} ORDER BY steam_id_64"),
        "evidence": rows(
            dsn,
            "SELECT * FROM identity_resolution.player_resolution_evidence"
            " ORDER BY resolution_run_id, steam_id_64",
        ),
    }


def _reasons(result):
    return {row.steam_id_64: row.reason for row in result.excluded}


def _csv(path):
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _script():
    spec = importlib.util.spec_from_file_location("repair_identity_dictionary_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
