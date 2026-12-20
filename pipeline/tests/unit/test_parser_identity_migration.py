"""Static guards for the one-time fact_demo_processing_ops parser
identity migration (pipeline/migrations/2026-08-04_fact_demo_processing_ops_parser_identity.sql).

No live DB in unit tests -- these pin the script's safety properties
(idempotent re-runnability, correct backfill windows/sentinels, NOT NULL
enforcement order) so an edit that breaks one fails loudly here.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATION_PATH = (
    REPO_ROOT
    / "migrations"
    / "2026-08-04_fact_demo_processing_ops_parser_identity.sql"
)

LEGACY_WINDOW_END = "2026-07-06"
SCRATCH_WINDOW_START = "2026-07-31"
SCRATCH_WINDOW_END_EXCLUSIVE = "2026-08-02"


def _migration_sql() -> str:
    assert MIGRATION_PATH.is_file(), f"migration script missing: {MIGRATION_PATH}"
    return MIGRATION_PATH.read_text(encoding="utf-8")


def _update_statements(sql: str) -> list[str]:
    """Split out UPDATE ... ; statements (comments stripped) for per-statement
    guard assertions."""
    without_comments = re.sub(r"--[^\n]*", "", sql)
    return [
        statement.strip()
        for statement in without_comments.split(";")
        if statement.strip().upper().startswith("UPDATE")
    ]


def _sql_body() -> str:
    """Comment-stripped migration text (header prose must not trip ordering
    or section assertions)."""
    return re.sub(r"--[^\n]*", "", _migration_sql())


def test_migration_adds_columns_nullable_and_idempotently():
    sql = _sql_body()
    for column in ("parser_version", "parser_commit"):
        assert f"ADD COLUMN IF NOT EXISTS {column} text" in sql
    # The ADD must stay nullable (the only way onto a 12k-row live table);
    # NOT NULL may only appear in the later ALTER COLUMN ... SET NOT NULL.
    add_section = sql.split("ALTER COLUMN")[0]
    assert "SET NOT NULL" not in add_section


def test_migration_backfills_legacy_docker_image_window():
    sql = _migration_sql()
    assert "'legacy-v5.2.0-s128'" in sql
    legacy_update = next(
        statement for statement in _update_statements(sql)
        if "legacy-v5.2.0-s128" in statement
    )
    assert "parser_status = 'success'" in legacy_update
    assert "parser_version IS NULL" in legacy_update
    assert f"created_at < DATE '{LEGACY_WINDOW_END}'" in legacy_update
    assert "parser_commit = 'unknown'" in legacy_update


def test_migration_backfills_scratch_binary_window():
    sql = _migration_sql()
    scratch_update = next(
        statement for statement in _update_statements(sql)
        if "test-v520-dmgeid" in statement
    )
    assert "parser_status = 'success'" in scratch_update
    assert "parser_version IS NULL" in scratch_update
    assert "parser_commit = 'scratch'" in scratch_update
    assert f"created_at >= DATE '{SCRATCH_WINDOW_START}'" in scratch_update
    assert f"created_at < DATE '{SCRATCH_WINDOW_END_EXCLUSIVE}'" in scratch_update


def test_migration_sweeps_all_remaining_nulls_to_unknown():
    updates = _update_statements(_migration_sql())
    version_sweeps = [
        statement for statement in updates
        if "SET parser_version = 'unknown'" in statement
    ]
    assert len(version_sweeps) == 1, f"expected exactly one parser_version unknown-sweep: {version_sweeps}"
    assert "parser_version IS NULL" in version_sweeps[0]

    commit_sweeps = [
        statement for statement in updates
        if "SET parser_commit = 'unknown'" in statement
    ]
    assert len(commit_sweeps) == 1, f"expected exactly one parser_commit unknown-sweep: {commit_sweeps}"
    assert "parser_commit IS NULL" in commit_sweeps[0]


def test_migration_every_update_is_null_guarded_for_rerunnability():
    """A re-run must never clobber a real identity recorded after the first
    run: every backfill UPDATE carries an IS NULL guard on the column it
    writes."""
    updates = _update_statements(_migration_sql())
    assert len(updates) >= 3, f"expected backfill UPDATEs, found {len(updates)}"
    for statement in updates:
        assert "IS NULL" in statement, f"unguarded UPDATE would clobber on re-run: {statement[:80]}"


def test_migration_enforces_not_null_after_backfill_inside_transaction():
    sql = _sql_body()
    assert "ALTER COLUMN parser_version SET NOT NULL" in sql
    assert "ALTER COLUMN parser_commit SET NOT NULL" in sql
    # SET NOT NULL must come after the backfill UPDATEs, and the whole script
    # runs in one transaction.
    assert sql.index("BEGIN") < sql.index("UPDATE")
    assert sql.rindex("UPDATE") < sql.index("SET NOT NULL") < sql.index("COMMIT")
