import importlib.util
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

from cs_data_pipeline.config.local_bronze_writer_gate import (
    LocalBronzeWriteDisabledError,
)
from cs_data_pipeline.config.runtime import clear_runtime_config_cache


def _load_module():
    script_path = (
        Path(__file__).resolve().parents[2]
        / "scripts"
        / "fact_demo_processing_ops_natural_key_cleanup.py"
    )
    spec = importlib.util.spec_from_file_location(
        "fact_demo_processing_ops_natural_key_cleanup_under_test",
        script_path,
    )
    module = importlib.util.module_from_spec(spec)
    assert spec is not None
    assert spec.loader is not None
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _row(
    *,
    key,
    match_id=2389331,
    demo_key="2389331-alpha-vs-beta-m1-dust2.dem",
    parser_status="pending",
    demo_parsed_at=None,
    demo_processed_at=None,
    updated_at=None,
    created_at=None,
):
    return {
        "demo_processing_key": key,
        "hltv_match_id": match_id,
        "dem_file_s3_key": demo_key,
        "parser_status": parser_status,
        "processing_status": "complete" if parser_status == "success" else "pending",
        "demo_parsed_at": demo_parsed_at,
        "demo_processed_at": demo_processed_at,
        "updated_at": updated_at,
        "created_at": created_at,
        "parser_output_s3_path": f"s3://parsed/{key}/" if key is not None else None,
        "demo_processing_error": None,
        "demo_parse_error": None,
    }


def test_choose_keep_row_prefers_success_then_newest_timestamp():
    module = _load_module()

    older_success = _row(
        key=10,
        parser_status="success",
        demo_parsed_at=datetime(2026, 4, 9, 10, 0, 0, tzinfo=timezone.utc),
        created_at=datetime(2026, 4, 9, 9, 0, 0, tzinfo=timezone.utc),
    )
    newer_failed = _row(
        key=11,
        parser_status="failed",
        updated_at=datetime(2026, 4, 10, 10, 0, 0, tzinfo=timezone.utc),
        created_at=datetime(2026, 4, 10, 9, 0, 0, tzinfo=timezone.utc),
    )
    newer_success = _row(
        key=12,
        parser_status="success",
        demo_parsed_at=datetime(2026, 4, 11, 10, 0, 0, tzinfo=timezone.utc),
        created_at=datetime(2026, 4, 11, 9, 0, 0, tzinfo=timezone.utc),
    )

    keep_row = module.choose_keep_row([older_success, newer_failed, newer_success])

    assert keep_row["demo_processing_key"] == 12


def test_summarize_duplicate_groups_marks_only_non_kept_rows_for_delete():
    module = _load_module()

    rows = [
        _row(key=21, parser_status="pending", created_at=datetime(2026, 4, 9, 8, 0, 0)),
        _row(key=22, parser_status="failed", updated_at=datetime(2026, 4, 10, 8, 0, 0)),
        _row(key=23, parser_status="success", demo_parsed_at=datetime(2026, 4, 11, 8, 0, 0)),
    ]

    groups = module.summarize_duplicate_groups(rows)

    assert len(groups) == 1
    assert groups[0].keep_row["demo_processing_key"] == 23
    assert [row["demo_processing_key"] for row in groups[0].delete_rows] == [21, 22]


def test_choose_keep_row_uses_newest_available_timestamp_for_ties():
    module = _load_module()

    row_with_old_parsed_time = _row(
        key=31,
        parser_status="failed",
        demo_parsed_at=datetime(2026, 4, 9, 8, 0, 0, tzinfo=timezone.utc),
        updated_at=datetime(2026, 4, 11, 8, 0, 0, tzinfo=timezone.utc),
    )
    row_with_newer_created_time = _row(
        key=32,
        parser_status="failed",
        created_at=datetime(2026, 4, 10, 8, 0, 0, tzinfo=timezone.utc),
    )

    keep_row = module.choose_keep_row([row_with_old_parsed_time, row_with_newer_created_time])

    assert keep_row["demo_processing_key"] == 31


def test_build_remediation_sql_includes_delete_and_index_sql():
    module = _load_module()

    sql = module.build_remediation_sql(
        "hltv_metadata_bronze",
        delete_ids=[44, 41, 43],
        include_index_sql=True,
    )

    assert "DELETE FROM hltv_metadata_bronze.fact_demo_processing_ops" in sql
    assert "demo_processing_key IN (41, 43, 44)" in sql
    assert "CREATE UNIQUE INDEX IF NOT EXISTS uk_fact_demo_processing_ops_match_demo" in sql


def test_collect_delete_ids_rejects_missing_primary_key():
    module = _load_module()

    group = module.DuplicateGroup(
        hltv_match_id=1,
        dem_file_s3_key="demo.dem",
        duplicate_count=2,
        keep_row=_row(key=10),
        delete_rows=[_row(key=None)],
    )

    with pytest.raises(ValueError):
        module.collect_delete_ids([group])


def test_validate_identifier_rejects_unsafe_schema_name():
    module = _load_module()

    with pytest.raises(ValueError):
        module.validate_identifier("hltv_metadata_bronze;drop schema public")


# --- This script's --config loader must route
# through the same denylist-enforcing helper as every other --config
# entrypoint, not a bare load_dotenv() that bypasses it -- it is itself a
# gated writer (assert_local_bronze_writes_enabled call at :349).


def test_main_fails_loud_for_missing_config_path(tmp_path, capsys):
    module = _load_module()
    missing = tmp_path / "missing.env"

    exit_code = module.main(["--config", str(missing)])

    assert exit_code == 2
    captured = capsys.readouterr()
    assert str(missing.resolve()) in captured.err


def test_main_config_routes_through_the_shared_denylist_loader(tmp_path):
    """A .env passed to --config that sets the host-role key must raise
    EnvFileForbiddenKeyError -- proving this script no longer calls
    load_dotenv() directly (which would have silently applied it)."""
    from cs_data_pipeline.config.env_file import EnvFileForbiddenKeyError
    from cs_data_pipeline.config.local_bronze_writer_gate import BRONZE_WRITER_HOST_ROLE_VAR

    module = _load_module()
    env_path = tmp_path / ".env"
    env_path.write_text(f"{BRONZE_WRITER_HOST_ROLE_VAR}=vps\n", encoding="utf-8")

    with pytest.raises(EnvFileForbiddenKeyError):
        module.main(["--config", str(env_path)])


class _FakeDeleteCursor:
    def __init__(self, calls):
        self._calls = calls
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False

    def execute(self, query, params=None):
        self._calls.append((query, params))
        self.rowcount = len(params[0]) if params else 0


class _FakeDeleteConnection:
    def __init__(self, calls):
        self._calls = calls
        self.commits = 0

    def cursor(self):
        return _FakeDeleteCursor(self._calls)

    def commit(self):
        self.commits += 1


@pytest.fixture(autouse=True)
def _clear_runtime_cache():
    clear_runtime_config_cache()
    yield
    clear_runtime_config_cache()


def test_delete_duplicate_rows_writes_normally_when_cutover_flag_unset(monkeypatch):
    """Baseline -- unset flag means today's behavior
    (the real DELETE) is unchanged."""
    module = _load_module()
    monkeypatch.delenv("DEMO_BRONZE_LOCAL_WRITES_ENABLED", raising=False)
    calls = []
    conn = _FakeDeleteConnection(calls)

    deleted = module.delete_duplicate_rows(conn, "hltv_metadata_bronze", [10, 11])

    assert deleted == 2
    assert len(calls) == 1
    assert "DELETE FROM hltv_metadata_bronze.fact_demo_processing_ops" in calls[0][0]
    assert conn.commits == 1


def test_delete_duplicate_rows_refuses_once_cutover_flag_disabled(monkeypatch):
    """Once a human disables the cutover flag, this
    tool's --apply-delete path must also refuse to mutate
    fact_demo_processing_ops -- no DELETE reaches Postgres."""
    module = _load_module()
    monkeypatch.setenv("DEMO_BRONZE_LOCAL_WRITES_ENABLED", "false")
    calls = []
    conn = _FakeDeleteConnection(calls)

    with pytest.raises(LocalBronzeWriteDisabledError, match="fact_demo_processing_ops"):
        module.delete_duplicate_rows(conn, "hltv_metadata_bronze", [10, 11])

    assert calls == []
    assert conn.commits == 0


def test_delete_duplicate_rows_with_no_ids_is_still_a_noop_when_flag_disabled(monkeypatch):
    """The existing empty-input short-circuit must keep working even when
    the flag is disabled -- there is nothing to gate if there's nothing to
    delete."""
    module = _load_module()
    monkeypatch.setenv("DEMO_BRONZE_LOCAL_WRITES_ENABLED", "false")
    conn = _FakeDeleteConnection([])

    assert module.delete_duplicate_rows(conn, "hltv_metadata_bronze", []) == 0
