"""Unit tests for pipeline/scripts/merge_split_quarantine_to_bronze.py.

The script's I/O leaves (Delta open/read/delete/append, S3 discovery, Postgres)
are module-level adapter functions, monkeypatched here with an
in-memory fake Delta store so the merge orchestration is exercised without any
external service. Assertions target sets/properties of the outcome, not magic
row counts.
"""

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT_REL = Path("scripts") / "merge_split_quarantine_to_bronze.py"


def _load_module():
    script_path = Path(__file__).resolve().parents[2] / SCRIPT_REL
    spec = importlib.util.spec_from_file_location(
        "merge_split_quarantine_to_bronze_under_test",
        script_path,
    )
    module = importlib.util.module_from_spec(spec)
    assert spec is not None
    assert spec.loader is not None
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


FAKE_ACCESS_KEY = "fake-access-key-id"
FAKE_SECRET_KEY = "fake-secret-access-key"


def _lake_environ(**overrides):
    """A valid OVH_S3_* mapping (the object-storage contract); one change per negative case."""
    environ = {
        "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
        "OVH_S3_ACCESS_KEY_ID": FAKE_ACCESS_KEY,
        "OVH_S3_SECRET_ACCESS_KEY": FAKE_SECRET_KEY,
        "OVH_S3_BUCKET": "example-lake-bucket",
        "OVH_S3_REGION": "waw",
    }
    environ.update(overrides)
    return environ


def _lake_settings(module):
    return module.LakeSettings.from_environment(_lake_environ())


def _rows(*entries):
    return [dict(entry) for entry in entries]


def _quarantine_row(match_id, map_partition, **extra):
    return {
        "match_id": match_id,
        "map_partition": map_partition,
        "match_date": f"2026-08-0{match_id % 7 + 1}",
        "payload": "q",
        **extra,
    }


def _prod_row(match_id, map_partition, **extra):
    return {
        "match_id": match_id,
        "map_partition": map_partition,
        "match_date": f"2026-08-0{match_id % 7 + 1}",
        "payload": "p",
        **extra,
    }


class FakeRows:
    """Minimal stand-in for the pyarrow Table returned by _read_slice_rows."""

    def __init__(self, rows):
        self.rows = rows

    @property
    def num_rows(self):
        return len(self.rows)

    @property
    def column_names(self):
        return ["match_id", "map_partition", "match_date", "payload"]


class FakeDeltaStore:
    """In-memory {table_uri: [row dicts]} stand-in for Delta tables."""

    def __init__(self):
        self.tables = {}

    def add(self, uri, rows):
        self.tables[uri] = _rows(*rows)

    def get(self, uri, default=None):
        return self.tables.get(uri, default)

    def slice_rows(self, uri, slice_pair):
        match_id, map_partition = slice_pair
        return [
            row
            for row in self.tables.get(uri, [])
            if row["match_id"] == match_id and row["map_partition"] == map_partition
        ]


class FakeS3:
    def __init__(self, store):
        self.store = store

    def get_paginator(self, operation_name):
        assert operation_name == "list_objects_v2"
        return self

    def paginate(self, Bucket=None, Prefix=None, Delimiter=None):
        prefix = (Prefix or "").rstrip("/") + "/"
        common = []
        for uri in self.store.tables:
            if uri.startswith(f"s3://{Bucket}/{prefix}"):
                table = uri[len(f"s3://{Bucket}/{prefix}"):].split("/")[0]
                common.append({"Prefix": f"{prefix}{table}/"})
        return [{"CommonPrefixes": common}]


class FakeCursor:
    def __init__(self, rows=None, statements=None):
        self._rows = rows or []
        self.statements = statements if statements is not None else []

    def execute(self, sql, params=None):
        self.statements.append(sql)
        return self

    def fetchall(self):
        return self._rows


class FakePostgres:
    def __init__(self, rows=None):
        self.rows = rows or []
        self.statements = []
        self.commit_count = 0

    def cursor(self):
        return FakeCursor(rows=self.rows, statements=self.statements)

    def close(self):
        pass

    def commit(self):
        self.commit_count += 1


def _install_fake_delta_store(monkeypatch, module, store, s3=None):
    """Wire the module's I/O adapters to the in-memory fake store."""

    def _open(table_uri, storage_options):
        return {"uri": table_uri, "store": store}

    def _read_slice_rows(table_uri, storage_options, slice_pair):
        if table_uri not in store.tables:
            raise module.QuarantineTableMissingError(
                f"quarantine table {table_uri} is missing for slice {slice_pair}"
            )
        return FakeRows(store.slice_rows(table_uri, slice_pair))

    # The fake rows hold no kills, so the duplicate-demo check finds no holder and lands over
    # nothing; it has its own tests on real Delta tables (test_duplicate_demo_check.py).
    monkeypatch.setattr(module, "_refuse_duplicate_demo", lambda cfg, slice_pair: [])

    def _prod_row_counts(table_uri, storage_options, slice_pair):
        if table_uri not in store.tables:
            return (0, 0)
        match_id, map_partition = slice_pair
        total = len(store.tables[table_uri])
        sl = sum(
            1
            for row in store.tables[table_uri]
            if row["match_id"] == match_id and row["map_partition"] == map_partition
        )
        return (total, sl)

    def _delete_prod_slice(table_uri, storage_options, slice_pair):
        if table_uri not in store.tables:
            return False
        match_id, map_partition = slice_pair
        before = len(store.tables[table_uri])
        store.tables[table_uri] = [
            row
            for row in store.tables[table_uri]
            if not (row["match_id"] == match_id and row["map_partition"] == map_partition)
        ]
        return len(store.tables[table_uri]) < before

    def _append_to_prod(table_uri, storage_options, slice_pair, arrow_rows):
        store.tables.setdefault(table_uri, []).extend(_rows(*arrow_rows.rows))

    def _resolve_partition_columns(table_uri, storage_options, arrow_table):
        return ["match_date"]

    monkeypatch.setattr(module, "_open_delta_table", _open)
    monkeypatch.setattr(module, "_read_slice_rows", _read_slice_rows)
    monkeypatch.setattr(module, "_prod_row_counts", _prod_row_counts)
    monkeypatch.setattr(module, "_delete_prod_slice", _delete_prod_slice)
    monkeypatch.setattr(module, "_append_to_prod", _append_to_prod)
    monkeypatch.setattr(module, "_resolve_prod_partition_columns", _resolve_partition_columns)
    monkeypatch.setattr(module, "_create_s3_client", lambda settings: s3 or FakeS3(store))


def _make_cfg(module, *, slices, dry_run=True, tables=None, audit=None):
    return module.MergeConfig(
        bucket="example-legacy-lake-bucket",
        bronze_prefix="bronze_v3",
        quarantine_prefix="bronze_split_quarantine",
        slices=slices,
        tables=tables or [],
        dry_run=dry_run,
        audit_table=audit,
        storage_options={},
        lake_settings=_lake_settings(module),
    )


# --- pure helpers ------------------------------------------------------------


def test_parse_slice_spec_accepts_comma_and_colon():
    module = _load_module()
    assert module.parse_slice_spec("2389331,2") == (2389331, 2)
    assert module.parse_slice_spec(" 2389331 : 2 ") == (2389331, 2)


def test_parse_slice_spec_rejects_invalid():
    module = _load_module()
    with pytest.raises(ValueError):
        module.parse_slice_spec("2389331")
    with pytest.raises(ValueError):
        module.parse_slice_spec("abc,2")
    with pytest.raises(ValueError):
        module.parse_slice_spec("2389331,")


def test_build_slice_predicate_shape():
    module = _load_module()
    assert module.build_slice_predicate((7, 3)) == "(match_id = 7 AND map_partition = 3)"


def test_discover_quarantine_tables_lists_only_table_dirs(monkeypatch):
    module = _load_module()
    store = FakeDeltaStore()
    store.add("s3://example-legacy-lake-bucket/bronze_split_quarantine/player_states", [])
    store.add("s3://example-legacy-lake-bucket/bronze_split_quarantine/kill_events", [])
    store.add("s3://example-legacy-lake-bucket/bronze_v3/player_states", [])

    s3 = FakeS3(store)
    tables = module.discover_quarantine_tables(s3, "example-legacy-lake-bucket", "bronze_split_quarantine")

    assert tables == ["kill_events", "player_states"]
    assert "bronze_v3" not in tables


def test_build_config_defaults(monkeypatch):
    module = _load_module()
    monkeypatch.delenv("S3_BRONZE_PREFIX", raising=False)
    monkeypatch.delenv("S3_BRONZE_QUARANTINE_PREFIX", raising=False)
    monkeypatch.delenv("MERGE_AUDIT_TABLE", raising=False)

    args = module.build_arg_parser().parse_args(["--slice", "1,2"])
    cfg = module.build_config(args, _lake_environ())

    assert cfg.bucket == "example-lake-bucket"
    assert cfg.bronze_prefix == "bronze_v3"
    assert cfg.quarantine_prefix == "bronze_split_quarantine"
    assert cfg.dry_run is True
    assert cfg.slices == [(1, 2)]
    assert cfg.audit_table == module.DEFAULT_AUDIT_TABLE


def test_build_config_env_overrides_and_apply(monkeypatch):
    module = _load_module()
    monkeypatch.setenv("S3_BRONZE_PREFIX", "bronze")
    monkeypatch.setenv("S3_BRONZE_QUARANTINE_PREFIX", "qz")
    monkeypatch.setenv("MERGE_AUDIT_TABLE", "none")

    args = module.build_arg_parser().parse_args(["--slice", "1:2", "--apply"])
    cfg = module.build_config(args, _lake_environ(OVH_S3_BUCKET="another-bucket"))

    assert cfg.bucket == "another-bucket"
    assert cfg.bronze_prefix == "bronze"
    assert cfg.quarantine_prefix == "qz"
    assert cfg.dry_run is False
    assert cfg.audit_table is None


def test_build_config_storage_options_follow_the_lake_contract():
    module = _load_module()

    dry = module.build_config(
        module.build_arg_parser().parse_args(["--slice", "1,2"]), _lake_environ()
    )
    applied = module.build_config(
        module.build_arg_parser().parse_args(["--slice", "1,2", "--apply"]), _lake_environ()
    )

    assert dry.storage_options["AWS_ENDPOINT_URL"] == "https://s3.waw.io.cloud.ovh.net"
    assert dry.storage_options["AWS_ALLOW_HTTP"] == "false"
    assert dry.storage_options["AWS_REGION"] == "waw"
    assert "AWS_S3_ALLOW_UNSAFE_RENAME" not in dry.storage_options  # read only
    assert applied.storage_options["AWS_S3_ALLOW_UNSAFE_RENAME"] == "true"  # single writer
    assert FAKE_SECRET_KEY not in repr(applied.storage_options)


def test_build_config_without_lake_variable_fails_naming_it_and_not_values():
    module = _load_module()
    environ = _lake_environ()
    del environ["OVH_S3_BUCKET"]

    with pytest.raises(Exception) as excinfo:
        module.build_config(module.build_arg_parser().parse_args(["--slice", "1,2"]), environ)

    assert "OVH_S3_BUCKET" in str(excinfo.value)
    assert FAKE_SECRET_KEY not in str(excinfo.value)


def test_main_exits_2_when_the_lake_environment_is_missing(monkeypatch):
    module = _load_module()
    for name in _lake_environ():
        monkeypatch.delenv(name, raising=False)

    assert module.main(["--slice", "1,2"]) == 2


def test_script_started_without_pythonpath_exits_2_naming_the_missing_variable():
    """The documented run command has no PYTHONPATH: the script must find ``common/src`` itself."""
    script_path = Path(__file__).resolve().parents[2] / SCRIPT_REL
    credential_prefixes = ("OVH_S3_", "PLATFORM_PG_", "MINIO_", "AWS_", "S3_", "PYTHON")
    environ = {
        name: value
        for name, value in os.environ.items()
        if not name.upper().startswith(credential_prefixes)
    }
    environ["PYTHONUTF8"] = "1"

    completed = subprocess.run(
        [sys.executable, str(script_path), "--slice", "1,2"],
        env=environ,
        capture_output=True,
        text=True,
        timeout=120,
    )

    output = completed.stdout + completed.stderr
    assert completed.returncode == 2, output
    assert "OVH_S3_BUCKET" in output
    assert "ModuleNotFoundError" not in output


def test_bucket_is_not_a_cli_option():
    module = _load_module()

    with pytest.raises(SystemExit):
        module.build_arg_parser().parse_args(["--bucket", "x", "--slice", "1,2"])


def test_script_names_no_minio_alias_or_credential_default():
    source = (Path(__file__).resolve().parents[2] / SCRIPT_REL).read_text(encoding="utf-8")

    for forbidden in ("MINIO_", "minioadmin", "AWS_ACCESS_KEY_ID", "S3_BUCKET_BRONZE"):
        assert forbidden not in source


# --- merge orchestration -----------------------------------------------------


def test_dry_run_makes_no_writes(monkeypatch):
    module = _load_module()
    store = FakeDeltaStore()
    store.add(
        "s3://example-legacy-lake-bucket/bronze_split_quarantine/player_states",
        [_quarantine_row(10, 1, payload="q1"), _quarantine_row(10, 1, payload="q2")],
    )
    store.add(
        "s3://example-legacy-lake-bucket/bronze_v3/player_states",
        [_prod_row(99, 4)],
    )
    _install_fake_delta_store(monkeypatch, module, store)
    audit = FakePostgres()
    monkeypatch.setattr(module, "_connect_postgres", lambda: audit)

    cfg = _make_cfg(module, slices=[(10, 1)], dry_run=True)
    result = module.run_merge(cfg)

    assert result["dry_run"] is True
    assert result["summary"]["tables_merged"] == 0
    assert result["summary"]["rows_appended_total"] == 0
    assert result["summary"]["audit_markers_written"] == 0
    # Production table untouched: still only the 99/4 row.
    assert [r["match_id"] for r in store.tables["s3://example-legacy-lake-bucket/bronze_v3/player_states"]] == [99]
    # No audit statements issued in dry-run.
    assert audit.statements == []


def test_slice_delete_append_idempotent_on_rerun(monkeypatch):
    module = _load_module()
    store = FakeDeltaStore()
    quarantine_uri = "s3://example-legacy-lake-bucket/bronze_split_quarantine/player_states"
    prod_uri = "s3://example-legacy-lake-bucket/bronze_v3/player_states"
    store.add(quarantine_uri, [_quarantine_row(10, 1), _quarantine_row(10, 1), _quarantine_row(10, 2)])
    store.add(prod_uri, [_prod_row(99, 4), _prod_row(10, 1, payload="stale")])
    _install_fake_delta_store(monkeypatch, module, store)
    monkeypatch.setattr(module, "_connect_postgres", lambda: FakePostgres())

    cfg = _make_cfg(module, slices=[(10, 1)], dry_run=False)
    first = module.run_merge(cfg)
    second = module.run_merge(cfg)

    assert first["summary"]["tables_merged"] == 1
    assert second["summary"]["tables_merged"] == 1
    prod_slice = store.slice_rows(prod_uri, (10, 1))
    # After any number of runs the promoted slice is exactly the quarantine rows.
    assert {row["payload"] for row in prod_slice} == {"q"}
    assert len(prod_slice) == 2
    # Untouched slice of another match survives.
    assert len(store.slice_rows(prod_uri, (99, 4))) == 1


def test_missing_quarantine_table_refuses(monkeypatch):
    module = _load_module()
    store = FakeDeltaStore()
    store.add("s3://example-legacy-lake-bucket/bronze_v3/player_states", [_prod_row(10, 1)])
    _install_fake_delta_store(monkeypatch, module, store)

    cfg = _make_cfg(module, slices=[(10, 1)], tables=["player_states"], dry_run=False)
    result = module.run_merge(cfg)

    assert len(result["refused"]) == 1
    assert result["summary"]["slices_refused"] == 1
    assert result["summary"]["slices_merged"] == 0
    # Nothing written to production.
    assert store.tables["s3://example-legacy-lake-bucket/bronze_v3/player_states"] == [_prod_row(10, 1)]


def test_refused_slice_does_not_block_other_slices(monkeypatch):
    module = _load_module()
    store = FakeDeltaStore()
    store.add(
        "s3://example-legacy-lake-bucket/bronze_split_quarantine/kill_events",
        [_quarantine_row(10, 1)],
    )
    _install_fake_delta_store(monkeypatch, module, store)

    original = module._read_slice_rows

    def _selective_read(table_uri, storage_options, slice_pair):
        if slice_pair == (11, 1):
            raise module.QuarantineTableMissingError(
                f"quarantine table {table_uri} is missing for slice {slice_pair}"
            )
        return original(table_uri, storage_options, slice_pair)

    monkeypatch.setattr(module, "_read_slice_rows", _selective_read)

    cfg = _make_cfg(module, slices=[(10, 1), (11, 1)], dry_run=False)
    result = module.run_merge(cfg)

    merged_slices = {tuple(s["slice"]) for s in result["slices"]}
    refused_slices = {tuple(s["slice"]) for s in result["refused"]}
    assert merged_slices == {(10, 1)}
    assert refused_slices == {(11, 1)}


def test_table_created_flag_reflects_first_merge_only(monkeypatch):
    module = _load_module()
    store = FakeDeltaStore()
    quarantine_uri = "s3://example-legacy-lake-bucket/bronze_split_quarantine/player_states"
    store.add(quarantine_uri, [_quarantine_row(10, 1)])
    _install_fake_delta_store(monkeypatch, module, store)
    monkeypatch.setattr(module, "_connect_postgres", lambda: FakePostgres())

    cfg = _make_cfg(module, slices=[(10, 1)], dry_run=False)
    result = module.run_merge(cfg)
    assert result["slices"][0]["tables"][0]["table_created"] is True

    result2 = module.run_merge(cfg)
    assert result2["slices"][0]["tables"][0]["table_created"] is False


def test_audit_marker_written_once_per_merged_slice(monkeypatch):
    module = _load_module()
    store = FakeDeltaStore()
    store.add(
        "s3://example-legacy-lake-bucket/bronze_split_quarantine/player_states",
        [_quarantine_row(10, 1), _quarantine_row(10, 1)],
    )
    _install_fake_delta_store(monkeypatch, module, store)
    audit = FakePostgres()
    monkeypatch.setattr(module, "_connect_postgres", lambda: audit)

    cfg = _make_cfg(module, slices=[(10, 1)], dry_run=False, audit=module.DEFAULT_AUDIT_TABLE)
    result = module.run_merge(cfg)

    assert result["summary"]["audit_markers_written"] == 1
    assert any("fact_quarantine_merge_audit" in sql for sql in audit.statements)
    assert any(sql.strip().upper().startswith("INSERT INTO") for sql in audit.statements)


def test_no_slices_requested_raises():
    module = _load_module()
    cfg = _make_cfg(module, slices=[])
    with pytest.raises(module.NoSlicesRequestedError):
        module.run_merge(cfg)


def test_load_approved_slices_from_validation_table(monkeypatch):
    module = _load_module()
    postgres = FakePostgres(
        rows=[
            (2389331, 1),
            (2389331, 2),
            (2389331, None),  # NULL map_partition -> skipped
            (2389331, 1),  # duplicate -> deduped
        ]
    )
    monkeypatch.setattr(module, "_connect_postgres", lambda: postgres)

    cfg = module.MergeConfig(
        bucket="example-legacy-lake-bucket",
        bronze_prefix="bronze_v3",
        quarantine_prefix="bronze_split_quarantine",
        validation_log_table="hltv_metadata_bronze.fact_demo_split_merge_validation",
    )
    slices = module.load_approved_slices(cfg)

    assert slices == [(2389331, 1), (2389331, 2)]
    assert any("validation_passed = TRUE" in sql for sql in postgres.statements)
