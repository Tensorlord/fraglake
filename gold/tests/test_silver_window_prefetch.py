"""The silver window prefetch of a gold_v2 window run.

Each silver table the gold_v2 int models and data tests use is read once per window, limited to the
window's dates and to the columns they use, all tables at the same time, into the run's DuckDB file;
the int models and the data tests read those local tables through the dbt source ``silver_window``.

Expected values are written out here from the rules above (the window bounds, the one scan per
table, the declared tables) and from fixtures built in the test, not taken from the code under
test. The compile checks run an offline ``dbt compile`` (no connection is opened to the lake).
"""

from __future__ import annotations

import contextlib
import datetime
import importlib.util
import io
import re
import shutil
import sys
import threading
from pathlib import Path
from unittest import mock

import duckdb
import pyarrow as pa
import pytest
import yaml
from deltalake import write_deltalake

GOLD_ROOT = Path(__file__).resolve().parents[1]
for _path in (GOLD_ROOT, Path(__file__).resolve().parent):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from gold_pipeline import duckdb_paths  # noqa: E402
from gold_pipeline import silver_window_prefetch as prefetch  # noqa: E402
from silver_window_columns import SilverWindowUsage, columns_read_from_silver_window  # noqa: E402

GOLD_V2_MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
GOLD_V2_TESTS_DIR = GOLD_ROOT / "tests" / "gold"
# The gold_v2 data tests that read silver: they read the prefetched window slice, like the int models.
GOLD_V2_SILVER_TESTS = {"dq_kills_before_live_start", "dq_map_partition_within_best_of"}
SOURCE_YML = GOLD_ROOT / "models" / "sources" / "silver_window.yml"

# The silver tables the gold_v2 int models and data tests read (the rule of the prefetch: one local
# table each).
EXPECTED_TABLES = {
    "match_metadata",
    "round_events",
    "freeze_events",
    "kill_events",
    "damage_events",
    "flash_events",
    "economy_events",
    "team_states",
    "player_states",
    "team_event_states",
    "player_event_states",
    "event_state_availability",
    "grenade_events",
    "weapon_fire_events",
    "bomb_plant_events",
    "bomb_defuses",
    "dq_rejected_maps",
}

CONTRACT_ENV = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "FAKE-ACCESS-KEY-FOR-TEST-ONLY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKE-SECRET-KEY-FOR-TEST-ONLY",
    "OVH_S3_BUCKET": "contract-bucket",
    "OVH_S3_REGION": "waw",
}

WINDOW = ("2026-04-05", "2026-04-08")
# One fixture row per date, two on the first date: three rows fall inside WINDOW.
FIXTURE_DATES = {
    "2026-04-04": 1,
    "2026-04-05": 2,
    "2026-04-08": 1,
    "2026-04-09": 1,
}
ROWS_IN_WINDOW = 3


# --------------------------------------------------------------------------- #
# Compiled int models and data tests
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def compiled_nodes(tmp_path_factory: pytest.TempPathFactory) -> dict[str, str]:
    """Compiled SQL of every gold_v2 int model and data test, by node name (offline ``dbt compile``).

    The window is set, so a node that requires one compiles. Names of int models start with
    ``int_``; the rest are data tests (singular and generic).
    """
    from dbt.cli.main import dbtRunner

    work = tmp_path_factory.mktemp("compile")
    profiles = work / "profiles"
    profiles.mkdir()
    shutil.copy(GOLD_ROOT / "profiles.yml.example", profiles / "profiles.yml")
    with pytest.MonkeyPatch.context() as mp:
        for name, value in CONTRACT_ENV.items():
            mp.setenv(name, value)
        mp.setenv("DBT_TARGET", "duckdb")
        mp.setenv("DBT_DUCKDB_PATH", str(work / "unused.duckdb"))
        # The window reaches dbt through the environment, as the driver sets it.
        mp.setenv("DBT_WINDOW_START_DATE", "2026-04-05")
        mp.setenv("DBT_WINDOW_END_DATE", "2026-04-08")
        result = dbtRunner().invoke(
            [
                "compile",
                "--quiet",
                "--project-dir", str(GOLD_ROOT),
                "--profiles-dir", str(profiles),
                "--target", "duckdb",
                "--target-path", str(work / "target"),
                "--log-path", str(work / "logs"),
                "--select", "tag:gold_v2",
                "--exclude", "tag:gold_v2_terminal",
            ]
        )
    assert result.success, result.exception
    compiled = {
        run.node.name: run.node.compiled_code
        for run in result.result.results
        if (run.node.resource_type.value == "model" and run.node.name.startswith("int_"))
        or run.node.resource_type.value == "test"
    }
    assert any(name.startswith("int_") for name in compiled), "no int model was compiled"
    assert any(name in compiled for name in GOLD_V2_SILVER_TESTS), "no gold_v2 data test was compiled"
    return compiled


@pytest.fixture(scope="module")
def node_usage(compiled_nodes: dict[str, str]) -> dict[str, SilverWindowUsage]:
    """What each node reads from the prefetched tables (nodes that read none are left out)."""
    connection = duckdb.connect()
    try:
        return {
            name: columns_read_from_silver_window(sql, connection)
            for name, sql in compiled_nodes.items()
            if "silver_window" in sql
        }
    finally:
        connection.close()


def test_prefetched_tables_are_the_declared_dbt_source_tables() -> None:
    declared = yaml.safe_load(SOURCE_YML.read_text(encoding="utf-8"))
    [source] = declared["sources"]
    assert source["name"] == "silver_window"
    assert source["schema"] == prefetch.SILVER_WINDOW_SCHEMA == "silver_window"
    assert "external_location" not in (source.get("meta") or {})
    assert {table["name"] for table in source["tables"]} == EXPECTED_TABLES
    assert set(prefetch.SILVER_WINDOW_COLUMNS) == EXPECTED_TABLES


def test_every_prefetched_table_is_read_at_the_same_time_as_the_others() -> None:
    # One worker per table: with fewer workers the last tables would wait for the first.
    assert prefetch.PREFETCH_CONCURRENCY >= len(EXPECTED_TABLES)


def test_every_prefetched_table_has_the_window_column_and_no_duplicate_columns() -> None:
    for table, columns in prefetch.SILVER_WINDOW_COLUMNS.items():
        assert "match_date" in columns, table
        assert len(set(columns)) == len(columns), table


def test_no_int_model_reads_silver_directly() -> None:
    offenders = []
    for path in sorted(GOLD_V2_MODELS_DIR.glob("int_*.sql")):
        text = path.read_text(encoding="utf-8")
        if re.search(r"source\(\s*['\"]silver['\"]", text) or "delta_scan(" in text:
            offenders.append(path.name)
    assert offenders == []


def test_no_gold_v2_data_test_reads_silver_directly() -> None:
    # A test tagged gold_v2 runs in every window of the chain: a read of the silver source would
    # scan the lake on its own, and all of its history. (Tests of the legacy layer only are not
    # part of the chain.)
    in_chain = {
        path
        for path in GOLD_V2_TESTS_DIR.glob("*.sql")
        if any(
            "gold_v2" in tags
            for tags in re.findall(r"tags\s*=\s*\[([^\]]*)\]", path.read_text(encoding="utf-8"))
        )
    }
    assert {path.stem for path in in_chain} >= GOLD_V2_SILVER_TESTS
    offenders = [
        path.name
        for path in sorted(in_chain)
        if re.search(r"source\(\s*['\"]silver['\"]", path.read_text(encoding="utf-8"))
        or "delta_scan(" in path.read_text(encoding="utf-8")
    ]
    assert offenders == []


def test_gold_v2_silver_tests_read_the_prefetched_relations(
    compiled_nodes: dict[str, str]
) -> None:
    for name in GOLD_V2_SILVER_TESTS:
        assert "silver_window" in compiled_nodes[name], name


def test_compiled_nodes_scan_no_delta_table_and_read_only_the_prefetched_relations(
    compiled_nodes: dict[str, str], node_usage: dict[str, SilverWindowUsage]
) -> None:
    assert [name for name, sql in compiled_nodes.items() if "delta_scan" in sql.lower()] == []
    read = set().union(*(usage.tables_read for usage in node_usage.values()))
    assert read == EXPECTED_TABLES


def test_every_silver_read_of_an_int_model_or_data_test_is_window_scoped(
    node_usage: dict[str, SilverWindowUsage],
) -> None:
    assert {name: usage.unfiltered for name, usage in node_usage.items() if usage.unfiltered} == {}


def test_prefetch_columns_are_exactly_the_columns_the_int_models_and_data_tests_use(
    node_usage: dict[str, SilverWindowUsage],
) -> None:
    wildcards = {name: usage.wildcards for name, usage in node_usage.items() if usage.wildcards}
    ambiguous = {name: usage.ambiguous for name, usage in node_usage.items() if usage.ambiguous}
    assert wildcards == {}, "a node takes every column of a prefetched table"
    assert ambiguous == {}, "an unqualified column of a query with several sources"
    used = SilverWindowUsage()
    for usage in node_usage.values():
        used.merge(usage)
    declared = {table: sorted(columns) for table, columns in prefetch.SILVER_WINDOW_COLUMNS.items()}
    assert {table: sorted(columns) for table, columns in used.columns.items()} == declared, (
        "SILVER_WINDOW_COLUMNS and the columns the int models and data tests read differ: a missing column fails "
        "the model at run time, an unused one is read from the lake for nothing"
    )


# --------------------------------------------------------------------------- #
# The column analysis itself (negative controls)
# --------------------------------------------------------------------------- #
def _usage(sql: str) -> SilverWindowUsage:
    connection = duckdb.connect()
    try:
        return columns_read_from_silver_window(sql, connection)
    finally:
        connection.close()


def test_analysis_attributes_columns_through_aliases_and_ignores_other_tables() -> None:
    usage = _usage(
        'SELECT a.x, b.y, COALESCE(a.z, 0) AS zz '
        'FROM "db"."silver_window"."t1" AS a '
        'JOIN other_table AS b ON a.k = b.k '
        "WHERE a.match_date >= DATE '2026-04-05' AND a.match_date <= DATE '2026-04-08' "
        "ORDER BY zz"
    )
    assert dict(usage.columns) == {"t1": {"x", "z", "k", "match_date"}}
    assert usage.tables_read == {"t1"}
    assert usage.unfiltered == [] and usage.wildcards == [] and usage.ambiguous == []


def test_analysis_flags_a_read_without_both_window_bounds() -> None:
    lower_only = _usage(
        'SELECT a.x FROM "db"."silver_window"."t1" AS a WHERE a.match_date >= DATE \'2026-04-05\''
    )
    either_bound = _usage(
        'SELECT a.x FROM "db"."silver_window"."t1" AS a '
        "WHERE a.match_date >= DATE '2026-04-05' OR a.match_date <= DATE '2026-04-08'"
    )
    other_column = _usage(
        'SELECT a.x FROM "db"."silver_window"."t1" AS a '
        "WHERE a.tick >= 5 AND a.tick <= 8"
    )
    assert lower_only.unfiltered == ["t1"]
    assert either_bound.unfiltered == ["t1"]
    assert other_column.unfiltered == ["t1"]


def test_analysis_flags_wildcards_and_ambiguous_columns() -> None:
    star = _usage('SELECT * FROM "db"."silver_window"."t1"')
    qualified_star = _usage('SELECT a.* FROM "db"."silver_window"."t1" AS a')
    ambiguous = _usage(
        'SELECT x FROM "db"."silver_window"."t1" AS a JOIN "db"."silver_window"."t2" AS b ON a.k = b.k'
    )
    assert star.wildcards == [("t1", "*")]
    assert qualified_star.wildcards == [("t1", "*")]
    assert ambiguous.ambiguous == [("x", ("t1", "t2"))]


def test_analysis_follows_ctes_and_subqueries() -> None:
    usage = _usage(
        'WITH scoped AS (SELECT s.x, s.match_date FROM "db"."silver_window"."t1" AS s '
        "WHERE s.match_date >= DATE '2026-04-05' AND s.match_date <= DATE '2026-04-08') "
        "SELECT scoped.x, (SELECT max(u.y) FROM \"db\".\"silver_window\".\"t2\" AS u "
        "WHERE u.match_date >= DATE '2026-04-05' AND u.match_date <= DATE '2026-04-08') AS m "
        "FROM scoped"
    )
    assert dict(usage.columns) == {"t1": {"x", "match_date"}, "t2": {"y", "match_date"}}
    assert usage.unfiltered == []


# --------------------------------------------------------------------------- #
# The prefetch from a local Delta directory
# --------------------------------------------------------------------------- #
def _fixture_table(columns: list[str]) -> pa.Table:
    dates = [date for date, count in FIXTURE_DATES.items() for _ in range(count)]
    data: dict[str, list] = {
        column: [f"{column}-{index}" for index in range(len(dates))]
        for column in columns
        if column != "match_date"
    }
    data["match_date"] = [datetime.date.fromisoformat(date) for date in dates]
    return pa.table(data)


def _write_silver_directory(
    directory: Path, *, narrow: dict[str, list[str]] | None = None
) -> Path:
    """A local silver: every prefetched table with its columns, one never used, over FIXTURE_DATES.

    ``narrow`` gives some tables fewer columns (a table that lacks a column the prefetch reads).
    """
    for table, columns in prefetch.SILVER_WINDOW_COLUMNS.items():
        present = (narrow or {}).get(table, [*columns, "column_no_model_uses"])
        write_deltalake(
            str(directory / table), _fixture_table(present), partition_by=["match_date"]
        )
    return directory


@pytest.fixture(scope="module")
def silver_directory(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return _write_silver_directory(tmp_path_factory.mktemp("silver"))


@pytest.fixture
def connection():
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta")
    yield con
    con.close()


def _columns(con, table: str) -> list[str]:
    return [row[0] for row in con.execute(f"DESCRIBE silver_window.{table}").fetchall()]


def _dates(con, table: str) -> set[str]:
    rows = con.execute(f"SELECT DISTINCT match_date FROM silver_window.{table}").fetchall()
    return {row[0].isoformat() for row in rows}


def test_prefetch_creates_every_table_limited_to_the_window_and_the_columns(
    connection, silver_directory: Path
) -> None:
    results = prefetch.prefetch_silver_window(
        connection, prefetch.SilverWindowSource.directory(silver_directory), *WINDOW
    )
    assert {item.table for item in results} == EXPECTED_TABLES
    for table, columns in prefetch.SILVER_WINDOW_COLUMNS.items():
        assert _columns(connection, table) == list(columns), table
        assert _dates(connection, table) == {"2026-04-05", "2026-04-08"}, table
        count = connection.execute(f"SELECT count(*) FROM silver_window.{table}").fetchone()[0]
        assert count == ROWS_IN_WINDOW, table
    assert {item.table: item.rows for item in results} == dict.fromkeys(EXPECTED_TABLES, ROWS_IN_WINDOW)


def test_prefetch_keeps_the_values_of_the_silver_rows(connection, silver_directory: Path) -> None:
    prefetch.prefetch_silver_window(
        connection, prefetch.SilverWindowSource.directory(silver_directory), *WINDOW
    )
    # Rows 1 and 2 of the fixture are 2026-04-05, row 3 is 2026-04-08 (rows 0 and 4 are outside).
    got = connection.execute(
        "SELECT match_id FROM silver_window.round_events ORDER BY match_id"
    ).fetchall()
    assert got == [("match_id-1",), ("match_id-2",), ("match_id-3",)]


class _RecordingCursor:
    def __init__(self, inner, statements: list[str], gate: threading.Barrier | None) -> None:
        self._inner = inner
        self._statements = statements
        self._gate = gate

    def execute(self, sql: str, *args):
        self._statements.append(sql)
        if self._gate is not None and sql.startswith("CREATE OR REPLACE TABLE"):
            self._gate.wait(timeout=60)
        return self._inner.execute(sql, *args)


class _RecordingConnection:
    def __init__(self, inner, gate: threading.Barrier | None = None) -> None:
        self._inner = inner
        self._gate = gate
        self.statements: list[str] = []

    def execute(self, sql: str, *args):
        self.statements.append(sql)
        return self._inner.execute(sql, *args)

    def cursor(self) -> _RecordingCursor:
        return _RecordingCursor(self._inner.cursor(), self.statements, self._gate)


def test_each_silver_table_is_scanned_once_and_all_scans_run_at_the_same_time(
    connection, silver_directory: Path
) -> None:
    # The gate lets a table's scan start only when every table's scan has started: a prefetch
    # that read the tables one after another would never open it and time out.
    gate = threading.Barrier(len(EXPECTED_TABLES))
    recording = _RecordingConnection(connection, gate)
    prefetch.prefetch_silver_window(
        recording, prefetch.SilverWindowSource.directory(silver_directory), *WINDOW
    )
    scans = [sql for sql in recording.statements if "delta_scan" in sql]
    for table in EXPECTED_TABLES:
        location = f"delta_scan('{silver_directory.as_posix()}/{table}')"
        assert sum(location in sql for sql in scans) == 1, table
    assert len(scans) == len(EXPECTED_TABLES)


def test_prefetch_rerun_replaces_the_tables(connection, silver_directory: Path) -> None:
    source = prefetch.SilverWindowSource.directory(silver_directory)
    prefetch.prefetch_silver_window(connection, source, *WINDOW)
    prefetch.prefetch_silver_window(connection, source, *WINDOW)
    assert connection.execute("SELECT count(*) FROM silver_window.kill_events").fetchone()[0] == (
        ROWS_IN_WINDOW
    )
    prefetch.prefetch_silver_window(connection, source, "2026-04-09", "2026-04-09")
    assert _dates(connection, "kill_events") == {"2026-04-09"}
    assert connection.execute("SELECT count(*) FROM silver_window.kill_events").fetchone()[0] == 1


def test_prefetch_names_a_missing_local_table(connection, tmp_path: Path) -> None:
    directory = _write_silver_directory(tmp_path)
    shutil.rmtree(directory / "bomb_defuses")
    with pytest.raises(prefetch.PrefetchError, match="bomb_defuses"):
        prefetch.prefetch_silver_window(
            connection, prefetch.SilverWindowSource.directory(directory), *WINDOW
        )


def test_prefetch_failure_names_every_table_that_failed(connection, tmp_path: Path) -> None:
    directory = _write_silver_directory(
        tmp_path,
        narrow={
            "kill_events": ["match_id", "match_date"],
            "team_states": ["match_id", "match_date"],
        },
    )
    with pytest.raises(prefetch.PrefetchError) as failure:
        prefetch.prefetch_silver_window(
            connection, prefetch.SilverWindowSource.directory(directory), *WINDOW
        )
    message = str(failure.value)
    assert f"2 of {len(EXPECTED_TABLES)} tables" in message
    assert "kill_events:" in message and "team_states:" in message
    assert "round_events:" not in message


@pytest.mark.parametrize(
    "start, end",
    [("2026-04-05'; DROP TABLE x; --", "2026-04-08"), ("2026-04-05", "not-a-date")],
)
def test_prefetch_refuses_a_window_that_is_not_two_dates(start: str, end: str) -> None:
    source = prefetch.SilverWindowSource.directory("/silver")
    with pytest.raises(ValueError):
        prefetch.prefetch_select_sql("round_events", source, start, end)


def test_prefetch_into_database_leaves_the_tables_in_the_runs_duckdb_file(
    silver_directory: Path, tmp_path: Path
) -> None:
    database = tmp_path / "gold_run.duckdb"
    results = prefetch.prefetch_into_database(
        str(database),
        prefetch.SilverWindowSource.directory(silver_directory),
        *WINDOW,
        environ={},
    )
    assert {item.table for item in results} == EXPECTED_TABLES
    # The file is released and is the run's default catalog: a later process (dbt) opens it and
    # finds silver_window.<table> unqualified, as the compiled models name it.
    reopened = duckdb.connect(str(database))
    try:
        for table in EXPECTED_TABLES:
            count = reopened.execute(f'SELECT count(*) FROM "gold_run"."silver_window"."{table}"').fetchone()[0]
            assert count == ROWS_IN_WINDOW, table
    finally:
        reopened.close()


# --------------------------------------------------------------------------- #
# The source: lake or local directory
# --------------------------------------------------------------------------- #
def test_lake_source_is_the_silver_path_of_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (*CONTRACT_ENV, "SILVER_PREFIX"):
        monkeypatch.delenv(name, raising=False)
    for name, value in CONTRACT_ENV.items():
        monkeypatch.setenv(name, value)
    source = prefetch.SilverWindowSource.lake()
    assert source.table_path("kill_events") == "s3://contract-bucket/silver/kill_events"
    assert source.table_path("kill_events") == duckdb_paths.silver_delta_path("kill_events")
    monkeypatch.setenv("SILVER_PREFIX", "scratch/silver_copy")
    assert source.table_path("kill_events") == "s3://contract-bucket/scratch/silver_copy/kill_events"
    sql = prefetch.prefetch_select_sql("freeze_events", source, "2026-04-05", "2026-04-08")
    assert sql == (
        'SELECT "match_id", "map_partition", "round_num", "match_date", "tick", '
        '"is_aborted_instance", "is_post_round", "new_is_freezetime", "old_is_freezetime" '
        "FROM delta_scan('s3://contract-bucket/scratch/silver_copy/freeze_events') "
        "WHERE match_date >= DATE '2026-04-05' AND match_date <= DATE '2026-04-08'"
    )


def test_local_directory_source_reads_the_tables_under_the_directory() -> None:
    source = prefetch.SilverWindowSource.directory("/run/silver_window")
    assert source.table_path("kill_events") == "/run/silver_window/kill_events"


# --------------------------------------------------------------------------- #
# The driver runs the prefetch before the int models of every window
# --------------------------------------------------------------------------- #
def _load_driver():
    path = GOLD_ROOT / "scripts" / "rebuild_gold_v2_dbt_weekly.py"
    spec = importlib.util.spec_from_file_location("silver_prefetch_test_v2_driver", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


driver = _load_driver()

# Three windows: 2026-08-12..19, 08-20..27, 08-28..30.
RANGE = ["--start", "2026-08-12", "--end", "2026-08-30"]


def _run_driver(extra_cli: list[str], *, prefetch_effect=None, dbt_code: int = 0, split: bool = True):
    """Run the driver with dbt and the preflight stubbed; return (code, events, stderr).

    ``split``: two dbt processes per window (a Windows host) or one.
    """
    events: list[tuple] = []

    def fake_prefetch(window, environ) -> None:
        # The step gets the environment of the window's dbt process: the window dates are in it.
        assert environ["DBT_WINDOW_START_DATE"] == window.start_str
        assert environ["DBT_WINDOW_END_DATE"] == window.end_str
        events.append(("prefetch", window.start_str, window.end_str))
        if prefetch_effect is not None:
            raise prefetch_effect

    def fake_dbt(argv, *args, **kwargs) -> int:
        if "--exclude" in argv:
            phase = "int"
        elif argv[argv.index("--select") + 1] == "tag:gold_v2_terminal":
            phase = "terminal"
        else:
            phase = "both"
        events.append(("dbt", phase, kwargs["env"]["DBT_WINDOW_START_DATE"]))
        return dbt_code

    args = driver.build_arg_parser().parse_args([*RANGE, *extra_cli])
    err = io.StringIO()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(err),
        mock.patch.object(driver.legacy, "preflight", return_value=True),
        mock.patch.object(driver.legacy, "run_streamed", side_effect=fake_dbt),
        mock.patch.object(driver, "SPLIT_PHASE_PROCESSES", split),
    ):
        code = driver.run(args, argv=["rebuild_gold_v2_dbt_weekly.py"], prefetch=fake_prefetch)
    return code, events, err.getvalue()


def test_driver_prefetches_each_window_right_before_its_int_phase() -> None:
    code, events, _ = _run_driver([])
    assert code == 0
    assert events == [
        ("prefetch", "2026-08-12", "2026-08-19"),
        ("dbt", "int", "2026-08-12"),
        ("dbt", "terminal", "2026-08-12"),
        ("prefetch", "2026-08-20", "2026-08-27"),
        ("dbt", "int", "2026-08-20"),
        ("dbt", "terminal", "2026-08-20"),
        ("prefetch", "2026-08-28", "2026-08-30"),
        ("dbt", "int", "2026-08-28"),
        ("dbt", "terminal", "2026-08-28"),
    ]


def test_driver_prefetches_each_window_right_before_its_one_dbt_process() -> None:
    code, events, _ = _run_driver([], split=False)
    assert code == 0
    assert events == [
        ("prefetch", "2026-08-12", "2026-08-19"),
        ("dbt", "both", "2026-08-12"),
        ("prefetch", "2026-08-20", "2026-08-27"),
        ("dbt", "both", "2026-08-20"),
        ("prefetch", "2026-08-28", "2026-08-30"),
        ("dbt", "both", "2026-08-28"),
    ]


def test_driver_does_not_prefetch_for_a_terminal_only_run() -> None:
    code, events, _ = _run_driver(["--phase", "terminal"])
    assert code == 0
    assert [event[0] for event in events] == ["dbt", "dbt", "dbt"]


def test_driver_prefetches_for_an_int_only_run() -> None:
    code, events, _ = _run_driver(["--phase", "int"])
    assert code == 0
    assert [event[:2] for event in events] == [
        ("prefetch", "2026-08-12"),
        ("dbt", "int"),
        ("prefetch", "2026-08-20"),
        ("dbt", "int"),
        ("prefetch", "2026-08-28"),
        ("dbt", "int"),
    ]


def test_driver_stops_when_the_prefetch_fails() -> None:
    code, events, stderr = _run_driver([], prefetch_effect=prefetch.PrefetchError("no table x"))
    assert code == 1
    assert events == [("prefetch", "2026-08-12", "2026-08-19")]  # no dbt phase, no later window
    assert "silver window prefetch FAILED: PrefetchError: no table x" in stderr
    assert "--start 2026-08-12" in stderr  # the resume hint of every failed phase


def test_driver_reads_silver_from_the_lake_unless_a_directory_is_given() -> None:
    parser = driver.build_arg_parser()
    assert driver.silver_window_source(parser.parse_args([])) == prefetch.SilverWindowSource.lake()
    given = driver.silver_window_source(parser.parse_args(["--silver-source-dir", "/run/silver"]))
    assert given == prefetch.SilverWindowSource.directory("/run/silver")


def test_driver_prefetch_step_targets_the_dbt_duckdb_file_and_the_window() -> None:
    environ = {
        "DBT_DUCKDB_PATH": "/run/work/gold_dbt.duckdb",
        "DBT_WINDOW_START_DATE": "2026-08-12",
        "DBT_WINDOW_END_DATE": "2026-08-19",
    }
    args = driver.build_arg_parser().parse_args([*RANGE, "--silver-source-dir", "/run/silver"])
    window = driver.legacy.windows(args.start, args.end, args.window_days)[0]
    step = driver.make_silver_prefetch(args)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(
            driver,
            "prefetch_into_database",
            return_value=[prefetch.PrefetchedTable("round_events", 3, 0.5)],
        ) as into_database,
    ):
        step(window, environ)
    into_database.assert_called_once_with(
        "/run/work/gold_dbt.duckdb",
        prefetch.SilverWindowSource.directory("/run/silver"),
        "2026-08-12",
        "2026-08-19",
        environ=environ,
    )


def test_driver_prefetch_step_needs_the_dbt_duckdb_path(monkeypatch: pytest.MonkeyPatch) -> None:
    args = driver.build_arg_parser().parse_args(RANGE)
    window = driver.legacy.windows(args.start, args.end, args.window_days)[0]
    # The process environment is not consulted: the step reads the environment it is given.
    monkeypatch.setenv("DBT_DUCKDB_PATH", "/process/env.duckdb")
    with pytest.raises(prefetch.PrefetchError, match="DBT_DUCKDB_PATH"):
        driver.make_silver_prefetch(args)(window, {})


def test_driver_dry_run_names_the_silver_source_and_stays_offline() -> None:
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        code = driver.main([*RANGE, "--dry-run", "--silver-source-dir", "/run/silver"])
    assert code == 0
    assert "silver source   : /run/silver" in out.getvalue()
