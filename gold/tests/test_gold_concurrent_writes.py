"""Several gold tables written at the same time by dbt threads, in one dbt process.

Requirements (the gold window speed-up, "Fewer parses and concurrent terminal writes"):
- the terminal writes of different tables run concurrently and give the same tables as serial writes;
- a write that fails fails the run.

A small dbt project (one int model, four python terminals that write through ``write_gold_delta``
like the gold_v2 marts) is run with the v2 driver's own argv. Its terminals wait for each other
right before their write, so a concurrent run proves the four writes are in flight together: were
dbt to run them one after another, the wait would time out and the models would fail. Delta tables
live under pytest's ``tmp_path``: delta-rs treats a local path like the object store.
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import sys
import textwrap
import threading
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

GOLD_DIR = Path(__file__).resolve().parent.parent
if str(GOLD_DIR) not in sys.path:
    sys.path.insert(0, str(GOLD_DIR))

from gold_pipeline.delta_writer import acquire_write_lock, release_write_lock  # noqa: E402

V2_DRIVER_MODULE = "rebuild_gold_v2_dbt_weekly"
TABLES = {"fact_a": 1, "fact_b": 2, "fact_c": 3, "fact_d": 4}  # table -> its value factor
THREADS = len(TABLES)
# (match_date, match_id, value) of the int model: two days of one window.
INPUT_ROWS = [
    (dt.date(2026, 4, 5), 1, 10),
    (dt.date(2026, 4, 5), 2, 20),
    (dt.date(2026, 4, 6), 3, 30),
]
WINDOW_PREDICATE = "match_date >= DATE '2026-04-05' AND match_date <= DATE '2026-04-06'"


def _load_driver():
    if V2_DRIVER_MODULE in sys.modules:
        return sys.modules[V2_DRIVER_MODULE]
    path = GOLD_DIR / "scripts" / f"{V2_DRIVER_MODULE}.py"
    spec = importlib.util.spec_from_file_location(V2_DRIVER_MODULE, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[V2_DRIVER_MODULE] = module
    spec.loader.exec_module(module)
    return module


v2_driver = _load_driver()


def _terminal_source(table: str, factor: int) -> str:
    return textwrap.dedent(
        f"""\
        import os

        import gold_write_meeting
        from gold_pipeline.delta_writer import relation_to_arrow, write_gold_delta
        from gold_pipeline.model_bootstrap import registered_refs


        def model(dbt, con):
            dbt.config(materialized="table", tags=["gold_v2_terminal"])
            refs = {{"rows": dbt.ref("int_match_rows")}}
            with registered_refs(con, "_{table}_", refs):
                rows = relation_to_arrow(
                    con.sql(
                        "SELECT match_date, match_id, value * {factor} AS value "
                        "FROM _{table}_rows ORDER BY match_id"
                    )
                )
                gold_write_meeting.wait_for_the_other_writers()
                write_gold_delta(
                    rows,
                    os.path.join(os.environ["FIXTURE_DELTA_DIR"], "{table}"),
                    "{WINDOW_PREDICATE}",
                    storage_options={{}},
                    lock_dir=os.environ["FIXTURE_LOCK_DIR"],
                    model_name="{table}",
                )
            return rows
        """
    )


class Project:
    """The fixture dbt project and its runs, one Delta directory per name."""

    def __init__(self, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.root = root
        self.monkeypatch = monkeypatch
        self.locks = root / "locks"
        models = root / "project" / "models"
        models.mkdir(parents=True)
        (root / "project" / "dbt_project.yml").write_text(
            textwrap.dedent(
                """\
                name: concurrent_writes
                version: "1.0.0"
                config-version: 2
                profile: concurrent_writes
                model-paths: ["models"]
                models:
                  concurrent_writes:
                    +materialized: table
                    +tags: [gold_v2]
                """
            ),
            encoding="utf-8",
        )
        (root / "profiles.yml").write_text(
            textwrap.dedent(
                f"""\
                concurrent_writes:
                  target: duckdb
                  outputs:
                    duckdb:
                      type: duckdb
                      path: "{(root / 'chain.duckdb').as_posix()}"
                      threads: 1
                """
            ),
            encoding="utf-8",
        )
        values = ", ".join(
            f"(DATE '{day}', {match_id}, {value})" for day, match_id, value in INPUT_ROWS
        )
        (models / "int_match_rows.sql").write_text(
            f"SELECT * FROM (VALUES {values}) AS t(match_date, match_id, value)\n",
            encoding="utf-8",
        )
        for table, factor in TABLES.items():
            (models / f"{table}.py").write_text(
                _terminal_source(table, factor), encoding="utf-8"
            )

    def run(self, delta_name: str, *, threads: int):
        """One window of the chain in one dbt process; return (success, {model: status})."""
        from dbt.cli.main import dbtRunner

        meeting = threading.Barrier(threads, timeout=60) if threads > 1 else None
        self.monkeypatch.setitem(
            sys.modules,
            "gold_write_meeting",
            SimpleNamespace(
                wait_for_the_other_writers=(lambda: None) if meeting is None else meeting.wait
            ),
        )
        self.monkeypatch.setenv("FIXTURE_DELTA_DIR", str(self.root / delta_name))
        self.monkeypatch.setenv("FIXTURE_LOCK_DIR", str(self.locks))
        window = v2_driver.legacy.windows(
            v2_driver.legacy.parse_date("2026-04-05"),
            v2_driver.legacy.parse_date("2026-04-06"),
            7,
        )[0]
        argv = v2_driver.build_dbt_v2_argv(
            window,
            phase=v2_driver.PHASE_BOTH,
            test_each_window=False,
            threads=threads,
            dbt_exe="dbt",
            target="duckdb",
        )[1:]
        result = dbtRunner().invoke(
            [
                *argv,
                "--project-dir", str(self.root / "project"),
                "--profiles-dir", str(self.root),
                "--target-path", str(self.root / "target"),
                "--log-path", str(self.root / "logs"),
            ]
        )
        assert result.result is not None, result.exception
        return result.success, {r.node.name: str(r.status) for r in result.result.results}

    def table(self, delta_name: str, table: str) -> pa.Table:
        data = DeltaTable(str(self.root / delta_name / table)).to_pyarrow_table()
        return data.select(sorted(data.column_names)).sort_by("match_id")


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Project:
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    return Project(tmp_path, monkeypatch)


def _expected(factor: int) -> list[dict]:
    return [
        {"match_date": day, "match_id": match_id, "value": value * factor}
        for day, match_id, value in INPUT_ROWS
    ]


def test_concurrent_writes_of_several_tables_equal_serial_writes(project: Project) -> None:
    success, statuses = project.run("serial", threads=1)
    assert success, statuses
    success, statuses = project.run("concurrent", threads=THREADS)
    assert success, statuses

    for table, factor in TABLES.items():
        concurrent = project.table("concurrent", table)
        assert concurrent.to_pylist() == _expected(factor), table
        assert concurrent.equals(project.table("serial", table)), table
        metadata = DeltaTable(str(project.root / "concurrent" / table)).metadata()
        assert metadata.partition_columns == ["match_date"], table

    # A rerun of the window writes over the existing tables, again at the same time.
    success, statuses = project.run("concurrent", threads=THREADS)
    assert success, statuses
    for table, factor in TABLES.items():
        assert project.table("concurrent", table).to_pylist() == _expected(factor), table


def test_a_failing_writer_fails_the_run_and_leaves_no_lock(project: Project) -> None:
    # fact_b exists with another schema, so its strict write is refused.
    other_schema = pa.table(
        {"match_date": pa.array([dt.date(2026, 4, 5)], pa.date32()), "other": ["kept"]}
    )
    write_deltalake(
        str(project.root / "out" / "fact_b"), other_schema, partition_by=["match_date"]
    )

    success, statuses = project.run("out", threads=THREADS)

    assert not success
    assert statuses["fact_b"] == "error"
    assert DeltaTable(str(project.root / "out" / "fact_b")).to_pyarrow_table().column(
        "other"
    ).to_pylist() == ["kept"]
    # The other writers were in flight with the failing one and finished their own tables.
    for table, factor in TABLES.items():
        if table != "fact_b":
            assert statuses[table] == "success"
            assert project.table("out", table).to_pylist() == _expected(factor), table
    release_write_lock(acquire_write_lock(str(project.locks / "fact_b.delta.lock"), timeout_s=0))
