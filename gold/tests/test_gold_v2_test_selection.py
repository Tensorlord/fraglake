"""The gold_v2 driver runs only tests whose parents the chain builds.

A window of the gold_v2 chain is one dbt process that builds ``+tag:gold_v2``.
On a Windows host it is two: the int phase builds ``+tag:gold_v2`` minus the
terminals, then the terminal phase builds the terminals against the same DuckDB
file. Spec A (data-quality follow-ups):

* no process runs a test of a model the chain does not build (the legacy gold
  marts are never built, so their tests must not run);
* every test whose parents the chain builds still runs, among them the
  terminal DQ test ``dq_team_id_in_match_teams``.

``dbt ls`` lists what the driver's own argv selects, offline: ``dbt parse``
opens no connection, and the lake contract is fake. The ``ls`` argv is the
driver's ``build`` argv with the verb swapped and ``--threads`` dropped
(``ls`` has no such option).
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import sys
from pathlib import Path

import pytest

GOLD_ROOT = Path(__file__).resolve().parents[1]
V2_DRIVER_MODULE = "rebuild_gold_v2_dbt_weekly"
V2_DRIVER_PATH = GOLD_ROOT / "scripts" / f"{V2_DRIVER_MODULE}.py"

# The shared object-storage contract (the OVH_S3_* variables, docs/development.md); fake values.
CONTRACT_ENV = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "FAKE-ACCESS-KEY-FOR-TEST-ONLY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKE-SECRET-KEY-FOR-TEST-ONLY",
    "OVH_S3_BUCKET": "contract-bucket",
    "OVH_S3_REGION": "waw",
}
TERMINAL_DQ_TEST = "test.gold_layer.dq_team_id_in_match_teams"
PHASES = ("int", "terminal")


def _load_driver():
    if V2_DRIVER_MODULE in sys.modules:
        return sys.modules[V2_DRIVER_MODULE]
    spec = importlib.util.spec_from_file_location(V2_DRIVER_MODULE, V2_DRIVER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[V2_DRIVER_MODULE] = module
    spec.loader.exec_module(module)
    return module


v2_driver = _load_driver()


def _build_argv(phase: str) -> list[str]:
    """The driver's per-window ``dbt build`` argv for ``phase``."""
    window = v2_driver.legacy.windows(
        v2_driver.legacy.parse_date("2026-08-12"),
        v2_driver.legacy.parse_date("2026-08-12"),
        7,
    )[0]
    build = v2_driver.build_dbt_v2_argv(
        window,
        phase=phase,
        test_each_window=True,
        threads=1,
        dbt_exe="dbt",
        target="duckdb",
    )
    assert build[1] == "build"
    return build


def _ls_argv(phase: str, indirect_selection: str | None = None) -> list[str]:
    """The driver's per-window build argv for ``phase`` as a ``dbt ls`` argv.

    ``indirect_selection`` replaces the driver's mode, for the comparison with
    dbt's default.
    """
    build = _build_argv(phase)
    argv = ["ls"]
    rest = iter(build[2:])
    for token in rest:
        if token == "--threads":
            next(rest)
            continue
        argv.append(token)
    if indirect_selection is not None:
        argv[argv.index("--indirect-selection") + 1] = indirect_selection
    return argv


class Selection:
    """One phase's ``dbt ls`` result: the nodes it builds and its tests' parents."""

    def __init__(self, rows: list[dict]) -> None:
        self.built = {
            row["unique_id"] for row in rows if row["resource_type"] != "test"
        }
        self.test_parents = {
            row["unique_id"]: set(row["depends_on"]["nodes"])
            for row in rows
            if row["resource_type"] == "test"
        }


@pytest.fixture(scope="module")
def dbt_ls(tmp_path_factory: pytest.TempPathFactory):
    """Parse the project once (offline) and return ``ls(argv) -> Selection``."""
    from dbt.cli.main import dbtRunner

    tmp_path = tmp_path_factory.mktemp("gold_v2_test_selection")
    profiles_dir = tmp_path / "profiles"
    profiles_dir.mkdir()
    shutil.copy(GOLD_ROOT / "profiles.yml.example", profiles_dir / "profiles.yml")
    common = [
        "--project-dir", str(GOLD_ROOT),
        "--profiles-dir", str(profiles_dir),
        "--target-path", str(tmp_path / "target"),
    ]
    with pytest.MonkeyPatch.context() as mp:
        mp.delenv("SILVER_PREFIX", raising=False)
        mp.delenv("GOLD_V2_BUCKET", raising=False)
        for key, value in CONTRACT_ENV.items():
            mp.setenv(key, value)
        mp.setenv("DBT_TARGET", "duckdb")
        mp.setenv("DBT_DUCKDB_PATH", str(tmp_path / "unused.duckdb"))

        # Some tests' parents depend on the window being set (the legacy
        # gold_*_window_replacement_idempotent tests ref their models only then).
        # The parse renders that windowed branch whatever the environment holds
        # (macros/gold_window.sql), so it needs no window of its own: it is the
        # parse the driver's dbt processes use.
        for name in ("DBT_WINDOW_START_DATE", "DBT_WINDOW_END_DATE"):
            mp.delenv(name, raising=False)
        parsed = dbtRunner().invoke(
            ["parse", "--quiet", *common, "--target", "duckdb"]
        )
        assert parsed.success, parsed.exception
        runner = dbtRunner(manifest=parsed.result)

        def ls(argv: list[str]) -> Selection:
            result = runner.invoke(
                [
                    *argv,
                    *common,
                    "--output", "json",
                    "--output-keys", "unique_id", "resource_type", "depends_on",
                ]
            )
            assert result.success, result.exception
            return Selection([json.loads(line) for line in result.result])

        yield ls


@pytest.fixture(scope="module")
def phases(dbt_ls) -> dict[str, Selection]:
    return {phase: dbt_ls(_ls_argv(phase)) for phase in PHASES}


def _available(phases: dict[str, Selection], phase: str) -> set[str]:
    """Nodes present when ``phase`` runs its tests: the int phase's own nodes;
    for the terminal phase also everything the int phase built in the same
    window (same DuckDB file)."""
    if phase == "int":
        return phases["int"].built
    return phases["int"].built | phases["terminal"].built


@pytest.mark.parametrize("phase", PHASES)
def test_every_selected_test_reads_only_nodes_the_chain_built(phases, phase) -> None:
    available = _available(phases, phase)
    unbuilt = {
        test: sorted(parents - available)
        for test, parents in phases[phase].test_parents.items()
        if parents - available
    }
    assert unbuilt == {}


def test_the_one_process_of_a_window_runs_what_both_phases_run(dbt_ls, phases) -> None:
    both = dbt_ls(_ls_argv("both"))

    assert both.built == phases["int"].built | phases["terminal"].built
    # No test of either phase is lost, and no test reads a node the chain does not build.
    assert set(both.test_parents) >= set(phases["int"].test_parents) | set(
        phases["terminal"].test_parents
    )
    assert {
        test: sorted(parents - both.built)
        for test, parents in both.test_parents.items()
        if parents - both.built
    } == {}
    eager = dbt_ls(_ls_argv("both", indirect_selection="eager"))
    assert set(both.test_parents) == {
        test for test, parents in eager.test_parents.items() if parents <= both.built
    }


def test_terminal_dq_test_runs_in_the_terminal_phase(phases) -> None:
    assert TERMINAL_DQ_TEST in phases["terminal"].test_parents
    assert TERMINAL_DQ_TEST not in phases["int"].test_parents


@pytest.mark.parametrize("phase", PHASES)
def test_no_buildable_test_is_dropped(dbt_ls, phases, phase) -> None:
    # dbt's default (eager) selects a superset: every test with any parent
    # selected. The driver's selection must be exactly those of them whose
    # parents are all present, so no gold_v2 test is lost.
    eager = dbt_ls(_ls_argv(phase, indirect_selection="eager"))
    available = _available(phases, phase)
    runnable = {
        test for test, parents in eager.test_parents.items() if parents <= available
    }
    assert set(phases[phase].test_parents) == runnable
