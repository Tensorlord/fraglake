"""Guard tests for the gold_v2 build chain.

These tests are CI-safe: no dbt, no DuckDB, no storage. They statically pin
the build-chain wiring so a later edit cannot silently break the isolation or
the mandated build recipe:

1. Tag scoping (AC1): dbt_project.yml tags marts/gold -> ``gold`` and
   marts/gold_v2 -> ``gold_v2`` ONLY, and the marts/ level itself carries no
   ``+tags`` (dbt merges tags hierarchically — a marts-level ``gold`` tag
   would leak onto every gold_v2 model and let the legacy ``+tag:gold``
   driver select them).
2. Parallel prefix (AC1/DD18): ``gold_v2_delta_path`` defaults to the
   contract bucket (``OVH_S3_BUCKET``, no literal default) + the
   ``warehouse/gold_v2`` prefix and can never resolve to the frozen
   ``warehouse/gold/`` prefix via env defaults.
3. Driver scoping (AC1): the v2 driver's selector is exactly ``+tag:gold_v2``
   and its per-window argv never carries ``--full-refresh``.
4. Build recipe (AC2): every gold_v2 python model calls
   ``require_window_dates()`` -> ``registered_refs()`` ->
   ``relation_to_arrow()`` -> ``write_gold_delta(replace_predicate=... on the
   match_date window)``; never ``.arrow().read_all()``;
   storage options from ``delta_writer.get_storage_options`` (the shared lake
   contract, DD18).
5. DuckDB dialect (AC2): no ``max_by(``/``min_by(`` in gold_v2 models
   (``arg_max``/``arg_min`` are the DuckDB forms).
6. Processes of a window: the driver builds every window in one dbt
   process; on a Windows host in two (int subset with ``--exclude
   tag:gold_v2_terminal``, then terminal-only with bare
   ``tag:gold_v2_terminal``), and every gold_v2 python model carries the
   ``gold_v2_terminal`` tag so the exclude can never miss one.
7. dbt threads come from ``--threads`` or ``DBT_THREADS``, else one.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import re
import sys
import unittest
from pathlib import Path
from unittest import mock

import yaml

GOLD_ROOT = Path(__file__).resolve().parents[1]
DBT_PROJECT_YML = GOLD_ROOT / "dbt_project.yml"
GOLD_V2_MODELS_DIR = GOLD_ROOT / "models" / "marts" / "gold_v2"
LEGACY_DRIVER_PATH = GOLD_ROOT / "scripts" / "rebuild_gold_dbt_weekly.py"
V2_DRIVER_PATH = GOLD_ROOT / "scripts" / "rebuild_gold_v2_dbt_weekly.py"

LEGACY_GOLD_PREFIX = "warehouse/gold"
LAKE_ENV = {
    "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
    "OVH_S3_ACCESS_KEY_ID": "FAKE-ACCESS-KEY-FOR-TEST-ONLY",
    "OVH_S3_SECRET_ACCESS_KEY": "FAKE-SECRET-KEY-FOR-TEST-ONLY",
    "OVH_S3_BUCKET": "contract-bucket",
    "OVH_S3_REGION": "waw",
}


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


# Import the shared path helpers and both drivers (scripts/ is not a package;
# the v2 driver self-adds its dir to sys.path before importing the legacy one).
duckdb_paths = _load_module(
    "duckdb_paths", GOLD_ROOT / "gold_pipeline" / "duckdb_paths.py"
)
legacy_driver = _load_module("rebuild_gold_dbt_weekly", LEGACY_DRIVER_PATH)
v2_driver = _load_module("rebuild_gold_v2_dbt_weekly", V2_DRIVER_PATH)


# Python models that copy platform database reference tables (no silver read, no Delta write): not terminal marts.
PLATFORM_PG_MIRROR_PREFIX = "platform_pg_"


def _split_processes(test: unittest.TestCase, split: bool) -> None:
    """Run ``test`` as on a host that splits a window into two dbt processes (Windows), or not."""
    patcher = mock.patch.object(v2_driver, "SPLIT_PHASE_PROCESSES", split)
    patcher.start()
    test.addCleanup(patcher.stop)


def _v2_mirror_files():
    return sorted(GOLD_V2_MODELS_DIR.glob(f"{PLATFORM_PG_MIRROR_PREFIX}*.py"))


# Python models that hold no window: every run replaces the whole table with rows read at write
# time, safe against a second run (held_maps lists every held map of the lake).
WHOLE_TABLE_MODELS = {"held_maps.py"}


def _v2_model_files():
    py_models = [
        path
        for path in sorted(GOLD_V2_MODELS_DIR.glob("*.py"))
        if not path.name.startswith(PLATFORM_PG_MIRROR_PREFIX)
    ]
    sql_models = sorted(GOLD_V2_MODELS_DIR.glob("*.sql"))
    return py_models, sql_models


def _forbidden_arrow_calls(src: str) -> list[str]:
    """Return descriptions of deadlock-prone Arrow output CALLS.

    AST-based: flags ``X.arrow().read_all(...)`` and any ``fetch_arrow_table``
    call. Docstrings/comments mentioning the ban are not calls and don't trip
    this — only executable code does.
    """
    import ast

    hits: list[str] = []
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr == "fetch_arrow_table":
            hits.append(f"fetch_arrow_table(...) at line {node.lineno}")
        if (
            isinstance(func, ast.Attribute)
            and func.attr == "read_all"
            and isinstance(func.value, ast.Call)
            and isinstance(func.value.func, ast.Attribute)
            and func.value.func.attr == "arrow"
        ):
            hits.append(f".arrow().read_all(...) at line {node.lineno}")
    return hits


def _dbt_config_tags(src: str) -> list[str]:
    """Return the literal tags list from the model's ``dbt.config(tags=[...])``
    call (AST-based; empty list when no tags kwarg is present)."""
    import ast

    tree = ast.parse(src)
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (isinstance(func, ast.Attribute) and func.attr == "config"):
            continue
        for kw in node.keywords:
            if kw.arg == "tags" and isinstance(kw.value, ast.List):
                return [
                    elt.value
                    for elt in kw.value.elts
                    if isinstance(elt, ast.Constant)
                ]
    return []


class DbtProjectTagScopingTests(unittest.TestCase):
    """AC1: gold_v2 is tag-isolated from the frozen legacy layer."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.project = yaml.safe_load(DBT_PROJECT_YML.read_text(encoding="utf-8"))

    def test_marts_level_carries_no_tags(self) -> None:
        """A marts/-level +tags would merge onto gold_v2 models (dbt tag
        merge), letting +tag:gold select them. It must stay absent."""
        marts_cfg = self.project["models"]["gold_layer"]["marts"]
        self.assertNotIn(
            "+tags",
            marts_cfg,
            "marts/ must not set +tags: dbt merges tags hierarchically, so a "
            "marts-level 'gold' tag would leak onto gold_v2 models and the "
            "legacy +tag:gold driver would select them.",
        )

    def test_legacy_gold_subdir_keeps_gold_tag_and_schema(self) -> None:
        gold_cfg = self.project["models"]["gold_layer"]["marts"]["gold"]
        self.assertEqual(gold_cfg["+tags"], ["gold"])
        self.assertEqual(gold_cfg["+schema"], "gold")

    def test_gold_v2_subdir_has_gold_v2_tag_and_schema(self) -> None:
        v2_cfg = self.project["models"]["gold_layer"]["marts"]["gold_v2"]
        self.assertEqual(v2_cfg["+tags"], ["gold_v2"])
        self.assertEqual(v2_cfg["+schema"], "gold_v2")


class GoldV2PathTests(unittest.TestCase):
    """AC1/DD18: parallel prefix; the bucket comes from the lake contract."""

    def test_default_path_is_contract_bucket_parallel_prefix(self) -> None:
        with mock.patch.dict(duckdb_paths.os.environ, LAKE_ENV, clear=True):
            path = duckdb_paths.gold_v2_delta_path("fact_player_round")
        self.assertEqual(path, "s3://contract-bucket/warehouse/gold_v2/fact_player_round")

    def test_default_never_legacy_prefix(self) -> None:
        with mock.patch.dict(duckdb_paths.os.environ, LAKE_ENV, clear=True):
            path = duckdb_paths.gold_v2_delta_path("anything")
        self.assertNotIn(f"{LEGACY_GOLD_PREFIX}/", path)

    def test_env_overrides(self) -> None:
        env = {
            **LAKE_ENV,
            "GOLD_V2_BUCKET": "scratch-bucket",
            "GOLD_V2_PREFIX": "warehouse/gold_v2_scratch",
        }
        with mock.patch.dict(duckdb_paths.os.environ, env, clear=True):
            path = duckdb_paths.gold_v2_delta_path("t")
        self.assertEqual(path, "s3://scratch-bucket/warehouse/gold_v2_scratch/t")

    def test_contract_bucket_is_the_second_source(self) -> None:
        with mock.patch.dict(duckdb_paths.os.environ, LAKE_ENV, clear=True):
            self.assertEqual(duckdb_paths.gold_v2_bucket(), "contract-bucket")

    def test_unset_contract_has_no_default_bucket(self) -> None:
        with mock.patch.dict(duckdb_paths.os.environ, {}, clear=True):
            with self.assertRaisesRegex(Exception, "OVH_S3_"):
                duckdb_paths.gold_v2_bucket()

    def test_legacy_gold_path_helper_follows_the_contract_bucket(self) -> None:
        with mock.patch.dict(duckdb_paths.os.environ, LAKE_ENV, clear=True):
            path = duckdb_paths.gold_delta_path("gold_economy_round")
        self.assertEqual(
            path, "s3://contract-bucket/warehouse/gold/gold_economy_round"
        )


class V2DriverScopingTests(unittest.TestCase):
    """AC1: the v2 driver selects +tag:gold_v2 ONLY."""

    def test_selector_is_gold_v2_full_lineage(self) -> None:
        self.assertEqual(v2_driver.BUILD_SELECTOR, "+tag:gold_v2")

    def test_window_argv_carries_v2_selector_and_no_full_refresh(self) -> None:
        window = legacy_driver.windows(
            legacy_driver.parse_date("2026-08-12"),
            legacy_driver.parse_date("2026-08-12"),
            7,
        )[0]
        argv = v2_driver.build_dbt_v2_argv(
            window,
            phase="int",
            test_each_window=True,
            threads=1,
            dbt_exe="dbt",
            target="duckdb",
        )
        self.assertIn("+tag:gold_v2", argv)
        self.assertNotIn("--full-refresh", argv)
        self.assertIn("--threads", argv)
        self.assertEqual(argv[argv.index("--threads") + 1], "1")
        # The window is not on the command line: it travels in the environment.
        self.assertNotIn("--vars", argv)

    def test_only_a_windows_host_splits_a_window_into_two_processes(self) -> None:
        self.assertEqual(v2_driver.SPLIT_PHASE_PROCESSES, sys.platform == "win32")

    def test_dry_run_offline(self) -> None:
        code = v2_driver.main(
            ["--start", "2026-08-12", "--end", "2026-08-12", "--dry-run"]
        )
        self.assertEqual(code, 0)


class V2DriverThreadCountTests(unittest.TestCase):
    """The dbt thread count is the operator's: ``--threads``, else ``DBT_THREADS``, else one."""

    def _threads(self, argv: list[str], *, environ: dict[str, str]) -> int:
        with (
            mock.patch.dict("os.environ", environ, clear=True),
            mock.patch.object(v2_driver, "run", return_value=0) as run_mock,
        ):
            v2_driver.main([*argv, "--dry-run"])
        return run_mock.call_args.args[0].threads

    def test_without_option_and_variable_the_run_is_serial(self) -> None:
        self.assertEqual(self._threads([], environ={}), 1)

    def test_the_variable_sets_the_threads(self) -> None:
        self.assertEqual(self._threads([], environ={"DBT_THREADS": "4"}), 4)

    def test_the_option_wins_over_the_variable(self) -> None:
        self.assertEqual(self._threads(["--threads", "8"], environ={"DBT_THREADS": "4"}), 8)

    def test_a_count_that_is_no_positive_number_is_refused(self) -> None:
        for argv, environ in (
            (["--threads", "0"], {}),
            (["--threads", "four"], {}),
            ([], {"DBT_THREADS": "0"}),
            ([], {"DBT_THREADS": ""}),
        ):
            with self.subTest(argv=argv, environ=environ):
                with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                    self._threads(argv, environ=environ)

    def test_the_count_reaches_dbt(self) -> None:
        args = v2_driver.build_arg_parser().parse_args(
            ["--start", "2026-08-12", "--end", "2026-08-12", "--threads", "4"]
        )
        with mock.patch.object(v2_driver.legacy, "run_streamed", return_value=0) as run_mock:
            v2_driver.run(args, argv=["rebuild_gold_v2_dbt_weekly.py"])
        for call in run_mock.call_args_list:
            argv = call.args[0]
            self.assertEqual(argv[argv.index("--threads") + 1], "4")


class V2DriverOneProcessTests(unittest.TestCase):
    """Where the Windows crash does not occur, one dbt process builds a whole window."""

    RANGE = ["--start", "2026-08-12", "--end", "2026-08-30"]  # 3 windows

    def setUp(self) -> None:
        _split_processes(self, False)

    def _run(self, extra_cli=(), *, codes=None):
        args = v2_driver.build_arg_parser().parse_args([*self.RANGE, *extra_cli])
        results = iter(codes or [])
        with (
            contextlib.redirect_stderr(io.StringIO()),
            mock.patch.object(
                v2_driver.legacy,
                "run_streamed",
                side_effect=lambda *a, **k: next(results, 0),
            ) as run_mock,
        ):
            code = v2_driver.run(args, argv=["rebuild_gold_v2_dbt_weekly.py"])
        return code, run_mock

    def test_one_process_per_window_builds_the_whole_lineage(self) -> None:
        code, run_mock = self._run()
        self.assertEqual(code, 0)
        self.assertEqual(run_mock.call_count, 3)
        for call in run_mock.call_args_list:
            argv = call.args[0]
            self.assertEqual(argv[argv.index("--select") + 1], "+tag:gold_v2")
            self.assertNotIn("--exclude", argv)
            self.assertNotIn("--full-refresh", argv)

    def test_the_process_selects_tests_buildable(self) -> None:
        _, run_mock = self._run(["--test-each-window"])
        for call in run_mock.call_args_list:
            argv = call.args[0]
            self.assertEqual(argv[1], "build")
            self.assertEqual(argv[argv.index("--indirect-selection") + 1], "buildable")

    def test_a_failed_process_fails_the_run_and_stops_later_windows(self) -> None:
        code, run_mock = self._run(codes=[0, 1])
        self.assertEqual(code, 1)
        self.assertEqual(run_mock.call_count, 2)

    def test_schema_evolution_reaches_the_first_window_only(self) -> None:
        _, run_mock = self._run(["--schema-evolution", "fact_trade=merge"])
        self.assertEqual(
            [c.kwargs["env"].get("GOLD_SCHEMA_EVOLUTION") for c in run_mock.call_args_list],
            ["fact_trade=merge", None, None],
        )

    def test_one_half_of_a_window_can_still_be_run_alone(self) -> None:
        _, run_mock = self._run(["--phase", "terminal"])
        for call in run_mock.call_args_list:
            argv = call.args[0]
            self.assertEqual(argv[argv.index("--select") + 1], "tag:gold_v2_terminal")
        _, run_mock = self._run(["--phase", "int"])
        for call in run_mock.call_args_list:
            argv = call.args[0]
            self.assertEqual(argv[argv.index("--exclude") + 1], "tag:gold_v2_terminal")


class V2DriverTwoPhaseTests(unittest.TestCase):
    """On a Windows host the driver must build every window in TWO dbt processes —
    the int subset first (terminals excluded), then the terminal (python) models
    alone. A python terminal sharing a process with the full int set
    deterministically SIGSEGVs post-write there (repro matrix, 4/4), so
    these pins are load-bearing, not stylistic."""

    def setUp(self) -> None:
        _split_processes(self, True)

    def _window(self):
        return legacy_driver.windows(
            legacy_driver.parse_date("2026-08-12"),
            legacy_driver.parse_date("2026-08-12"),
            7,
        )[0]

    def test_terminal_tag_constant(self) -> None:
        self.assertEqual(v2_driver.GOLD_V2_TERMINAL_TAG, "tag:gold_v2_terminal")

    def test_int_phase_argv_selects_full_lineage_and_excludes_terminals(self) -> None:
        argv = v2_driver.build_dbt_v2_argv(
            self._window(),
            phase="int",
            test_each_window=False,
            threads=1,
            dbt_exe="dbt",
            target="duckdb",
        )
        self.assertEqual(argv[argv.index("--select") + 1], "+tag:gold_v2")
        self.assertEqual(
            argv[argv.index("--exclude") + 1], "tag:gold_v2_terminal"
        )
        self.assertNotIn("--full-refresh", argv)
        self.assertEqual(argv[argv.index("--threads") + 1], "1")

    def test_terminal_phase_argv_selects_only_terminals_bare_tag(self) -> None:
        argv = v2_driver.build_dbt_v2_argv(
            self._window(),
            phase="terminal",
            test_each_window=False,
            threads=1,
            dbt_exe="dbt",
            target="duckdb",
        )
        # Bare tag, NO leading '+': the ints are already materialized by the
        # int phase into the same DuckDB file; pulling ancestors here would
        # rebuild the int set inside the terminal process — the exact
        # shared-process condition the two-phase split removes.
        self.assertEqual(
            argv[argv.index("--select") + 1], "tag:gold_v2_terminal"
        )
        self.assertNotIn("--exclude", argv)
        self.assertNotIn("--full-refresh", argv)
        self.assertEqual(argv[argv.index("--threads") + 1], "1")
        self.assertNotIn("--vars", argv)

    def test_build_selects_tests_buildable_in_both_phases(self) -> None:
        # dbt's default eager selection pulls legacy-mart tests that
        # share a parent with the gold_v2 lineage into the int phase; they read
        # legacy tables this driver never builds.
        for phase in ("int", "terminal"):
            with self.subTest(phase=phase):
                argv = v2_driver.build_dbt_v2_argv(
                    self._window(),
                    phase=phase,
                    test_each_window=True,
                    threads=1,
                    dbt_exe="dbt",
                    target="duckdb",
                )
                self.assertEqual(argv[1], "build")
                self.assertEqual(
                    argv[argv.index("--indirect-selection") + 1], "buildable"
                )

    def test_run_without_tests_has_no_indirect_selection(self) -> None:
        for phase in ("int", "terminal"):
            with self.subTest(phase=phase):
                argv = v2_driver.build_dbt_v2_argv(
                    self._window(),
                    phase=phase,
                    test_each_window=False,
                    threads=1,
                    dbt_exe="dbt",
                    target="duckdb",
                )
                self.assertEqual(argv[1], "run")
                self.assertNotIn("--indirect-selection", argv)

    def test_unknown_phase_rejected(self) -> None:
        with self.assertRaises(ValueError):
            v2_driver.build_dbt_v2_argv(
                self._window(),
                phase="sideways",
                test_each_window=False,
                threads=1,
                dbt_exe="dbt",
                target="duckdb",
            )
        with self.assertRaises(ValueError):
            v2_driver.phases_for("sideways")

    def _run_with_mocks(self, extra_cli: list[str]):
        args = v2_driver.build_arg_parser().parse_args(
            ["--start", "2026-08-12", "--end", "2026-08-12", *extra_cli]
        )
        with (
            mock.patch.object(v2_driver.legacy, "preflight", return_value=True),
            mock.patch.object(
                v2_driver.legacy, "run_streamed", return_value=0
            ) as run_mock,
        ):
            code = v2_driver.run(args, argv=["rebuild_gold_v2_dbt_weekly.py"])
        return code, run_mock

    def test_default_run_executes_two_processes_per_window(self) -> None:
        code, run_mock = self._run_with_mocks([])
        self.assertEqual(code, 0)
        self.assertEqual(run_mock.call_count, 2)
        int_argv = run_mock.call_args_list[0].args[0]
        terminal_argv = run_mock.call_args_list[1].args[0]
        # Order is load-bearing: int phase materializes the ints the terminal
        # phase then reads from the same DuckDB file.
        self.assertEqual(int_argv[int_argv.index("--select") + 1], "+tag:gold_v2")
        self.assertIn("--exclude", int_argv)
        self.assertEqual(
            terminal_argv[terminal_argv.index("--select") + 1],
            "tag:gold_v2_terminal",
        )

    def test_phase_flag_composable(self) -> None:
        code, run_mock = self._run_with_mocks(["--phase", "int"])
        self.assertEqual(code, 0)
        self.assertEqual(run_mock.call_count, 1)
        int_argv = run_mock.call_args_list[0].args[0]
        self.assertIn("--exclude", int_argv)

        code, run_mock = self._run_with_mocks(["--phase", "terminal"])
        self.assertEqual(code, 0)
        self.assertEqual(run_mock.call_count, 1)
        terminal_argv = run_mock.call_args_list[0].args[0]
        self.assertEqual(
            terminal_argv[terminal_argv.index("--select") + 1],
            "tag:gold_v2_terminal",
        )
        self.assertNotIn("--exclude", terminal_argv)

    def test_int_phase_failure_stops_before_terminal_phase(self) -> None:
        args = v2_driver.build_arg_parser().parse_args(
            ["--start", "2026-08-12", "--end", "2026-08-12"]
        )
        with (
            mock.patch.object(v2_driver.legacy, "preflight", return_value=True),
            mock.patch.object(
                v2_driver.legacy, "run_streamed", return_value=2
            ) as run_mock,
        ):
            code = v2_driver.run(args, argv=["rebuild_gold_v2_dbt_weekly.py"])
        self.assertEqual(code, 2)
        self.assertEqual(run_mock.call_count, 1)  # terminal phase never ran


class V2DriverParseOnceTests(unittest.TestCase):
    """The project is parsed once per run: no preflight ``dbt --version`` /
    ``dbt parse`` of the driver's own, the window reaches every dbt process
    through the environment, and every process may reuse the saved parse."""

    RANGE = ["--start", "2026-08-12", "--end", "2026-08-30"]  # 3 windows

    def setUp(self) -> None:
        _split_processes(self, True)

    def _run(self, extra_cli=(), *, base_env=None):
        args = v2_driver.build_arg_parser().parse_args([*self.RANGE, *extra_cli])
        with (
            mock.patch.dict("os.environ", base_env or {}),
            mock.patch.object(
                v2_driver.legacy,
                "preflight",
                side_effect=AssertionError("the v2 driver must not run a preflight"),
            ),
            mock.patch.object(
                v2_driver.legacy, "run_streamed", return_value=0
            ) as run_mock,
        ):
            code = v2_driver.run(args, argv=["rebuild_gold_v2_dbt_weekly.py"])
        return code, run_mock

    def test_only_the_window_builds_run_dbt(self) -> None:
        code, run_mock = self._run()
        self.assertEqual(code, 0)
        # 3 windows x (int, terminal): nothing else, so no --version and no parse.
        self.assertEqual(run_mock.call_count, 6)
        for call in run_mock.call_args_list:
            argv = call.args[0]
            self.assertIn(argv[1], {"run", "build"})
            self.assertNotIn("--version", argv)
            self.assertNotIn("parse", argv)

    def test_every_process_gets_its_windows_dates_and_no_vars(self) -> None:
        _, run_mock = self._run()
        windows = [
            ("2026-08-12", "2026-08-19"),
            ("2026-08-20", "2026-08-27"),
            ("2026-08-28", "2026-08-30"),
        ]
        seen = [
            (c.kwargs["env"]["DBT_WINDOW_START_DATE"], c.kwargs["env"]["DBT_WINDOW_END_DATE"])
            for c in run_mock.call_args_list
        ]
        self.assertEqual(seen, [w for w in windows for _ in range(2)])
        for call in run_mock.call_args_list:
            self.assertNotIn("--vars", call.args[0])

    def test_a_window_in_the_operators_shell_does_not_leak_into_a_run(self) -> None:
        _, run_mock = self._run(
            base_env={"DBT_WINDOW_START_DATE": "1999-01-01", "DBT_WINDOW_END_DATE": "1999-01-02"}
        )
        for call in run_mock.call_args_list:
            env = call.kwargs["env"]
            self.assertNotEqual(env["DBT_WINDOW_START_DATE"], "1999-01-01")
            self.assertNotEqual(env["DBT_WINDOW_END_DATE"], "1999-01-02")

    def test_partial_parse_is_forced_on_so_the_phases_share_one_parse(self) -> None:
        _, run_mock = self._run(base_env={"DBT_PARTIAL_PARSE": "false"})
        for call in run_mock.call_args_list:
            self.assertEqual(call.kwargs["env"]["DBT_PARTIAL_PARSE"], "true")

    def test_a_missing_dbt_executable_is_reported_by_the_first_launch(self) -> None:
        args = v2_driver.build_arg_parser().parse_args([*self.RANGE])
        with mock.patch.object(
            v2_driver.legacy, "run_streamed", side_effect=FileNotFoundError("dbt")
        ) as run_mock:
            code = v2_driver.run(args, argv=["rebuild_gold_v2_dbt_weekly.py"])
        self.assertEqual(code, 1)
        self.assertEqual(run_mock.call_count, 1)


class V2DriverSchemaEvolutionTests(unittest.TestCase):
    """One-time schema evolution: the operator's --schema-evolution option reaches
    the dbt subprocess env for the terminal phase of the FIRST selected window only.
    Everything else (int phase, later windows, no option, legacy driver) stays strict.
    """

    ENV = "GOLD_SCHEMA_EVOLUTION"
    SPEC = "fact_weapon_usage=overwrite,fact_player_round=merge"
    # 3 windows: 2026-08-12..19, 08-20..27, 08-28..30.
    RANGE = ["--start", "2026-08-12", "--end", "2026-08-30"]

    def setUp(self) -> None:
        _split_processes(self, True)

    def _run(self, extra_cli, *, base_env=None, run_code=0):
        args = v2_driver.build_arg_parser().parse_args([*self.RANGE, *extra_cli])
        with (
            mock.patch.dict("os.environ", base_env or {}),
            mock.patch.object(v2_driver.legacy, "preflight", return_value=True),
            mock.patch.object(
                v2_driver.legacy, "run_streamed", return_value=run_code
            ) as run_mock,
        ):
            code = v2_driver.run(
                args, argv=["rebuild_gold_v2_dbt_weekly.py", *self.RANGE, *extra_cli]
            )
        return code, run_mock

    def _envs(self, run_mock):
        """[(window_start, phase, env value or None)] per dbt invocation."""
        out = []
        for call in run_mock.call_args_list:
            argv, env = call.args[0], call.kwargs["env"]
            phase = "int" if "--exclude" in argv else "terminal"
            out.append((env["DBT_WINDOW_START_DATE"], phase, env.get(self.ENV)))
        return out

    def test_env_only_on_terminal_phase_of_first_window(self) -> None:
        code, run_mock = self._run(["--schema-evolution", self.SPEC])
        self.assertEqual(code, 0)
        self.assertEqual(
            self._envs(run_mock),
            [
                ("2026-08-12", "int", None),
                ("2026-08-12", "terminal", self.SPEC),
                ("2026-08-20", "int", None),
                ("2026-08-20", "terminal", None),
                ("2026-08-28", "int", None),
                ("2026-08-28", "terminal", None),
            ],
        )

    def test_resume_from_run_gets_it_on_its_own_first_window(self) -> None:
        # The option is per run: the first window SELECTED by this run gets it.
        code, run_mock = self._run(
            ["--resume-from", "2026-08-21", "--schema-evolution", self.SPEC]
        )
        self.assertEqual(code, 0)
        self.assertEqual(
            [e for e in self._envs(run_mock) if e[2]],
            [("2026-08-20", "terminal", self.SPEC)],
        )

    def test_resume_without_option_is_strict(self) -> None:
        code, run_mock = self._run(["--resume-from", "2026-08-21"])
        self.assertEqual(code, 0)
        self.assertTrue(all(env is None for _, _, env in self._envs(run_mock)))

    def test_no_option_means_no_env_even_if_shell_has_one(self) -> None:
        code, run_mock = self._run([], base_env={self.ENV: "fact_x=overwrite"})
        self.assertEqual(code, 0)
        self.assertTrue(all(env is None for _, _, env in self._envs(run_mock)))

    def test_cli_value_replaces_shell_value_on_first_terminal_only(self) -> None:
        code, run_mock = self._run(
            ["--schema-evolution", self.SPEC], base_env={self.ENV: "fact_x=merge"}
        )
        self.assertEqual(code, 0)
        self.assertEqual(
            [e[2] for e in self._envs(run_mock)],
            [None, self.SPEC, None, None, None, None],
        )

    def test_terminal_only_phase_run_gets_it(self) -> None:
        _, run_mock = self._run(
            ["--phase", "terminal", "--schema-evolution", self.SPEC]
        )
        self.assertEqual(
            [e[2] for e in self._envs(run_mock)], [self.SPEC, None, None]
        )

    def test_int_only_phase_run_never_gets_it(self) -> None:
        _, run_mock = self._run(["--phase", "int", "--schema-evolution", self.SPEC])
        self.assertTrue(all(env is None for _, _, env in self._envs(run_mock)))

    def test_cli_spec_is_canonicalised(self) -> None:
        args = v2_driver.build_arg_parser().parse_args(
            ["--schema-evolution", " a = merge , b=overwrite "]
        )
        self.assertEqual(args.schema_evolution, "a=merge,b=overwrite")

    def test_unknown_mode_rejected_by_cli(self) -> None:
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            v2_driver.build_arg_parser().parse_args(["--schema-evolution", "a=drop"])

    def test_default_is_none(self) -> None:
        args = v2_driver.build_arg_parser().parse_args([])
        self.assertIsNone(args.schema_evolution)

    def test_dry_run_prints_env_for_first_terminal_phase(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = v2_driver.main(
                [*self.RANGE, "--dry-run", "--schema-evolution", self.SPEC]
            )
        self.assertEqual(code, 0)
        out = buf.getvalue()
        lines = [ln for ln in out.splitlines() if f"{self.ENV}=" in ln]
        self.assertEqual(lines, [f"  [terminal phase] env : {self.ENV}={self.SPEC}"])
        # Printed inside window 1, before window 2 starts.
        self.assertLess(out.index(f"env : {self.ENV}"), out.index("[window 2/3]"))

    def test_dry_run_without_option_prints_no_env(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            v2_driver.main([*self.RANGE, "--dry-run"])
        self.assertNotIn(self.ENV, buf.getvalue())

    def test_resume_hint_keeps_option_for_first_window_failure(self) -> None:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code, _ = self._run(["--schema-evolution", self.SPEC], run_code=3)
        self.assertEqual(code, 3)
        self.assertIn("--schema-evolution", err.getvalue())

    def test_resume_hint_drops_option_after_first_window(self) -> None:
        args = v2_driver.build_arg_parser().parse_args(
            [*self.RANGE, "--schema-evolution", self.SPEC]
        )
        codes = iter([0, 0, 3])  # window 1 int+terminal ok, window 2 int fails
        err = io.StringIO()
        with (
            contextlib.redirect_stderr(err),
            mock.patch.object(v2_driver.legacy, "preflight", return_value=True),
            mock.patch.object(
                v2_driver.legacy,
                "run_streamed",
                side_effect=lambda *a, **k: next(codes),
            ),
        ):
            code = v2_driver.run(
                args,
                argv=[
                    "rebuild_gold_v2_dbt_weekly.py",
                    *self.RANGE,
                    "--schema-evolution",
                    self.SPEC,
                ],
            )
        self.assertEqual(code, 3)
        self.assertIn("--start 2026-08-20", err.getvalue())
        self.assertNotIn("--schema-evolution", err.getvalue())

    def test_strip_schema_evolution_both_spellings(self) -> None:
        self.assertEqual(
            v2_driver.strip_schema_evolution(
                ["x.py", "--schema-evolution", "a=merge", "--phase", "both"]
            ),
            ["x.py", "--phase", "both"],
        )
        self.assertEqual(
            v2_driver.strip_schema_evolution(["x.py", "--schema-evolution=a=merge"]),
            ["x.py"],
        )

    def test_legacy_build_window_env_unaffected(self) -> None:
        env = legacy_driver.build_window_env({"A": "1"}, "2026-08-12", "2026-08-19")
        self.assertNotIn(self.ENV, env)
        self.assertEqual(env["DBT_WINDOW_START_DATE"], "2026-08-12")
        self.assertEqual(env["A"], "1")

    def test_legacy_driver_has_no_schema_evolution_option(self) -> None:
        self.assertNotIn(
            "schema-evolution", legacy_driver.build_arg_parser().format_help()
        )


class V2ModelRecipeTests(unittest.TestCase):
    """AC2: every gold_v2 model follows the mandated build recipe."""

    def test_smoke_models_exist(self) -> None:
        py_models, sql_models = _v2_model_files()
        self.assertTrue(py_models, "expected at least one gold_v2 python model")
        self.assertTrue(sql_models, "expected at least one gold_v2 SQL int")

    def test_python_models_follow_build_recipe(self) -> None:
        py_models, _ = _v2_model_files()
        for path in py_models:
            src = path.read_text(encoding="utf-8")
            with self.subTest(model=path.name):
                if path.name in WHOLE_TABLE_MODELS:
                    self.assertIn("replace_gold_table(", src)
                else:
                    self.assertIn("require_window_dates()", src)
                    self.assertIn("registered_refs(", src)
                    self.assertIn("relation_to_arrow(", src)
                    self.assertIn("write_gold_delta(", src)
                    # replaceWhere on the match_date window.
                    self.assertIn("replace_predicate", src)
                    self.assertRegex(
                        src,
                        r"match_date >= DATE '\{window_start\}'"
                        r"[\s\S]*match_date <= DATE '\{window_end\}'",
                    )
                # The deadlock-prone Arrow output path is forbidden.
                # AST-level check so docstrings mentioning the ban don't
                # false-positive (only real calls are flagged).
                self.assertEqual(
                    _forbidden_arrow_calls(src),
                    [],
                    "deadlock path: use relation_to_arrow(), never "
                    ".arrow().read_all()/fetch_arrow_table",
                )
                # DD18: OVH credentials come from the shared lake contract
                # (delta_writer.get_storage_options), never an inline env read.
                self.assertIn("get_storage_options()", src)
                self.assertNotIn("MINIO_", src)
                # Terminal models are ref-only: no direct silver source access.
                self.assertNotIn("dbt.source(", src)
                self.assertNotIn("delta_scan(", src)

    def test_python_models_carry_terminal_tag(self) -> None:
        """Every gold_v2 python model must declare the
        ``gold_v2_terminal`` tag in its dbt.config. The driver's int phase runs
        ``--exclude tag:gold_v2_terminal``; a python model missing this tag
        would be built inside the int process — re-creating the shared-process
        condition that deterministically SIGSEGVs post-write."""
        py_models, _ = _v2_model_files()
        self.assertTrue(py_models, "expected at least one gold_v2 python model")
        for path in py_models:
            src = path.read_text(encoding="utf-8")
            with self.subTest(model=path.name):
                tags = _dbt_config_tags(src)
                self.assertIn(
                    "gold_v2_terminal",
                    tags,
                    f"{path.name}: dbt.config must carry tags including "
                    "'gold_v2_terminal' so the two-phase driver split "
                    "excludes it from the int process",
                )

    def test_platform_pg_mirrors_build_in_the_int_phase_through_platform_pg(self) -> None:
        mirrors = _v2_mirror_files()
        self.assertEqual(
            ["platform_pg_dim_matches", "platform_pg_dim_players", "platform_pg_dim_team", "platform_pg_team_rank_asof"],
            [path.stem for path in mirrors],
        )
        for path in mirrors:
            src = path.read_text(encoding="utf-8")
            with self.subTest(model=path.name):
                self.assertEqual(["gold_v2"], _dbt_config_tags(src))
                self.assertIn("read_platform_pg(con, SQL)", src)
                self.assertNotIn("write_gold_delta(", src)

    def test_duckdb_dialect_no_max_by(self) -> None:
        py_models, sql_models = _v2_model_files()
        for path in py_models + sql_models + _v2_mirror_files():
            src = path.read_text(encoding="utf-8")
            with self.subTest(model=path.name):
                self.assertIsNone(
                    re.search(r"\b(max_by|min_by)\s*\(", src),
                    f"{path.name}: DuckDB dialect uses arg_max/arg_min, not max_by/min_by",
                )

    def test_sql_ints_read_silver_via_source_with_scope_predicate(self) -> None:
        """DD16: v2 ints touch silver ONLY via source() + window
        predicate pushdown; never hand-inlined delta_scan strings."""
        _, sql_models = _v2_model_files()
        for path in sql_models:
            src = path.read_text(encoding="utf-8")
            with self.subTest(model=path.name):
                self.assertNotIn("delta_scan(", src)
                if "source('silver_window'" in src:
                    self.assertIn("gold_scope_predicate(", src)

    def test_smoke_models_marked_temporary(self) -> None:
        py_models, sql_models = _v2_model_files()
        smoke = [p for p in py_models + sql_models if "smoke" in p.name]
        self.assertTrue(smoke, "expected the build-chain smoke scaffolding models")
        for path in smoke:
            src = path.read_text(encoding="utf-8").upper()
            with self.subTest(model=path.name):
                self.assertIn("TEMPORARY SMOKE", src)
                self.assertIn("BUILD-CHAIN SMOKE", src)


if __name__ == "__main__":
    unittest.main()
