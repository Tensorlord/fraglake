"""Characterization goldens for the per-mart weekly reprocess wrappers
(``scripts/reprocess_combat_weekly.py``, ``scripts/reprocess_economy_weekly.py``,
``scripts/reprocess_match_summary_weekly.py``, and — added later —
``scripts/reprocess_trades_weekly.py`` once it was ported off the retired
docker-exec/Trino API onto the host-venv/DuckDB base API).

Phase-0 safety net: freeze CURRENT behavior of the healthy wrapper
scripts BEFORE any refactor touches them. This file is READ-ONLY with respect
to production code — it does not modify any wrapper or the base driver
(``rebuild_gold_dbt_weekly.py``). It only snapshots what the wrappers already
emit today:

* 0.2 GOLDEN-ARGV: the exact ``list[str]`` returned by each wrapper's
  ``build_*_dbt_argv`` builder, for a fixed window
  (``Window(index=0, start=2026-01-24, end=2026-01-31)``), across the full
  2x2 matrix of ``full_refresh in {True, False}`` x
  ``test_each_window in {True, False}``.
* 0.4 DRY-RUN STDOUT GOLDEN: the real stdout produced by
  ``reprocess_combat_weekly.main([..., "--dry-run"])`` (fully offline — no
  dbt/engine is invoked), snapshotting the per-window ``argv:`` lines and the
  "nothing executed" trailer. Economy and match-summary are covered lightly
  with the same pattern since it is cheap (pure Python, no I/O).

These tests are CI-safe: no dbt, Trino, DuckDB engine, docker, or subprocess
is involved. ``--dry-run`` only prints; it returns before ``preflight()`` is
ever reached.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import importlib.util
import io
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

# --------------------------------------------------------------------------- #
# Import the standalone scripts (they live in scripts/, not a package) using
# the same importlib.util.spec_from_file_location pattern as
# tests/test_rebuild_windows.py. The base driver module must be registered in
# sys.modules under its bare name FIRST, so that each wrapper's
# ``from rebuild_gold_dbt_weekly import (...)`` resolves to the same loaded
# instance rather than re-importing (or failing to find) it.
# --------------------------------------------------------------------------- #
REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "scripts"


def _load_module(name: str, filename: str) -> types.ModuleType:
    path = SCRIPTS_DIR / filename
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

rebuild = _load_module("rebuild_gold_dbt_weekly", "rebuild_gold_dbt_weekly.py")
combat = _load_module("reprocess_combat_weekly", "reprocess_combat_weekly.py")
economy = _load_module("reprocess_economy_weekly", "reprocess_economy_weekly.py")
match_summary = _load_module(
    "reprocess_match_summary_weekly", "reprocess_match_summary_weekly.py"
)
trades = _load_module("reprocess_trades_weekly", "reprocess_trades_weekly.py")
team_trades = _load_module(
    "reprocess_team_trades_weekly", "reprocess_team_trades_weekly.py"
)


def d(s: str) -> dt.date:
    return dt.datetime.strptime(s, "%Y-%m-%d").date()


# Fixed golden window: Window(index=0, start=2026-01-24, end=2026-01-31).
GOLDEN_WINDOW = rebuild.Window(index=0, start=d("2026-01-24"), end=d("2026-01-31"))

# Fixed builder inputs (explicit, not argparse defaults) so the golden argv is
# deterministic across machines regardless of host dbt-executable resolution.
DBT_EXE = "dbt"
TARGET = "duckdb"
THREADS = 1

VARS_STR = "{window_start_date: 2026-01-24, window_end_date: 2026-01-31}"


class CombatGoldenArgvTests(unittest.TestCase):
    """0.2 golden-argv matrix for build_dbt_argv(selector=COMBAT_SELECTOR)."""

    SELECTOR = (
        "+gold_opening_duels "
        "+gold_trades "
        "+gold_clutch_events "
        "+gold_damage_sources "
        "+gold_utility_impact "
        "+gold_weapon_usage "
        "+gold_player_round_stats "
        "+gold_team_round_stats "
        "+gold_objective_events "
        "+gold_round_timeline_summary"
    )

    def _build(self, *, full_refresh: bool, test_each_window: bool) -> list[str]:
        return rebuild.build_dbt_argv(
            GOLDEN_WINDOW,
            selector=combat.COMBAT_SELECTOR,
            full_refresh=full_refresh,
            test_each_window=test_each_window,
            threads=THREADS,
            dbt_exe=DBT_EXE,
            target=TARGET,
        )

    def test_full_refresh_true_test_each_window_false(self) -> None:
        argv = self._build(full_refresh=True, test_each_window=False)
        self.assertEqual(
            argv,
            [
                "dbt", "run", "--full-refresh",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_true_test_each_window_true(self) -> None:
        argv = self._build(full_refresh=True, test_each_window=True)
        self.assertEqual(
            argv,
            [
                "dbt", "build", "--full-refresh",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_false_test_each_window_false(self) -> None:
        argv = self._build(full_refresh=False, test_each_window=False)
        self.assertEqual(
            argv,
            [
                "dbt", "run",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_false_test_each_window_true(self) -> None:
        argv = self._build(full_refresh=False, test_each_window=True)
        self.assertEqual(
            argv,
            [
                "dbt", "build",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )


class EconomyGoldenArgvTests(unittest.TestCase):
    """0.2 golden-argv matrix for build_dbt_argv(selector=ECONOMY_SELECTOR)."""

    SELECTOR = "+gold_economy_round"

    def _build(self, *, full_refresh: bool, test_each_window: bool) -> list[str]:
        return rebuild.build_dbt_argv(
            GOLDEN_WINDOW,
            selector=economy.ECONOMY_SELECTOR,
            full_refresh=full_refresh,
            test_each_window=test_each_window,
            threads=THREADS,
            dbt_exe=DBT_EXE,
            target=TARGET,
        )

    def test_full_refresh_true_test_each_window_false(self) -> None:
        argv = self._build(full_refresh=True, test_each_window=False)
        self.assertEqual(
            argv,
            [
                "dbt", "run", "--full-refresh",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_true_test_each_window_true(self) -> None:
        argv = self._build(full_refresh=True, test_each_window=True)
        self.assertEqual(
            argv,
            [
                "dbt", "build", "--full-refresh",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_false_test_each_window_false(self) -> None:
        argv = self._build(full_refresh=False, test_each_window=False)
        self.assertEqual(
            argv,
            [
                "dbt", "run",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_false_test_each_window_true(self) -> None:
        argv = self._build(full_refresh=False, test_each_window=True)
        self.assertEqual(
            argv,
            [
                "dbt", "build",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )


class MatchSummaryGoldenArgvTests(unittest.TestCase):
    """0.2 golden-argv matrix for build_dbt_argv(selector=MATCH_SUMMARY_SELECTOR)."""

    SELECTOR = (
        "+gold_match_player_summary "
        "+gold_match_team_summary "
        "+dim_players "
        "+dim_team"
    )

    def _build(self, *, full_refresh: bool, test_each_window: bool) -> list[str]:
        return rebuild.build_dbt_argv(
            GOLDEN_WINDOW,
            selector=match_summary.MATCH_SUMMARY_SELECTOR,
            full_refresh=full_refresh,
            test_each_window=test_each_window,
            threads=THREADS,
            dbt_exe=DBT_EXE,
            target=TARGET,
        )

    def test_full_refresh_true_test_each_window_false(self) -> None:
        argv = self._build(full_refresh=True, test_each_window=False)
        self.assertEqual(
            argv,
            [
                "dbt", "run", "--full-refresh",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_true_test_each_window_true(self) -> None:
        argv = self._build(full_refresh=True, test_each_window=True)
        self.assertEqual(
            argv,
            [
                "dbt", "build", "--full-refresh",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_false_test_each_window_false(self) -> None:
        argv = self._build(full_refresh=False, test_each_window=False)
        self.assertEqual(
            argv,
            [
                "dbt", "run",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_false_test_each_window_true(self) -> None:
        argv = self._build(full_refresh=False, test_each_window=True)
        self.assertEqual(
            argv,
            [
                "dbt", "build",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )


class TradesGoldenArgvTests(unittest.TestCase):
    """0.2 golden-argv matrix for build_dbt_argv(selector=TRADES_SELECTOR).

    The trades wrapper was ported off the retired docker-exec/Trino API
    onto the same host-venv/DuckDB build_dbt_argv path as the other wrappers. The
    trades *run* path is always full_refresh=False (no-history-wipe invariant), but
    this matrix characterizes the shared builder for both flag values exactly like
    the sibling wrappers do.
    """

    SELECTOR = "+gold_trades +gold_player_round_stats"

    def _build(self, *, full_refresh: bool, test_each_window: bool) -> list[str]:
        return rebuild.build_dbt_argv(
            GOLDEN_WINDOW,
            selector=trades.TRADES_SELECTOR,
            full_refresh=full_refresh,
            test_each_window=test_each_window,
            threads=THREADS,
            dbt_exe=DBT_EXE,
            target=TARGET,
        )

    def test_full_refresh_true_test_each_window_false(self) -> None:
        argv = self._build(full_refresh=True, test_each_window=False)
        self.assertEqual(
            argv,
            [
                "dbt", "run", "--full-refresh",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_true_test_each_window_true(self) -> None:
        argv = self._build(full_refresh=True, test_each_window=True)
        self.assertEqual(
            argv,
            [
                "dbt", "build", "--full-refresh",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_false_test_each_window_false(self) -> None:
        argv = self._build(full_refresh=False, test_each_window=False)
        self.assertEqual(
            argv,
            [
                "dbt", "run",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )

    def test_full_refresh_false_test_each_window_true(self) -> None:
        argv = self._build(full_refresh=False, test_each_window=True)
        self.assertEqual(
            argv,
            [
                "dbt", "build",
                "--target", "duckdb",
                "--threads", "1",
                "--select", self.SELECTOR,
                "--vars", VARS_STR,
            ],
        )


class TradesNoHistoryWipeGuardTests(unittest.TestCase):
    """The no-history-wipe invariant is enforced in run() itself,
    unconditionally, so it holds even if run() is called DIRECTLY (bypassing
    main()'s reset neutralization). run() delegates the real per-window loop to
    rebuild.run_selector_reprocess, which re-derives full_refresh from args.reset;
    run() therefore hard-clears reset itself. These tests spy the full_refresh
    handed to rebuild.build_dbt_argv per window and assert it is False everywhere,
    even with a hostile --reset.
    """

    def _spy_build_dbt_argv(self):
        captured: list[bool] = []
        real = rebuild.build_dbt_argv

        def spy(w, **kw):
            captured.append(kw["full_refresh"])
            return real(w, **kw)

        return captured, spy

    def test_direct_run_with_reset_never_full_refresh(self) -> None:
        """Call trades.run(...) DIRECTLY with reset=True across ~4 windows: run()'s
        self-protection must force full_refresh=False for EVERY window (window 0
        would be True without it)."""
        # --reset + a 4-window range (default --window-days=7).
        parser = rebuild.build_arg_parser()
        args = parser.parse_args(
            ["--reset", "--start", "2026-01-24", "--end", "2026-02-21"]
        )
        self.assertTrue(args.reset)  # hostile input: reset is True as parsed

        captured, spy = self._spy_build_dbt_argv()
        buf = io.StringIO()
        with mock.patch.object(trades, "preflight", return_value=True), \
             mock.patch.object(rebuild, "build_dbt_argv", spy), \
             mock.patch.object(rebuild, "run_streamed", return_value=0), \
             mock.patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             mock.patch.object(rebuild, "gold_observability_report", None), \
             contextlib.redirect_stdout(buf):
            rc = trades.run(args, argv=["reprocess_trades_weekly.py", "--reset"])

        self.assertEqual(rc, 0)
        self.assertGreaterEqual(len(captured), 4)
        self.assertTrue(
            all(fr is False for fr in captured),
            f"history-wipe guard breached: full_refresh per window = {captured}",
        )
        # run() must have hard-cleared reset regardless of the caller.
        self.assertFalse(args.reset)

    def test_main_with_reset_stays_false_and_warns_once(self) -> None:
        """Belt-and-suspenders: via main() a CLI --reset still warns exactly once
        AND never yields full_refresh=True on the real primitive path."""
        captured, spy = self._spy_build_dbt_argv()
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(trades, "preflight", return_value=True), \
             mock.patch.object(rebuild, "build_dbt_argv", spy), \
             mock.patch.object(rebuild, "run_streamed", return_value=0), \
             mock.patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             mock.patch.object(rebuild, "gold_observability_report", None), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = trades.main(["--reset", "--start", "2026-01-24", "--end", "2026-02-08"])

        self.assertEqual(rc, 0)
        self.assertTrue(all(fr is False for fr in captured), captured)
        self.assertEqual(err.getvalue().count("--reset is IGNORED"), 1)


# --------------------------------------------------------------------------- #
# 0.4 DRY-RUN STDOUT GOLDEN
# --------------------------------------------------------------------------- #
# ``--dry-run`` is fully offline: run(...) returns BEFORE preflight() is ever
# called, so main(["--dry-run", ...]) touches no dbt/engine/storage. These
# tests invoke the real main() and capture real stdout via
# contextlib.redirect_stdout — no mocking of the wrapper's own logic.
#
# The window range --start 2026-01-24 --end 2026-02-08 with the default
# --window-days=7 yields exactly 2 windows:
#   window 1: 2026-01-24 .. 2026-01-31
#   window 2: 2026-02-01 .. 2026-02-08
# --reset is NOT passed (default False), so both windows are incremental
# (no --full-refresh) per is_full_refresh_window's safe-default contract.
#
# The dbt executable path in the printed argv is whatever
# rebuild.DEFAULT_DBT_EXE resolves to on the host running the test (host dbt.exe
# if present, else the literal string "dbt") — captured dynamically here so the
# golden is exact on THIS host without hard-coding a machine-specific path.
class DryRunStdoutGoldenTests(unittest.TestCase):
    def _run_dry_run(self, module: types.ModuleType, argv: list[str]) -> tuple[int, str]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = module.main(argv)
        return rc, buf.getvalue()

    def test_combat_dry_run_stdout_golden(self) -> None:
        rc, out = self._run_dry_run(
            combat,
            ["--start", "2026-01-24", "--end", "2026-02-08", "--dry-run"],
        )
        self.assertEqual(rc, 0)

        selector = CombatGoldenArgvTests.SELECTOR

        # Header.
        self.assertIn("Gold combat reprocess plan", out)
        self.assertIn(f"selector: {selector}", out)
        self.assertIn("windows : 2", out)
        self.assertIn(f"dbt exe : {rebuild.DEFAULT_DBT_EXE}", out)
        self.assertIn("target  : duckdb", out)

        # Per-window argv lines (exact, including bracket/quote repr shape).
        window1_argv = [
            rebuild.DEFAULT_DBT_EXE, "run",
            "--target", "duckdb",
            "--threads", "1",
            "--select", selector,
            "--vars", "{window_start_date: 2026-01-24, window_end_date: 2026-01-31}",
        ]
        window2_argv = [
            rebuild.DEFAULT_DBT_EXE, "run",
            "--target", "duckdb",
            "--threads", "1",
            "--select", selector,
            "--vars", "{window_start_date: 2026-02-01, window_end_date: 2026-02-08}",
        ]
        expected_line1 = f"[window 1] 2026-01-24..2026-01-31  argv: {window1_argv!r}"
        expected_line2 = f"[window 2] 2026-02-01..2026-02-08  argv: {window2_argv!r}"
        self.assertIn(expected_line1, out)
        self.assertIn(expected_line2, out)

        # Neither window is full-refresh (no --reset passed).
        self.assertNotIn("--full-refresh", out)

        # "Nothing executed" trailer confirms dry-run never reaches preflight
        # or run_streamed (no dbt/engine call was made).
        self.assertIn("--dry-run: nothing executed.", out)

    def test_trades_dry_run_stdout_golden(self) -> None:
        """The ported trades wrapper emits host-venv dbt argv on the
        DuckDB path (no docker/Trino), and the dry-run is full_refresh=False for
        every window (no-history-wipe invariant)."""
        rc, out = self._run_dry_run(
            trades,
            ["--start", "2026-01-24", "--end", "2026-02-08", "--dry-run"],
        )
        self.assertEqual(rc, 0)

        selector = TradesGoldenArgvTests.SELECTOR

        # Header.
        self.assertIn("Gold trades reprocess plan", out)
        self.assertIn(f"selector: {selector}", out)
        self.assertIn("windows : 2", out)
        self.assertIn(f"dbt exe : {rebuild.DEFAULT_DBT_EXE}", out)
        self.assertIn("target  : duckdb", out)

        # Per-window host-venv argv lines (exact repr).
        window1_argv = [
            rebuild.DEFAULT_DBT_EXE, "run",
            "--target", "duckdb",
            "--threads", "1",
            "--select", selector,
            "--vars", "{window_start_date: 2026-01-24, window_end_date: 2026-01-31}",
        ]
        window2_argv = [
            rebuild.DEFAULT_DBT_EXE, "run",
            "--target", "duckdb",
            "--threads", "1",
            "--select", selector,
            "--vars", "{window_start_date: 2026-02-01, window_end_date: 2026-02-08}",
        ]
        expected_line1 = f"[window 1] 2026-01-24..2026-01-31  argv: {window1_argv!r}"
        expected_line2 = f"[window 2] 2026-02-01..2026-02-08  argv: {window2_argv!r}"
        self.assertIn(expected_line1, out)
        self.assertIn(expected_line2, out)

        # SAFETY INVARIANT: never full-refresh -> no history wipe.
        self.assertNotIn("--full-refresh", out)

        # Trino / docker fully removed from the trades path: no restart
        # cycle, no container, no docker-exec argv anywhere in the output.
        lowered = out.lower()
        self.assertNotIn("trino", lowered)
        self.assertNotIn("docker", lowered)
        self.assertNotIn("container", lowered)
        self.assertNotIn("restart", lowered)

        # "Nothing executed" trailer confirms dry-run never reaches preflight.
        self.assertIn("--dry-run: nothing executed.", out)

    def test_economy_dry_run_stdout_golden_light(self) -> None:
        """Lighter characterization: same pattern, same fixed range, cheap to run."""
        rc, out = self._run_dry_run(
            economy,
            ["--start", "2026-01-24", "--end", "2026-02-08", "--dry-run"],
        )
        self.assertEqual(rc, 0)
        self.assertIn("Gold economy reprocess plan", out)
        self.assertIn(f"selector: {EconomyGoldenArgvTests.SELECTOR}", out)
        self.assertIn("windows : 2", out)
        self.assertIn("[window 1] 2026-01-24..2026-01-31  argv:", out)
        self.assertIn("[window 2] 2026-02-01..2026-02-08  argv:", out)
        self.assertIn("--dry-run: nothing executed.", out)

    def test_match_summary_dry_run_stdout_golden_light(self) -> None:
        """Lighter characterization: same pattern, same fixed range, cheap to run."""
        rc, out = self._run_dry_run(
            match_summary,
            ["--start", "2026-01-24", "--end", "2026-02-08", "--dry-run"],
        )
        self.assertEqual(rc, 0)
        self.assertIn("Gold match-summary reprocess plan", out)
        self.assertIn(f"selector: {MatchSummaryGoldenArgvTests.SELECTOR}", out)
        self.assertIn("windows : 2", out)
        self.assertIn("[window 1] 2026-01-24..2026-01-31  argv:", out)
        self.assertIn("[window 2] 2026-02-01..2026-02-08  argv:", out)
        self.assertIn("--dry-run: nothing executed.", out)


# --------------------------------------------------------------------------- #
# Observability emit in the shared run_selector_reprocess primitive.
#
# The three wrappers now delegate their per-window loop to
# rebuild.run_selector_reprocess. That primitive ADDS the ONE deliberate
# behavior delta: a best-effort gold_observability_report(
# w.start_str, w.end_str) per window that the wrappers previously LACKED. It is
# guarded at import time (module top) AND wrapped in try/except in the loop, so
# it can NEVER change the return code. These tests patch run_streamed /
# delta_scan_count_summary so no dbt/DuckDB/MinIO is touched, and patch
# gold_observability_report to a stub to observe the call contract. They also
# confirm the --dry-run path (which returns before the primitive) never attempts
# it — so the 0.4 dry-run golden above is unaffected.
# --------------------------------------------------------------------------- #
class ObservabilityEmitTests(unittest.TestCase):
    def _single_window_args(self):
        # --start == --end with the default --window-days=7 yields exactly one
        # window: Window(2026-01-24 .. 2026-01-31).
        parser = rebuild.build_arg_parser()
        return parser.parse_args(["--start", "2026-01-24", "--end", "2026-01-31"])

    def test_primitive_calls_observability_with_window_bounds(self) -> None:
        """Non-dry path: the primitive calls gold_observability_report with the
        window's (start_str, end_str) — matching run()'s real call signature —
        and prints the returned report."""
        args = self._single_window_args()
        stub = mock.Mock(return_value="OBS-REPORT-LINE")
        buf = io.StringIO()
        with mock.patch.object(rebuild, "run_streamed", return_value=0), \
             mock.patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             mock.patch.object(rebuild, "gold_observability_report", stub), \
             contextlib.redirect_stdout(buf):
            rc = rebuild.run_selector_reprocess(
                combat.COMBAT_SELECTOR, "Combat", "combat", args, preflighted=True
            )
        self.assertEqual(rc, 0)
        stub.assert_called_once_with("2026-01-24", "2026-01-31")
        self.assertIn("OBS-REPORT-LINE", buf.getvalue())

    def test_primitive_observability_raising_stub_never_aborts(self) -> None:
        """Never-abort contract: a RAISING observability stub does NOT change the
        return code (still 0). The report failure is swallowed by the try/except."""
        args = self._single_window_args()

        def _boom(*a: object, **k: object) -> str:
            raise RuntimeError("observability exploded")

        buf = io.StringIO()
        with mock.patch.object(rebuild, "run_streamed", return_value=0), \
             mock.patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             mock.patch.object(rebuild, "gold_observability_report", _boom), \
             contextlib.redirect_stdout(buf):
            rc = rebuild.run_selector_reprocess(
                combat.COMBAT_SELECTOR, "Combat", "combat", args, preflighted=True
            )
        self.assertEqual(rc, 0)

    def test_wrapper_nondry_path_wires_observability(self) -> None:
        """End-to-end through the real wrapper main() on the NON-dry path (with
        the wrapper's preflight stubbed True): the observability report fires once
        for the single window — proving each wrapper now emits it."""
        stub = mock.Mock(return_value="OBS")
        buf = io.StringIO()
        # preflight is called by the WRAPPER (combat.preflight, an imported name),
        # so patch it there; run_streamed / delta_scan_count_summary /
        # gold_observability_report are called by the primitive in rebuild.
        with mock.patch.object(combat, "preflight", return_value=True), \
             mock.patch.object(rebuild, "run_streamed", return_value=0), \
             mock.patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             mock.patch.object(rebuild, "gold_observability_report", stub), \
             contextlib.redirect_stdout(buf):
            rc = combat.main(["--start", "2026-01-24", "--end", "2026-01-31"])
        self.assertEqual(rc, 0)
        stub.assert_called_once_with("2026-01-24", "2026-01-31")

    def test_dry_run_does_not_call_observability(self) -> None:
        """The --dry-run path returns before the primitive, so observability is
        NEVER attempted — the 0.4 dry-run golden is unaffected."""
        stub = mock.Mock(return_value="OBS")
        buf = io.StringIO()
        with mock.patch.object(rebuild, "gold_observability_report", stub), \
             contextlib.redirect_stdout(buf):
            rc = combat.main(
                ["--start", "2026-01-24", "--end", "2026-02-08", "--dry-run"]
            )
        self.assertEqual(rc, 0)
        stub.assert_not_called()


# --------------------------------------------------------------------------- #
# Team-trades TWO-PHASE reprocess wrapper goldens.
#
# reprocess_team_trades_weekly.py was ported off the retired docker-exec/Trino
# restart subsystem (which it used to cross-import from reprocess_trades_weekly)
# onto the same host-venv/DuckDB base API as the sibling wrappers, but with a
# BESPOKE two-phase run(): phase 1 = "+gold_team_round_stats" (round mart, FULL
# lineage), phase 2 = "gold_match_team_summary" (match-grain, NO leading '+').
# --phase {both,round,summary} (default both) gates the phases; run() drives
# rebuild.run_selector_reprocess ONCE per phase over the SAME selected windows,
# then (default mode, when the summary phase ran) one final dbt test.
#
# CI-safe: --dry-run returns before preflight; the mocked tests patch
# run_streamed / run_selector_reprocess so no dbt/DuckDB/engine is touched.
# --------------------------------------------------------------------------- #
TEAM_ROUND_SELECTOR = "+gold_team_round_stats"
TEAM_SUMMARY_SELECTOR = "gold_match_team_summary"


class TeamTradesSelectorConstantTests(unittest.TestCase):
    """The two phase selectors are exactly as specified (phase-2 has NO '+')."""

    def test_phase1_round_selector_has_leading_plus(self) -> None:
        self.assertEqual(team_trades.PHASE1_SELECTOR, TEAM_ROUND_SELECTOR)
        self.assertTrue(team_trades.PHASE1_SELECTOR.startswith("+"))

    def test_phase2_summary_selector_no_leading_plus(self) -> None:
        self.assertEqual(team_trades.PHASE2_SELECTOR, TEAM_SUMMARY_SELECTOR)
        self.assertFalse(team_trades.PHASE2_SELECTOR.startswith("+"))


class TeamTradesGoldenArgvTests(unittest.TestCase):
    """0.2 golden-argv matrix for both phase selectors via the shared builder."""

    def _build(self, selector: str, *, full_refresh: bool, test_each_window: bool) -> list[str]:
        return rebuild.build_dbt_argv(
            GOLDEN_WINDOW,
            selector=selector,
            full_refresh=full_refresh,
            test_each_window=test_each_window,
            threads=THREADS,
            dbt_exe=DBT_EXE,
            target=TARGET,
        )

    def _expected(self, selector: str, *, verb: str, full_refresh: bool) -> list[str]:
        argv = ["dbt", verb]
        if full_refresh:
            argv.append("--full-refresh")
        argv += ["--target", "duckdb", "--threads", "1", "--select", selector, "--vars", VARS_STR]
        return argv

    def test_round_matrix(self) -> None:
        for fr in (True, False):
            for tew in (True, False):
                verb = "build" if tew else "run"
                self.assertEqual(
                    self._build(TEAM_ROUND_SELECTOR, full_refresh=fr, test_each_window=tew),
                    self._expected(TEAM_ROUND_SELECTOR, verb=verb, full_refresh=fr),
                )

    def test_summary_matrix(self) -> None:
        for fr in (True, False):
            for tew in (True, False):
                verb = "build" if tew else "run"
                argv = self._build(TEAM_SUMMARY_SELECTOR, full_refresh=fr, test_each_window=tew)
                self.assertEqual(
                    argv, self._expected(TEAM_SUMMARY_SELECTOR, verb=verb, full_refresh=fr)
                )
                # phase-2 selector token is bare (no leading '+') in the emitted argv.
                self.assertIn("gold_match_team_summary", argv)
                self.assertNotIn("+gold_match_team_summary", argv)


class TeamTradesDryRunStdoutGoldenTests(unittest.TestCase):
    """0.4 dry-run stdout goldens for the two-phase wrapper (fully offline)."""

    def _dry(self, argv: list[str]) -> tuple[int, str]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = team_trades.main(argv)
        return rc, buf.getvalue()

    def _expected_argv(self, selector: str, ws: str, we: str) -> list[str]:
        return [
            rebuild.DEFAULT_DBT_EXE, "run",
            "--target", "duckdb",
            "--threads", "1",
            "--select", selector,
            "--vars", f"{{window_start_date: {ws}, window_end_date: {we}}}",
        ]

    def test_phase_both_round_then_summary_same_windows(self) -> None:
        """(a) --phase both prints round-then-summary and renders phase-1 then
        phase-2 over the SAME two windows; (b) phase-2 selector has NO leading '+'
        and is windowed exactly like phase-1."""
        rc, out = self._dry(
            ["--start", "2026-01-24", "--end", "2026-02-08", "--phase", "both", "--dry-run"]
        )
        self.assertEqual(rc, 0)

        # Header.
        self.assertIn("phases          : round, summary", out)
        self.assertIn("windows/phase   : 2", out)
        self.assertIn("per-window verb : dbt run  (--threads 1)", out)
        self.assertIn(
            "final step      : one 'dbt test --select +tag:gold' over full history", out
        )
        self.assertIn(f"dbt exe         : {rebuild.DEFAULT_DBT_EXE}", out)
        self.assertIn("target          : duckdb", out)

        # Both phase sections present, round strictly BEFORE summary.
        self.assertIn("--- PHASE 'round': +gold_team_round_stats  (", out)
        self.assertIn("--- PHASE 'summary': gold_match_team_summary  (", out)
        self.assertLess(out.index("--- PHASE 'round'"), out.index("--- PHASE 'summary'"))

        # Round phase: +gold_team_round_stats over both windows.
        r1 = self._expected_argv(TEAM_ROUND_SELECTOR, "2026-01-24", "2026-01-31")
        r2 = self._expected_argv(TEAM_ROUND_SELECTOR, "2026-02-01", "2026-02-08")
        self.assertIn(f"[round window 1] 2026-01-24..2026-01-31  argv: {r1!r}", out)
        self.assertIn(f"[round window 2] 2026-02-01..2026-02-08  argv: {r2!r}", out)

        # Summary phase: gold_match_team_summary (NO leading '+') over the SAME
        # two windows (windowed exactly like phase-1).
        s1 = self._expected_argv(TEAM_SUMMARY_SELECTOR, "2026-01-24", "2026-01-31")
        s2 = self._expected_argv(TEAM_SUMMARY_SELECTOR, "2026-02-01", "2026-02-08")
        self.assertIn(f"[summary window 1] 2026-01-24..2026-01-31  argv: {s1!r}", out)
        self.assertIn(f"[summary window 2] 2026-02-01..2026-02-08  argv: {s2!r}", out)
        self.assertIn("'--select', 'gold_match_team_summary'", out)
        self.assertNotIn("'--select', '+gold_match_team_summary'", out)

        # SAFETY INVARIANT: no window's argv ever carries --full-refresh -> no
        # history wipe. (Checked as the repr'd argv element "'--full-refresh'" so
        # the "no --full-refresh" prose in the header mode line does not match.)
        self.assertNotIn("'--full-refresh'", out)

        # No engine-restart subsystem remains in the emitted plan.
        low = out.lower()
        for tok in ("trino", "docker", "container"):
            self.assertNotIn(tok, low)

        self.assertIn("--dry-run: nothing executed.", out)

    def test_phase_round_only_no_final_test(self) -> None:
        """--phase round: only phase-1 is rendered and there is NO final dbt test
        line (the final test only runs when the summary phase ran)."""
        rc, out = self._dry(
            ["--start", "2026-01-24", "--end", "2026-02-08", "--phase", "round", "--dry-run"]
        )
        self.assertEqual(rc, 0)
        self.assertIn("phases          : round", out)
        self.assertIn("--- PHASE 'round': +gold_team_round_stats  (", out)
        self.assertNotIn("--- PHASE 'summary'", out)
        self.assertNotIn("[summary window", out)
        self.assertNotIn("final step", out)  # no final test for a round-only run
        self.assertIn("[round window 1] 2026-01-24..2026-01-31  argv:", out)
        self.assertIn("--dry-run: nothing executed.", out)

    def test_phase_summary_only_with_final_test_line(self) -> None:
        """--phase summary: only phase-2 is rendered AND the final dbt test line
        IS present in the plan (summary phase ran, default mode)."""
        rc, out = self._dry(
            ["--start", "2026-01-24", "--end", "2026-02-08", "--phase", "summary", "--dry-run"]
        )
        self.assertEqual(rc, 0)
        self.assertIn("phases          : summary", out)
        self.assertIn("--- PHASE 'summary': gold_match_team_summary  (", out)
        self.assertNotIn("--- PHASE 'round'", out)
        self.assertNotIn("[round window", out)
        self.assertIn(
            "final step      : one 'dbt test --select +tag:gold' over full history", out
        )
        self.assertIn("[summary window 1] 2026-01-24..2026-01-31  argv:", out)
        self.assertIn("--dry-run: nothing executed.", out)


class TeamTradesResumeGuardTests(unittest.TestCase):
    """(c) --resume-from combined with the default --phase both is rejected with
    exit 2; a single --phase is accepted."""

    def test_resume_from_with_phase_both_exits_2(self) -> None:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            # --dry-run added as a belt-and-suspenders: the exit-2 guard is in
            # main() BEFORE run(), so it returns 2 regardless; if the guard ever
            # regressed, --dry-run keeps the fallthrough fully offline.
            rc = team_trades.main(["--resume-from", "2026-02-01", "--phase", "both", "--dry-run"])
        self.assertEqual(rc, 2)
        self.assertIn("--resume-from needs a single --phase", err.getvalue())

    def test_resume_from_default_phase_both_exits_2(self) -> None:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = team_trades.main(["--resume-from", "2026-02-01", "--dry-run"])
        self.assertEqual(rc, 2)  # --phase defaults to both
        self.assertIn("--resume-from needs a single --phase", err.getvalue())

    def test_resume_from_with_single_phase_accepted_dry_run(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = team_trades.main(
                ["--phase", "round", "--resume-from", "2026-02-01", "--dry-run"]
            )
        self.assertEqual(rc, 0)
        self.assertIn("--dry-run: nothing executed.", buf.getvalue())


class TeamTradesTwoPhaseDriveTests(unittest.TestCase):
    """--phase both DRIVES phase-1 then phase-2 (run_selector_reprocess once each,
    in order, both preflighted) over the same windows, with ONE shared pre-flight
    and ONE final dbt test. run_selector_reprocess is stubbed so no engine runs."""

    def test_both_drives_round_then_summary_once_each(self) -> None:
        calls: list[tuple[str, str, str, bool]] = []

        def spy(selector, label, log_prefix, args, *, preflighted=False):  # noqa: ANN001
            calls.append((selector, label, log_prefix, preflighted))
            return 0

        buf = io.StringIO()
        with mock.patch.object(team_trades, "preflight", return_value=True) as pf, \
             mock.patch.object(team_trades, "run_selector_reprocess", spy), \
             mock.patch.object(team_trades, "run_streamed", return_value=0) as rs, \
             mock.patch.object(rebuild, "gold_observability_report", None), \
             contextlib.redirect_stdout(buf):
            rc = team_trades.main(["--start", "2026-01-24", "--end", "2026-02-08"])

        self.assertEqual(rc, 0)
        pf.assert_called_once()  # pre-flight ONCE, shared by both phases
        self.assertEqual(
            calls,
            [
                (team_trades.PHASE1_SELECTOR, "team_round", "team_round", True),
                (team_trades.PHASE2_SELECTOR, "team_summary", "team_summary", True),
            ],
        )
        # Exactly one final dbt test, over the full gold layer via build_dbt_test_argv.
        rs.assert_called_once()
        self.assertEqual(
            rs.call_args.args[0],
            rebuild.build_dbt_test_argv(
                threads=1, dbt_exe=rebuild.DEFAULT_DBT_EXE, target="duckdb"
            ),
        )

    def test_round_only_runs_one_phase_no_final_test(self) -> None:
        calls: list[str] = []

        def spy(selector, label, log_prefix, args, *, preflighted=False):  # noqa: ANN001
            calls.append(selector)
            return 0

        buf = io.StringIO()
        with mock.patch.object(team_trades, "preflight", return_value=True), \
             mock.patch.object(team_trades, "run_selector_reprocess", spy), \
             mock.patch.object(team_trades, "run_streamed", return_value=0) as rs, \
             mock.patch.object(rebuild, "gold_observability_report", None), \
             contextlib.redirect_stdout(buf):
            rc = team_trades.main(["--phase", "round", "--start", "2026-01-24", "--end", "2026-02-08"])

        self.assertEqual(rc, 0)
        self.assertEqual(calls, [team_trades.PHASE1_SELECTOR])  # only phase-1
        rs.assert_not_called()  # round-only -> no final dbt test


class TeamTradesNoHistoryWipeGuardTests(unittest.TestCase):
    """SAFETY INVARIANT (AC5): full_refresh is False for BOTH phases,
    UNCONDITIONALLY, even under a hostile --reset — enforced by run() itself
    (hard-clears reset at the TOP), not merely by main(). We spy the full_refresh
    handed to rebuild.build_dbt_argv per window across BOTH phases."""

    def _spy_build_dbt_argv(self):
        captured: list[bool] = []
        real = rebuild.build_dbt_argv

        def spy(w, **kw):
            captured.append(kw["full_refresh"])
            return real(w, **kw)

        return captured, spy

    def test_direct_run_both_phases_with_reset_never_full_refresh(self) -> None:
        # Hostile input: reset=True, phase=both, a 4-window range.
        parser = rebuild.build_arg_parser()
        args = parser.parse_args(["--reset", "--start", "2026-01-24", "--end", "2026-02-21"])
        args.phase = "both"  # base parser has no --phase; set it as main() would
        self.assertTrue(args.reset)

        captured, spy = self._spy_build_dbt_argv()
        buf = io.StringIO()
        with mock.patch.object(team_trades, "preflight", return_value=True), \
             mock.patch.object(rebuild, "build_dbt_argv", spy), \
             mock.patch.object(rebuild, "run_streamed", return_value=0), \
             mock.patch.object(team_trades, "run_streamed", return_value=0), \
             mock.patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             mock.patch.object(rebuild, "gold_observability_report", None), \
             contextlib.redirect_stdout(buf):
            rc = team_trades.run(args, argv=["reprocess_team_trades_weekly.py", "--reset"])

        self.assertEqual(rc, 0)
        # 4 windows x 2 phases -> >= 8 per-window builds, all full_refresh=False.
        self.assertGreaterEqual(len(captured), 8)
        self.assertTrue(
            all(fr is False for fr in captured),
            f"history-wipe guard breached (both phases): full_refresh per window = {captured}",
        )
        # run() hard-cleared reset regardless of the caller.
        self.assertFalse(args.reset)

    def test_main_with_reset_both_phases_false_and_warns_once(self) -> None:
        captured, spy = self._spy_build_dbt_argv()
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(team_trades, "preflight", return_value=True), \
             mock.patch.object(rebuild, "build_dbt_argv", spy), \
             mock.patch.object(rebuild, "run_streamed", return_value=0), \
             mock.patch.object(team_trades, "run_streamed", return_value=0), \
             mock.patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             mock.patch.object(rebuild, "gold_observability_report", None), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = team_trades.main(["--reset", "--start", "2026-01-24", "--end", "2026-02-08"])

        self.assertEqual(rc, 0)
        self.assertGreaterEqual(len(captured), 4)  # 2 windows x 2 phases
        self.assertTrue(all(fr is False for fr in captured), captured)
        self.assertEqual(err.getvalue().count("--reset is IGNORED"), 1)


if __name__ == "__main__":
    unittest.main()
