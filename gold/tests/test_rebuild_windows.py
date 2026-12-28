"""Unit tests for the pure window-generation + command-builder logic in
``scripts/rebuild_gold_dbt_weekly.py``.

These tests are CI-safe: they import the driver module directly and exercise
only its pure functions. No dbt, Trino, docker, or subprocess is involved.
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import os
import shutil
import sys
import unittest
from pathlib import Path
from unittest import mock

# --------------------------------------------------------------------------- #
# Import the standalone driver module (it lives in scripts/, not a package).
# --------------------------------------------------------------------------- #
REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = REPO_ROOT / "scripts" / "rebuild_gold_dbt_weekly.py"

_spec = importlib.util.spec_from_file_location("rebuild_gold_dbt_weekly", SCRIPT_PATH)
assert _spec is not None and _spec.loader is not None
rebuild = importlib.util.module_from_spec(_spec)
sys.modules["rebuild_gold_dbt_weekly"] = rebuild
_spec.loader.exec_module(rebuild)


def d(s: str) -> dt.date:
    return dt.datetime.strptime(s, "%Y-%m-%d").date()


class WindowGenerationTests(unittest.TestCase):
    def test_default_weekly_sequence(self) -> None:
        """Default range/window reproduces the user's example sequence."""
        wins = rebuild.windows(d("2026-01-24"), d("2026-05-27"), 7)
        # First few windows must match the documented example exactly.
        self.assertEqual((wins[0].start_str, wins[0].end_str), ("2026-01-24", "2026-01-31"))
        self.assertEqual((wins[1].start_str, wins[1].end_str), ("2026-02-01", "2026-02-08"))
        self.assertEqual((wins[2].start_str, wins[2].end_str), ("2026-02-09", "2026-02-16"))

    def test_final_window_clamped_to_end(self) -> None:
        """The last window must clamp its end to the overall --end."""
        end = d("2026-05-27")
        wins = rebuild.windows(d("2026-01-24"), end, 7)
        self.assertEqual(wins[-1].end, end)
        # The final window must be shorter-or-equal to a full window.
        self.assertLessEqual((wins[-1].end - wins[-1].start).days, 7)

    def test_contiguous_no_gaps_no_overlaps(self) -> None:
        """Windows must tile [start, end] with no gaps and no overlaps."""
        start, end = d("2026-01-24"), d("2026-05-27")
        wins = rebuild.windows(start, end, 7)
        self.assertEqual(wins[0].start, start)
        self.assertEqual(wins[-1].end, end)
        for prev, cur in zip(wins, wins[1:]):
            # next start is exactly one day after the previous end.
            self.assertEqual(cur.start, prev.end + dt.timedelta(days=1))
            # strictly increasing, inclusive windows.
            self.assertLessEqual(prev.start, prev.end)

    def test_full_coverage_every_day_exactly_once(self) -> None:
        """Every calendar day in [start, end] is covered by exactly one window."""
        start, end = d("2026-01-24"), d("2026-03-02")
        wins = rebuild.windows(start, end, 7)
        covered: list[dt.date] = []
        for w in wins:
            day = w.start
            while day <= w.end:
                covered.append(day)
                day += dt.timedelta(days=1)
        expected_days = (end - start).days + 1
        self.assertEqual(len(covered), expected_days)
        self.assertEqual(len(set(covered)), expected_days)  # no duplicates (no overlap)

    def test_single_day_range(self) -> None:
        """start == end yields exactly one one-day window."""
        wins = rebuild.windows(d("2026-03-17"), d("2026-03-17"), 7)
        self.assertEqual(len(wins), 1)
        self.assertEqual(wins[0].start, wins[0].end)
        self.assertEqual(wins[0].index, 0)

    def test_end_before_start_is_empty(self) -> None:
        """end < start yields an empty list (handled gracefully, no crash)."""
        self.assertEqual(rebuild.windows(d("2026-03-17"), d("2026-03-01"), 7), [])

    def test_window_days_variations(self) -> None:
        """--window-days controls window length and count."""
        start, end = d("2026-01-01"), d("2026-01-31")
        # 1-day windows -> one window per day.
        daily = rebuild.windows(start, end, 1)
        # window_days=1 => each window is 2 inclusive days (ws, ws+1), then +1.
        self.assertEqual(daily[0].start_str, "2026-01-01")
        self.assertEqual(daily[0].end_str, "2026-01-02")
        self.assertEqual(daily[1].start_str, "2026-01-03")
        # 30-day window covering the whole month in one shot.
        monthly = rebuild.windows(start, end, 30)
        self.assertEqual(len(monthly), 1)
        self.assertEqual(monthly[0].start, start)
        self.assertEqual(monthly[0].end, end)

    def test_window_days_must_be_positive(self) -> None:
        with self.assertRaises(ValueError):
            rebuild.windows(d("2026-01-01"), d("2026-01-31"), 0)
        with self.assertRaises(ValueError):
            rebuild.windows(d("2026-01-01"), d("2026-01-31"), -3)

    def test_indices_are_sequential_from_zero(self) -> None:
        wins = rebuild.windows(d("2026-01-24"), d("2026-05-27"), 7)
        self.assertEqual([w.index for w in wins], list(range(len(wins))))


class WindowSelectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.all = rebuild.windows(d("2026-01-24"), d("2026-05-27"), 7)

    def test_no_resume_returns_all(self) -> None:
        self.assertEqual(rebuild.select_windows(self.all, None), self.all)

    def test_resume_from_keeps_window_covering_date(self) -> None:
        """--resume-from D keeps the window whose [start,end] contains D (and later)."""
        resume = d("2026-02-05")  # falls inside window 2 (02-01..02-08)
        selected = rebuild.select_windows(self.all, resume)
        self.assertEqual(selected[0].start_str, "2026-02-01")
        # No earlier window is included.
        self.assertTrue(all(w.end >= resume for w in selected))

    def test_resume_from_exact_window_start(self) -> None:
        resume = d("2026-02-01")
        selected = rebuild.select_windows(self.all, resume)
        self.assertEqual(selected[0].start_str, "2026-02-01")

    def test_resume_past_end_is_empty(self) -> None:
        self.assertEqual(rebuild.select_windows(self.all, d("2026-12-31")), [])


class FullRefreshDecisionTests(unittest.TestCase):
    """Only window index 0 of a full/--reset run may get --full-refresh."""

    def setUp(self) -> None:
        self.all = rebuild.windows(d("2026-01-24"), d("2026-05-27"), 7)

    def test_reset_full_run_window0_gets_full_refresh(self) -> None:
        selected = rebuild.select_windows(self.all, None)
        self.assertTrue(
            rebuild.is_full_refresh_window(
                selected[0], reset=True, resume_from=None, selected=selected
            )
        )

    def test_reset_full_run_later_windows_never_full_refresh(self) -> None:
        selected = rebuild.select_windows(self.all, None)
        for w in selected[1:]:
            self.assertFalse(
                rebuild.is_full_refresh_window(
                    w, reset=True, resume_from=None, selected=selected
                ),
                msg=f"window {w.index} must NOT be full-refresh",
            )

    def test_resume_never_full_refresh(self) -> None:
        """--resume-from must never produce a --full-refresh window."""
        resume = d("2026-02-01")
        selected = rebuild.select_windows(self.all, resume)
        for w in selected:
            self.assertFalse(
                rebuild.is_full_refresh_window(
                    w, reset=True, resume_from=resume, selected=selected
                )
            )

    def test_no_reset_never_full_refresh(self) -> None:
        selected = rebuild.select_windows(self.all, None)
        for w in selected:
            self.assertFalse(
                rebuild.is_full_refresh_window(
                    w, reset=False, resume_from=None, selected=selected
                )
            )

    def test_subset_default_no_reset_no_full_refresh(self) -> None:
        """A subset/backfill run WITHOUT --reset (the safe default) full-refreshes
        NO window — this prevents the data-loss footgun where a backfill would
        recreate every tag:gold table from only the subset's range, wiping history.
        """
        subset = rebuild.windows(d("2026-03-17"), d("2026-03-31"), 7)
        for w in subset:
            self.assertFalse(
                rebuild.is_full_refresh_window(
                    w, reset=False, resume_from=None, selected=subset
                ),
                msg=f"subset window {w.index} must NOT full-refresh without --reset",
            )

    def test_subset_explicit_reset_window0_only(self) -> None:
        """Only when --reset is explicitly passed does subset window 0 (and only
        window 0) full-refresh — the operator's explicit destructive choice."""
        subset = rebuild.windows(d("2026-03-17"), d("2026-03-31"), 7)
        self.assertTrue(
            rebuild.is_full_refresh_window(
                subset[0], reset=True, resume_from=None, selected=subset
            )
        )
        # but the second subset window must not, even with --reset.
        self.assertFalse(
            rebuild.is_full_refresh_window(
                subset[1], reset=True, resume_from=None, selected=subset
            )
        )


class CommandBuilderTests(unittest.TestCase):
    """Tests for ``build_dbt_argv`` and ``build_dbt_test_argv`` (host-venv dbt)."""

    def setUp(self) -> None:
        self.w = rebuild.Window(index=0, start=d("2026-01-24"), end=d("2026-01-31"))
        self.dbt_exe = "dbt"
        self.target = "duckdb"

    def test_full_refresh_run_command(self) -> None:
        """Window 0 full run uses 'dbt run --full-refresh' (test-each-window OFF)."""
        argv = rebuild.build_dbt_argv(
            self.w,
            full_refresh=True,
            test_each_window=False,
            threads=1,
            dbt_exe=self.dbt_exe,
            target=self.target,
        )
        self.assertIsInstance(argv, list)
        self.assertEqual(argv[0], "dbt")
        self.assertEqual(argv[1], "run")
        self.assertIn("--full-refresh", argv)
        self.assertIn("--threads", argv)
        self.assertIn("1", argv)
        self.assertIn("--select", argv)
        self.assertIn("+tag:gold", argv)
        # The window travels in the environment (build_window_env), not --vars.
        self.assertNotIn("--vars", argv)
        self.assertFalse(any("2026-01-24" in tok or "2026-01-31" in tok for tok in argv))
        # no container path in argv
        self.assertFalse(any("/workspace" in tok for tok in argv))

    def test_incremental_run_command_has_no_full_refresh(self) -> None:
        argv = rebuild.build_dbt_argv(
            self.w,
            full_refresh=False,
            test_each_window=False,
            threads=1,
            dbt_exe=self.dbt_exe,
            target=self.target,
        )
        self.assertNotIn("--full-refresh", argv)
        self.assertIn("run", argv)

    def test_test_each_window_uses_build(self) -> None:
        argv = rebuild.build_dbt_argv(
            self.w,
            full_refresh=True,
            test_each_window=True,
            threads=1,
            dbt_exe=self.dbt_exe,
            target=self.target,
        )
        self.assertIn("build", argv)
        self.assertIn("--full-refresh", argv)

    def test_test_each_window_incremental_uses_build(self) -> None:
        argv = rebuild.build_dbt_argv(
            self.w,
            full_refresh=False,
            test_each_window=True,
            threads=1,
            dbt_exe=self.dbt_exe,
            target=self.target,
        )
        self.assertIn("build", argv)
        self.assertNotIn("--full-refresh", argv)

    def test_final_test_command(self) -> None:
        argv = rebuild.build_dbt_test_argv(
            threads=1, dbt_exe=self.dbt_exe, target=self.target
        )
        self.assertIsInstance(argv, list)
        self.assertIn("test", argv)
        self.assertIn("--select", argv)
        self.assertIn("+tag:gold", argv)

    def test_seed_command(self) -> None:
        """build_dbt_seed_argv builds a plain 'dbt seed' argv."""
        argv = rebuild.build_dbt_seed_argv(
            threads=1, dbt_exe=self.dbt_exe, target=self.target
        )
        self.assertIsInstance(argv, list)
        self.assertEqual(argv[0], "dbt")
        self.assertIn("seed", argv)
        self.assertIn("--target", argv)
        target_idx = argv.index("--target")
        self.assertEqual(argv[target_idx + 1], "duckdb")
        self.assertIn("--threads", argv)
        threads_idx = argv.index("--threads")
        self.assertEqual(argv[threads_idx + 1], "1")
        # No --select: seeds are not window/tag-scoped like models.
        self.assertNotIn("--select", argv)
        # No --full-refresh / --vars: seeds have no incremental/window concept.
        self.assertNotIn("--full-refresh", argv)
        self.assertNotIn("--vars", argv)

    def test_argv_is_pure_list_no_shell_string(self) -> None:
        """build_dbt_argv returns a list of plain tokens; no shell quoting, no
        docker exec prefix, no /workspace container paths."""
        argv = rebuild.build_dbt_argv(
            self.w,
            full_refresh=False,
            test_each_window=False,
            threads=1,
            dbt_exe=self.dbt_exe,
            target=self.target,
        )
        self.assertIsInstance(argv, list)
        self.assertTrue(all(isinstance(t, str) for t in argv))
        # No docker or container references
        self.assertFalse(any("docker" in t or "esports-dbt" in t for t in argv))

    def test_target_is_forwarded(self) -> None:
        argv = rebuild.build_dbt_argv(
            self.w,
            full_refresh=False,
            test_each_window=False,
            threads=1,
            dbt_exe=self.dbt_exe,
            target="duckdb",
        )
        self.assertIn("--target", argv)
        target_idx = argv.index("--target")
        self.assertEqual(argv[target_idx + 1], "duckdb")

    def test_default_selector_is_full_lineage_gold_tag(self) -> None:
        """build_dbt_argv defaults to BUILD_SELECTOR (+tag:gold) when no selector
        is passed -- this test pins that default invariant."""
        self.assertEqual(rebuild.BUILD_SELECTOR, "+tag:gold")
        argv = rebuild.build_dbt_argv(
            self.w,
            full_refresh=False,
            test_each_window=False,
            threads=1,
            dbt_exe=self.dbt_exe,
            target=self.target,
        )
        select_idx = argv.index("--select")
        self.assertEqual(argv[select_idx + 1], "+tag:gold")
        self.assertEqual(argv[select_idx + 1], rebuild.BUILD_SELECTOR)


class ResolveDefaultDbtExeTests(unittest.TestCase):
    """Tests for ``resolve_default_dbt_exe``. Started as NO-BEHAVIOR-CHANGE
    characterization tests for the literal-present / literal-absent branches
    (item 0.5); an earlier change added the DBT_EXE env-var override and
    ``which("dbt")`` PATH-lookup branches plus priority-ordering coverage.
    The original two cases' assertions are preserved unchanged (present ->
    host path; absent + no env + no which -> "dbt")."""

    def test_literal_present_returns_host_exe_str(self) -> None:
        """When the literal host dbt.exe path exists, return its str() --
        matching ``str(_HOST_DBT_EXE)`` exactly."""
        result = rebuild.resolve_default_dbt_exe(
            env={}, path_exists=lambda: True, which=lambda _name: None
        )
        self.assertEqual(result, str(rebuild._HOST_DBT_EXE))

    def test_literal_absent_returns_bare_dbt(self) -> None:
        """When the literal host dbt.exe path does not exist, and there is
        no DBT_EXE env override and which("dbt") finds nothing on PATH,
        fall back to the bare string 'dbt' -- matching the prior inline
        else-branch."""
        result = rebuild.resolve_default_dbt_exe(
            env={}, path_exists=lambda: False, which=lambda _name: None
        )
        self.assertEqual(result, "dbt")

    def test_env_var_set_returns_env_value(self) -> None:
        """Branch 1: DBT_EXE env var, when set and non-empty, wins outright
        -- even when the host path also exists (see priority test below)."""
        result = rebuild.resolve_default_dbt_exe(
            env={"DBT_EXE": "/custom/path/dbt"},
            path_exists=lambda: False,
            which=lambda _name: None,
        )
        self.assertEqual(result, "/custom/path/dbt")

    def test_env_var_empty_string_falls_through(self) -> None:
        """An empty-string DBT_EXE is treated as unset (falsy), not as a
        valid override."""
        result = rebuild.resolve_default_dbt_exe(
            env={"DBT_EXE": ""}, path_exists=lambda: False, which=lambda _name: None
        )
        self.assertEqual(result, "dbt")

    def test_which_used_when_no_env_and_no_literal(self) -> None:
        """Branch 3: when DBT_EXE is unset and the host literal path does
        not exist, fall back to shutil.which("dbt") if it finds something."""
        result = rebuild.resolve_default_dbt_exe(
            env={},
            path_exists=lambda: False,
            which=lambda name: "/usr/bin/dbt" if name == "dbt" else None,
        )
        self.assertEqual(result, "/usr/bin/dbt")

    def test_all_branches_absent_returns_bare_dbt(self) -> None:
        """Branch 4: no env override, no literal path, no PATH hit -> bare
        'dbt' literal as last resort."""
        result = rebuild.resolve_default_dbt_exe(
            env={}, path_exists=lambda: False, which=lambda _name: None
        )
        self.assertEqual(result, "dbt")

    def test_priority_env_beats_path_and_which(self) -> None:
        """Priority ordering: env override wins even when both path_exists
        and which would also produce a usable result."""
        result = rebuild.resolve_default_dbt_exe(
            env={"DBT_EXE": "/from/env/dbt"},
            path_exists=lambda: True,
            which=lambda _name: "/from/which/dbt",
        )
        self.assertEqual(result, "/from/env/dbt")

    def test_priority_path_beats_which(self) -> None:
        """Priority ordering: literal host path wins over which("dbt") when
        there is no env override."""
        result = rebuild.resolve_default_dbt_exe(
            env={}, path_exists=lambda: True, which=lambda _name: "/from/which/dbt"
        )
        self.assertEqual(result, str(rebuild._HOST_DBT_EXE))

    def test_priority_which_beats_literal_dbt(self) -> None:
        """Priority ordering: which("dbt") wins over the bare 'dbt' literal
        when there is no env override and the literal path is absent."""
        result = rebuild.resolve_default_dbt_exe(
            env={}, path_exists=lambda: False, which=lambda _name: "/from/which/dbt"
        )
        self.assertEqual(result, "/from/which/dbt")

    def test_module_default_matches_current_filesystem_state(self) -> None:
        """DEFAULT_DBT_EXE (computed once at module load) must equal what
        resolve_default_dbt_exe produces when fed the SAME real deps the
        module used at import time (real env, real filesystem check, real
        PATH lookup), proving the seam reproduces today's module-load-time
        behavior byte-for-byte (no behavior change from the extraction) --
        env/PATH-agnostically, so this does not depend on whether DBT_EXE
        happens to be set or whether 'dbt' happens to be on PATH in the
        shell running the tests."""
        expected = rebuild.resolve_default_dbt_exe(
            env=os.environ, path_exists=rebuild._HOST_DBT_EXE.exists, which=shutil.which
        )
        self.assertEqual(rebuild.DEFAULT_DBT_EXE, expected)


class ResumeHintTests(unittest.TestCase):
    def test_resume_hint_strips_reset_and_prior_start(self) -> None:
        """resume_command_hint strips --reset and replaces --start with the window start."""
        w = rebuild.Window(index=3, start=d("2026-03-01"), end=d("2026-03-08"))
        argv = [
            "python",
            "scripts/rebuild_gold_dbt_weekly.py",
            "--reset",
            "--start",
            "2026-02-01",
            "--test-each-window",
        ]
        hint = rebuild.resume_command_hint(w, argv)
        self.assertIn("--start 2026-03-01", hint)
        self.assertNotIn("--reset", hint)
        # Only the new start should be present (the old one removed).
        self.assertEqual(hint.count("--start"), 1)
        self.assertIn("--test-each-window", hint)

    def test_resume_hint_handles_equals_form(self) -> None:
        w = rebuild.Window(index=1, start=d("2026-02-01"), end=d("2026-02-08"))
        argv = ["python", "scripts/rebuild_gold_dbt_weekly.py", "--start=2026-01-24"]
        hint = rebuild.resume_command_hint(w, argv)
        self.assertIn("--start 2026-02-01", hint)
        self.assertNotIn("2026-01-24", hint)

    def test_resume_hint_custom_script_name(self) -> None:
        """Reprocess scripts can pass their own name so the hint is correct."""
        w = rebuild.Window(index=2, start=d("2026-03-01"), end=d("2026-03-08"))
        argv = ["python", "scripts/reprocess_combat_weekly.py", "--end", "2026-04-01"]
        hint = rebuild.resume_command_hint(
            w, argv, script="scripts/reprocess_combat_weekly.py"
        )
        self.assertIn("scripts/reprocess_combat_weekly.py", hint)
        self.assertNotIn("rebuild_gold_dbt_weekly", hint)
        self.assertIn("--start 2026-03-01", hint)


class WindowEnvInjectionTests(unittest.TestCase):
    """DBT_WINDOW_START/END_DATE must be injected into every dbt subprocess env.

    Python gold marts read these vars directly and raise RuntimeError if absent.
    This suite patches ``run_streamed`` and ``preflight`` so no real dbt or
    filesystem is involved, then asserts the env dict passed to each window's
    subprocess call contains the correct date strings.
    """

    def _run_single_window(self, start_str: str, end_str: str) -> list:
        """Run the driver over a single window and return all run_streamed calls."""
        from unittest.mock import patch

        # Patch preflight to always pass (no real dbt needed).
        # Patch delta_scan_count_summary to return None (no real MinIO needed).
        # Patch gold_observability_report to return None (no real duckdb/MinIO needed;
        # observability must stay offline/fast in this suite, same as the
        # delta_scan telemetry it sits next to).
        # Patch run_streamed to capture calls and return exit code 0.
        with patch.object(rebuild, "preflight", return_value=True), \
             patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             patch.object(rebuild, "gold_observability_report", return_value=None), \
             patch.object(rebuild, "run_streamed", return_value=0) as mock_streamed:

            args = rebuild.build_arg_parser().parse_args([
                "--start", start_str,
                "--end", end_str,
            ])
            rebuild.run(args, argv=["python", "scripts/rebuild_gold_dbt_weekly.py"])
            return mock_streamed.call_args_list

    def _window_env(self, calls: list, call_index: int = 0) -> dict:
        """Extract the ``env`` kwarg from the ``call_index``'th WINDOWED
        ``run_streamed`` call -- i.e. calls whose env carries
        ``DBT_WINDOW_START_DATE``. This skips any non-windowed calls (e.g. the
        one-time 'dbt seed' step added, which passes no
        ``env`` kwarg at all), so this helper stays correct regardless of how
        many non-windowed subprocess calls precede the windows.
        """
        windowed = [
            c for c in calls
            if c.kwargs.get("env") and "DBT_WINDOW_START_DATE" in c.kwargs["env"]
        ]
        return windowed[call_index].kwargs["env"]

    def test_window_env_contains_start_date(self) -> None:
        """DBT_WINDOW_START_DATE must be the window start string."""
        calls = self._run_single_window("2026-03-17", "2026-03-17")
        # one 'dbt seed' + one window run + one final test
        self.assertEqual(len(calls), 3)
        env = self._window_env(calls, 0)
        self.assertIn("DBT_WINDOW_START_DATE", env)
        self.assertEqual(env["DBT_WINDOW_START_DATE"], "2026-03-17")

    def test_window_env_contains_end_date(self) -> None:
        """DBT_WINDOW_END_DATE must be the window end string."""
        calls = self._run_single_window("2026-03-17", "2026-03-17")
        env = self._window_env(calls, 0)
        self.assertIn("DBT_WINDOW_END_DATE", env)
        self.assertEqual(env["DBT_WINDOW_END_DATE"], "2026-03-17")

    def test_window_env_forces_partial_parse_on(self) -> None:
        """Every dbt invocation may reuse the project parse an earlier one saved."""
        from unittest.mock import patch

        with patch.dict(os.environ, {"DBT_PARTIAL_PARSE": "false"}):
            calls = self._run_single_window("2026-03-17", "2026-03-17")
        self.assertEqual(self._window_env(calls, 0)["DBT_PARTIAL_PARSE"], "true")

    def test_window_env_replaces_a_window_left_in_the_host_environment(self) -> None:
        from unittest.mock import patch

        stale = {"DBT_WINDOW_START_DATE": "1999-01-01", "DBT_WINDOW_END_DATE": "1999-01-02"}
        with patch.dict(os.environ, stale):
            calls = self._run_single_window("2026-03-17", "2026-03-18")
        env = self._window_env(calls, 0)
        self.assertEqual(env["DBT_WINDOW_START_DATE"], "2026-03-17")
        self.assertEqual(env["DBT_WINDOW_END_DATE"], "2026-03-18")

    def test_final_full_history_test_sees_no_window(self) -> None:
        """The closing ``dbt test`` reads accumulated history: a window exported in the
        operator's shell must not narrow it."""
        from unittest.mock import patch

        stale = {"DBT_WINDOW_START_DATE": "1999-01-01", "DBT_WINDOW_END_DATE": "1999-01-02"}
        with patch.dict(os.environ, stale):
            calls = self._run_single_window("2026-03-17", "2026-03-17")
        final = calls[-1]
        self.assertIn("test", final.args[0])
        env = final.kwargs["env"]
        self.assertNotIn("DBT_WINDOW_START_DATE", env)
        self.assertNotIn("DBT_WINDOW_END_DATE", env)

    def test_unwindowed_env_keeps_the_rest_of_the_environment(self) -> None:
        base = {"PATH": "/bin", "DBT_WINDOW_START_DATE": "a", "DBT_WINDOW_END_DATE": "b", "X": "1"}
        self.assertEqual(rebuild.build_unwindowed_env(base), {"PATH": "/bin", "X": "1"})

    def test_window_env_inherits_host_environment(self) -> None:
        """The subprocess env must include existing host env vars (PATH etc.)."""
        import os
        calls = self._run_single_window("2026-03-17", "2026-03-17")
        env = self._window_env(calls, 0)
        # PATH is present on every platform; it must survive the {**os.environ, ...} merge.
        if "PATH" in os.environ:
            self.assertIn("PATH", env)

    def test_window_env_contains_pythonpath_pointing_at_repo_root(self) -> None:
        """Every windowed dbt subprocess env must carry PYTHONPATH
        pointing at REPO_ROOT (the gold project root containing
        gold_pipeline/), so `import gold_pipeline` resolves inside the
        python model with no per-file sys.path mutation -- this is the
        host-venv-path half of the fix; the container half is the
        PYTHONPATH lake_runs sets on the gold run container."""
        calls = self._run_single_window("2026-03-17", "2026-03-17")
        env = self._window_env(calls, 0)
        self.assertIn("PYTHONPATH", env)
        self.assertIn(str(rebuild.REPO_ROOT), env["PYTHONPATH"].split(os.pathsep))

    def test_window_env_pythonpath_preserves_existing_value(self) -> None:
        """An existing PYTHONPATH in the host environment must survive
        alongside REPO_ROOT, not be clobbered -- build_window_env prepends,
        it does not overwrite."""
        from unittest.mock import patch

        with patch.dict(os.environ, {"PYTHONPATH": "/some/other/path"}):
            calls = self._run_single_window("2026-03-17", "2026-03-17")
        env = self._window_env(calls, 0)
        parts = env["PYTHONPATH"].split(os.pathsep)
        self.assertIn(str(rebuild.REPO_ROOT), parts)
        self.assertIn("/some/other/path", parts)

    def test_multi_window_each_has_correct_dates(self) -> None:
        """Each window in a multi-window run gets its own distinct date pair."""
        from unittest.mock import patch

        captured_envs = []

        def capture_streamed(argv, log_path, cwd=None, env=None):
            captured_envs.append(env)
            return 0

        with patch.object(rebuild, "preflight", return_value=True), \
             patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             patch.object(rebuild, "gold_observability_report", return_value=None), \
             patch.object(rebuild, "run_streamed", side_effect=capture_streamed):

            args = rebuild.build_arg_parser().parse_args([
                "--start", "2026-03-10",
                "--end", "2026-03-24",
            ])
            rebuild.run(args, argv=["python", "scripts/rebuild_gold_dbt_weekly.py"])

        # 1 'dbt seed' + 2 windows (10-17, 18-24) + 1 final test = 4 calls.
        # Only the 2 window calls carry per-window dates; the seed call passes
        # no env kwarg at all, and the final test call has no window vars.
        window_envs = [e for e in captured_envs if e and "DBT_WINDOW_START_DATE" in e]
        self.assertEqual(len(window_envs), 2)
        self.assertEqual(window_envs[0]["DBT_WINDOW_START_DATE"], "2026-03-10")
        self.assertEqual(window_envs[0]["DBT_WINDOW_END_DATE"], "2026-03-17")
        self.assertEqual(window_envs[1]["DBT_WINDOW_START_DATE"], "2026-03-18")
        self.assertEqual(window_envs[1]["DBT_WINDOW_END_DATE"], "2026-03-24")


class SeedStepTests(unittest.TestCase):
    """'dbt seed' must run once, before any window,
    UNLESS --test-each-window (where 'dbt build' loads seeds itself)."""

    def _run(self, extra_args: list[str]) -> list:
        from unittest.mock import patch

        with patch.object(rebuild, "preflight", return_value=True), \
             patch.object(rebuild, "delta_scan_count_summary", return_value=None), \
             patch.object(rebuild, "gold_observability_report", return_value=None), \
             patch.object(rebuild, "run_streamed", return_value=0) as mock_streamed:

            args = rebuild.build_arg_parser().parse_args([
                "--start", "2026-03-17", "--end", "2026-03-17", *extra_args,
            ])
            code = rebuild.run(args, argv=["python", "scripts/rebuild_gold_dbt_weekly.py"])
            self.assertEqual(code, 0)
            return mock_streamed.call_args_list

    def test_default_mode_runs_seed_once_before_any_window(self) -> None:
        calls = self._run([])
        # First subprocess call must be 'dbt seed', before the window run.
        first_argv = calls[0].args[0]
        self.assertIn("seed", first_argv)
        # Exactly one seed call across the whole run.
        seed_calls = [c for c in calls if "seed" in c.args[0]]
        self.assertEqual(len(seed_calls), 1)

    def test_seed_argv_uses_configured_target_and_threads(self) -> None:
        calls = self._run(["--target", "duckdb", "--threads", "1"])
        seed_argv = calls[0].args[0]
        self.assertEqual(
            seed_argv,
            rebuild.build_dbt_seed_argv(threads=1, dbt_exe=rebuild.DEFAULT_DBT_EXE, target="duckdb"),
        )

    def test_seed_failure_aborts_before_any_window_run(self) -> None:
        """A non-zero 'dbt seed' exit must stop the run before window 1 executes."""
        from unittest.mock import patch

        with patch.object(rebuild, "preflight", return_value=True), \
             patch.object(rebuild, "run_streamed", return_value=1) as mock_streamed:
            args = rebuild.build_arg_parser().parse_args(["--start", "2026-03-17", "--end", "2026-03-17"])
            code = rebuild.run(args, argv=["python", "scripts/rebuild_gold_dbt_weekly.py"])
        self.assertEqual(code, 1)
        # Only the seed call was attempted -- no window run, no final test.
        self.assertEqual(mock_streamed.call_count, 1)
        self.assertIn("seed", mock_streamed.call_args_list[0].args[0])

    def test_test_each_window_skips_explicit_seed_step(self) -> None:
        """--test-each-window must NOT trigger a separate 'dbt seed' call
        ('dbt build' loads seeds itself as an ancestor of +tag:gold)."""
        calls = self._run(["--test-each-window"])
        seed_calls = [c for c in calls if "seed" in c.args[0]]
        self.assertEqual(len(seed_calls), 0)
        # The (only) call should be the window's 'dbt build'.
        self.assertEqual(len(calls), 1)
        self.assertIn("build", calls[0].args[0])


class ArgParserDefaultTests(unittest.TestCase):
    """--full-refresh must be opt-in: --reset defaults to False."""

    def test_no_flags_reset_defaults_false(self) -> None:
        """Parsing with no flags yields the safe default reset=False."""
        args = rebuild.build_arg_parser().parse_args([])
        self.assertFalse(args.reset)

    def test_reset_flag_sets_true(self) -> None:
        args = rebuild.build_arg_parser().parse_args(["--reset"])
        self.assertTrue(args.reset)

    def test_no_reset_flag_sets_false(self) -> None:
        args = rebuild.build_arg_parser().parse_args(["--no-reset"])
        self.assertFalse(args.reset)


class TelemetryPathTests(unittest.TestCase):
    """The telemetry table path follows the shared GOLD_PREFIX rule."""

    def _path(self, gold_prefix: str | None) -> str:
        env = {} if gold_prefix is None else {"GOLD_PREFIX": gold_prefix}
        with mock.patch.dict(os.environ, env):
            if gold_prefix is None:
                os.environ.pop("GOLD_PREFIX", None)
            return rebuild.telemetry_table_path("bucket-under-test")

    def test_default_prefix(self) -> None:
        self.assertEqual(
            self._path(None), "s3://bucket-under-test/warehouse/gold/gold_opening_duels"
        )

    def test_custom_prefix_is_honoured(self) -> None:
        self.assertEqual(
            self._path("/scratch/gold/"), "s3://bucket-under-test/scratch/gold/gold_opening_duels"
        )


class TelemetryConnectionTests(unittest.TestCase):
    def test_the_count_connection_has_the_lake_http_settings_before_it_scans(self) -> None:
        duckdb_module = mock.MagicMock()
        connection = duckdb_module.connect.return_value
        connection.execute.return_value.fetchone.return_value = (7,)
        environment = {
            "OVH_S3_ENDPOINT_URL": "https://s3.example.invalid",
            "OVH_S3_ACCESS_KEY_ID": "test-access-key",
            "OVH_S3_SECRET_ACCESS_KEY": "test-secret-key",
            "OVH_S3_BUCKET": "test-lake-bucket",
            "OVH_S3_REGION": "waw",
        }
        window = rebuild.Window(0, d("2026-01-01"), d("2026-01-07"))

        with mock.patch.dict(os.environ, environment), mock.patch.dict(
            sys.modules, {"duckdb": duckdb_module}
        ):
            summary = rebuild.delta_scan_count_summary(window)

        statements = [call.args[0] for call in connection.execute.call_args_list]
        scan = next(i for i, statement in enumerate(statements) if "delta_scan" in statement)
        self.assertIn("SET GLOBAL http_timeout = 30", statements[:scan])
        self.assertEqual(summary, "gold_opening_duels rows in window: 7")


if __name__ == "__main__":
    unittest.main()
