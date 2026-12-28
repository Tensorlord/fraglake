"""Unit tests for ``gold_pipeline/gold_metrics.py``.

All tests are fully offline: no duckdb, no MinIO/S3, no network. I/O-touching
functions (:func:`append_snapshot`, :func:`read_last_snapshot`) use
``tempfile``/``tmp_path``-style temporary files; :func:`snapshot_table` (the
only function that imports duckdb) is exercised only via monkeypatch-style
stubbing, never called for real.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from gold_pipeline import gold_metrics as gm


# --------------------------------------------------------------------------- #
# compute_row_delta
# --------------------------------------------------------------------------- #
class ComputeRowDeltaTests(unittest.TestCase):
    def test_basic_increase(self) -> None:
        delta, rel = gm.compute_row_delta(150, 100)
        self.assertEqual(delta, 50)
        self.assertAlmostEqual(rel, 0.5)

    def test_basic_decrease(self) -> None:
        delta, rel = gm.compute_row_delta(50, 100)
        self.assertEqual(delta, -50)
        self.assertAlmostEqual(rel, -0.5)

    def test_no_change(self) -> None:
        delta, rel = gm.compute_row_delta(100, 100)
        self.assertEqual(delta, 0)
        self.assertAlmostEqual(rel, 0.0)

    def test_current_none_yields_none_none(self) -> None:
        self.assertEqual(gm.compute_row_delta(None, 100), (None, None))

    def test_previous_none_yields_none_none(self) -> None:
        """No baseline yet (first run) -- unknown delta, not zero delta."""
        self.assertEqual(gm.compute_row_delta(100, None), (None, None))

    def test_both_none(self) -> None:
        self.assertEqual(gm.compute_row_delta(None, None), (None, None))

    def test_previous_zero_current_nonzero_relative_is_none(self) -> None:
        """Division by zero baseline is meaningless; row_delta still computed."""
        delta, rel = gm.compute_row_delta(10, 0)
        self.assertEqual(delta, 10)
        self.assertIsNone(rel)

    def test_previous_zero_current_zero(self) -> None:
        delta, rel = gm.compute_row_delta(0, 0)
        self.assertEqual(delta, 0)
        self.assertEqual(rel, 0.0)

    def test_current_zero_previous_nonzero(self) -> None:
        delta, rel = gm.compute_row_delta(0, 40)
        self.assertEqual(delta, -40)
        self.assertAlmostEqual(rel, -1.0)


# --------------------------------------------------------------------------- #
# detect_anomaly
# --------------------------------------------------------------------------- #
class DetectAnomalyTests(unittest.TestCase):
    def test_unknown_current_never_anomaly(self) -> None:
        is_anom, reason = gm.detect_anomaly(None, 100)
        self.assertFalse(is_anom)
        self.assertIsNone(reason)

    def test_unknown_previous_never_anomaly(self) -> None:
        """No baseline (first run) is not itself an anomaly."""
        is_anom, reason = gm.detect_anomaly(100, None)
        self.assertFalse(is_anom)
        self.assertIsNone(reason)

    def test_zero_to_nonzero_always_flagged(self) -> None:
        """0 -> nonzero is flagged even for a tiny count (below baseline floor)."""
        is_anom, reason = gm.detect_anomaly(3, 0)
        self.assertTrue(is_anom)
        self.assertIn("0", reason)

    def test_nonzero_to_zero_always_flagged(self) -> None:
        is_anom, reason = gm.detect_anomaly(0, 500)
        self.assertTrue(is_anom)
        self.assertIn("0", reason)

    def test_zero_to_zero_not_flagged(self) -> None:
        is_anom, reason = gm.detect_anomaly(0, 0)
        self.assertFalse(is_anom)
        self.assertIsNone(reason)

    def test_small_n_swing_below_floor_not_flagged(self) -> None:
        """A 2 -> 4 rows swing (100% relative change) is noise below the floor."""
        is_anom, reason = gm.detect_anomaly(4, 2, baseline_floor=20)
        self.assertFalse(is_anom)
        self.assertIsNone(reason)

    def test_large_relative_increase_above_floor_flagged(self) -> None:
        """>50% increase with previous >= floor is flagged."""
        is_anom, reason = gm.detect_anomaly(200, 100, baseline_floor=20)
        self.assertTrue(is_anom)
        self.assertIn("increase", reason)

    def test_large_relative_decrease_above_floor_flagged(self) -> None:
        is_anom, reason = gm.detect_anomaly(40, 100, baseline_floor=20)
        self.assertTrue(is_anom)
        self.assertIn("decrease", reason)

    def test_exactly_at_threshold_not_flagged(self) -> None:
        """Exactly 50% relative delta is NOT > threshold (strict inequality)."""
        is_anom, reason = gm.detect_anomaly(150, 100, relative_delta_threshold=0.5)
        self.assertFalse(is_anom)
        self.assertIsNone(reason)

    def test_just_above_threshold_flagged(self) -> None:
        is_anom, reason = gm.detect_anomaly(151, 100, relative_delta_threshold=0.5)
        self.assertTrue(is_anom)

    def test_previous_exactly_at_floor_is_eligible(self) -> None:
        """previous == baseline_floor is eligible for relative-delta flagging."""
        is_anom, reason = gm.detect_anomaly(31, 20, baseline_floor=20)  # +55%
        self.assertTrue(is_anom)

    def test_previous_one_below_floor_not_eligible(self) -> None:
        is_anom, reason = gm.detect_anomaly(30, 19, baseline_floor=20)  # +57.9%, but below floor
        self.assertFalse(is_anom)

    def test_small_relative_change_above_floor_not_flagged(self) -> None:
        """A modest change well within threshold is not flagged."""
        is_anom, reason = gm.detect_anomaly(110, 100, baseline_floor=20)
        self.assertFalse(is_anom)

    def test_custom_threshold_is_respected(self) -> None:
        """A stricter (lower) threshold flags a delta the default would not."""
        is_anom, reason = gm.detect_anomaly(120, 100, relative_delta_threshold=0.1, baseline_floor=20)
        self.assertTrue(is_anom)


# --------------------------------------------------------------------------- #
# build_table_metrics
# --------------------------------------------------------------------------- #
class BuildTableMetricsTests(unittest.TestCase):
    def test_assembles_full_record(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 150, "2026-01-07", 100
        )
        self.assertEqual(m.table, "gold_trades")
        self.assertEqual(m.window_start, "2026-01-01")
        self.assertEqual(m.window_end, "2026-01-07")
        self.assertEqual(m.row_count, 150)
        self.assertEqual(m.max_match_date, "2026-01-07")
        self.assertEqual(m.previous_row_count, 100)
        self.assertEqual(m.row_delta, 50)
        self.assertAlmostEqual(m.relative_delta, 0.5)
        self.assertFalse(m.is_anomaly)
        self.assertIsNone(m.anomaly_reason)

    def test_first_run_no_baseline(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 150, "2026-01-07", None
        )
        self.assertIsNone(m.previous_row_count)
        self.assertIsNone(m.row_delta)
        self.assertIsNone(m.relative_delta)
        self.assertFalse(m.is_anomaly)

    def test_snapshot_failure_row_count_none(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", None, None, 100
        )
        self.assertIsNone(m.row_count)
        self.assertIsNone(m.max_match_date)
        self.assertFalse(m.is_anomaly)

    def test_anomaly_flows_through(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 0, None, 500
        )
        self.assertTrue(m.is_anomaly)
        self.assertIn("dropped", m.anomaly_reason)

    def test_to_dict_roundtrip_keys(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 150, "2026-01-07", 100
        )
        d = m.to_dict()
        self.assertEqual(
            set(d.keys()),
            {
                "table",
                "window_start",
                "window_end",
                "row_count",
                "max_match_date",
                "previous_row_count",
                "row_delta",
                "relative_delta",
                "is_anomaly",
                "anomaly_reason",
            },
        )
        self.assertEqual(d["table"], "gold_trades")


# --------------------------------------------------------------------------- #
# format_metrics_line
# --------------------------------------------------------------------------- #
class FormatMetricsLineTests(unittest.TestCase):
    def test_normal_line_contains_table_rows_freshness(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 150, "2026-01-07", 100
        )
        line = gm.format_metrics_line(m)
        self.assertIn("gold_trades", line)
        self.assertIn("rows=150", line)
        self.assertIn("2026-01-07", line)
        self.assertIn("+50", line)
        self.assertNotIn("ANOMALY", line)

    def test_anomaly_line_contains_anomaly_tag(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 0, None, 500
        )
        line = gm.format_metrics_line(m)
        self.assertIn("ANOMALY", line)

    def test_unavailable_row_count_line(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", None, None, 100
        )
        line = gm.format_metrics_line(m)
        self.assertIn("unavailable", line)

    def test_no_baseline_line(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 150, "2026-01-07", None
        )
        line = gm.format_metrics_line(m)
        self.assertIn("no previous baseline", line)

    def test_format_never_raises_on_any_valid_metrics(self) -> None:
        """Smoke test across representative inputs; formatting must not raise."""
        cases = [
            (150, "2026-01-07", 100),
            (0, None, 0),
            (None, None, None),
            (5, "2026-01-01", None),
        ]
        for row_count, max_date, previous in cases:
            m = gm.build_table_metrics(
                "gold_x", "2026-01-01", "2026-01-07", row_count, max_date, previous
            )
            line = gm.format_metrics_line(m)
            self.assertIsInstance(line, str)
            self.assertIn("gold_x", line)


# --------------------------------------------------------------------------- #
# JSONL history log round-trip (real temp files, no live I/O to MinIO)
# --------------------------------------------------------------------------- #
class JsonlHistoryLogTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmpdir.cleanup)
        self.log_path = Path(self._tmpdir.name) / "logs" / "gold_metrics_history.jsonl"

    def test_read_last_snapshot_missing_file_returns_none(self) -> None:
        self.assertIsNone(
            gm.read_last_snapshot(
                "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
            )
        )

    def test_append_then_read_round_trip(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 150, "2026-01-07", 100
        )
        ok = gm.append_snapshot(m, history_log=self.log_path)
        self.assertTrue(ok)
        self.assertTrue(self.log_path.exists())

        last = gm.read_last_snapshot(
            "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
        )
        self.assertIsNotNone(last)
        self.assertEqual(last["table"], "gold_trades")
        self.assertEqual(last["row_count"], 150)

    def test_append_creates_parent_directories(self) -> None:
        nested = Path(self._tmpdir.name) / "a" / "b" / "c" / "history.jsonl"
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 10, "2026-01-07", None
        )
        ok = gm.append_snapshot(m, history_log=nested)
        self.assertTrue(ok)
        self.assertTrue(nested.exists())

    def test_multiple_appends_are_additive_not_overwriting(self) -> None:
        m1 = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 100, "2026-01-07", None
        )
        m2 = gm.build_table_metrics(
            "gold_trades", "2026-01-08", "2026-01-14", 120, "2026-01-14", 100
        )
        gm.append_snapshot(m1, history_log=self.log_path)
        gm.append_snapshot(m2, history_log=self.log_path)

        lines = self.log_path.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(len(lines), 2)

    def test_read_last_snapshot_returns_most_recent_for_same_window(self) -> None:
        """Two records for the SAME (table, window) -> the LAST one wins."""
        m1 = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 100, "2026-01-07", None
        )
        # Same window rebuilt later with a different count.
        m2 = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 120, "2026-01-07", 100
        )
        gm.append_snapshot(m1, history_log=self.log_path)
        gm.append_snapshot(m2, history_log=self.log_path)

        last = gm.read_last_snapshot(
            "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
        )
        self.assertEqual(last["row_count"], 120)

    def test_read_last_snapshot_is_keyed_on_window_not_just_table(self) -> None:
        """A DIFFERENT calendar window is NOT used as the baseline for this
        window -- the baseline must be the SAME window's prior build. This is
        the core review fix: keying on table alone would compare
        contiguous windows to each other (flagging normal seasonal drift)."""
        # A record exists for gold_trades, but for a DIFFERENT window.
        other_window = gm.build_table_metrics(
            "gold_trades", "2026-01-08", "2026-01-14", 9999, "2026-01-14", None
        )
        gm.append_snapshot(other_window, history_log=self.log_path)

        # Looking up the 01-01..01-07 window must NOT return the 01-08 record.
        last = gm.read_last_snapshot(
            "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
        )
        self.assertIsNone(last)

        # And the 01-08 window DOES return its own record.
        last_other = gm.read_last_snapshot(
            "gold_trades", "2026-01-08", "2026-01-14", history_log=self.log_path
        )
        self.assertIsNotNone(last_other)
        self.assertEqual(last_other["row_count"], 9999)

    def test_read_last_snapshot_filters_by_table_within_same_window(self) -> None:
        """Records for a different table (same window) must not be returned."""
        m_trades = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 100, "2026-01-07", None
        )
        m_econ = gm.build_table_metrics(
            "gold_economy_round", "2026-01-01", "2026-01-07", 999, "2026-01-07", None
        )
        gm.append_snapshot(m_trades, history_log=self.log_path)
        gm.append_snapshot(m_econ, history_log=self.log_path)

        last = gm.read_last_snapshot(
            "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
        )
        self.assertEqual(last["row_count"], 100)

    def test_read_last_snapshot_unknown_table_returns_none(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 100, "2026-01-07", None
        )
        gm.append_snapshot(m, history_log=self.log_path)
        self.assertIsNone(
            gm.read_last_snapshot(
                "gold_nonexistent", "2026-01-01", "2026-01-07", history_log=self.log_path
            )
        )

    def test_read_last_snapshot_skips_malformed_lines(self) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.log_path.open("w", encoding="utf-8") as fh:
            fh.write("not valid json\n")
            fh.write(
                json.dumps(
                    {
                        "table": "gold_trades",
                        "window_start": "2026-01-01",
                        "window_end": "2026-01-07",
                        "row_count": 77,
                    }
                )
                + "\n"
            )
            fh.write("\n")  # blank line
        last = gm.read_last_snapshot(
            "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
        )
        self.assertEqual(last["row_count"], 77)

    def test_appended_record_is_valid_json_line(self) -> None:
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 150, "2026-01-07", 100
        )
        gm.append_snapshot(m, history_log=self.log_path)
        line = self.log_path.read_text(encoding="utf-8").strip()
        parsed = json.loads(line)  # must not raise
        self.assertEqual(parsed["table"], "gold_trades")


# --------------------------------------------------------------------------- #
# JSONL log compaction / growth bounding.
# --------------------------------------------------------------------------- #
class HistoryLogCompactionTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmpdir.cleanup)
        self.log_path = Path(self._tmpdir.name) / "gold_metrics_history.jsonl"

    def _append_raw(self, table, ws, we, row_count) -> None:
        """Append without triggering compaction (compact_threshold=0)."""
        m = gm.build_table_metrics(table, ws, we, row_count, we, None)
        gm.append_snapshot(m, history_log=self.log_path, compact_threshold=0)

    def test_compact_missing_file_is_noop_success(self) -> None:
        self.assertTrue(gm.compact_history_log(self.log_path))
        self.assertFalse(self.log_path.exists())

    def test_compact_keeps_only_latest_per_key(self) -> None:
        for rc in (1, 2, 3, 4, 5):
            self._append_raw("gold_trades", "2026-01-01", "2026-01-07", rc)
        self.assertEqual(len(self.log_path.read_text().strip().splitlines()), 5)

        self.assertTrue(gm.compact_history_log(self.log_path))
        lines = self.log_path.read_text().strip().splitlines()
        self.assertEqual(len(lines), 1)
        # The LATEST record's row_count (5) must be the survivor.
        last = gm.read_last_snapshot(
            "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
        )
        self.assertEqual(last["row_count"], 5)

    def test_compact_preserves_distinct_keys(self) -> None:
        """Different (table, window) keys must all survive compaction; only
        duplicates within a key collapse to the latest."""
        self._append_raw("gold_trades", "2026-01-01", "2026-01-07", 10)
        self._append_raw("gold_trades", "2026-01-01", "2026-01-07", 11)  # dup -> collapses
        self._append_raw("gold_economy_round", "2026-01-01", "2026-01-07", 20)
        self._append_raw("gold_trades", "2026-01-08", "2026-01-14", 30)  # diff window

        gm.compact_history_log(self.log_path)
        lines = self.log_path.read_text().strip().splitlines()
        self.assertEqual(len(lines), 3)  # 3 distinct keys

        self.assertEqual(
            gm.read_last_snapshot(
                "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
            )["row_count"],
            11,  # latest for that key
        )
        self.assertEqual(
            gm.read_last_snapshot(
                "gold_economy_round", "2026-01-01", "2026-01-07", history_log=self.log_path
            )["row_count"],
            20,
        )
        self.assertEqual(
            gm.read_last_snapshot(
                "gold_trades", "2026-01-08", "2026-01-14", history_log=self.log_path
            )["row_count"],
            30,
        )

    def test_compact_skips_malformed_lines(self) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.log_path.open("w", encoding="utf-8") as fh:
            fh.write("garbage not json\n")
            fh.write(
                json.dumps(
                    {
                        "table": "gold_trades",
                        "window_start": "2026-01-01",
                        "window_end": "2026-01-07",
                        "row_count": 99,
                    }
                )
                + "\n"
            )
        gm.compact_history_log(self.log_path)
        lines = self.log_path.read_text().strip().splitlines()
        self.assertEqual(len(lines), 1)  # malformed line dropped
        self.assertEqual(json.loads(lines[0])["row_count"], 99)

    def test_append_triggers_compaction_past_threshold(self) -> None:
        """Once the file crosses compact_threshold lines, the next append
        compacts it back down to one record per key without losing the latest."""
        threshold = 5
        # Write threshold+1 duplicate records for ONE key, but disable
        # compaction on all but the final append so we control when it fires.
        for rc in range(threshold):
            m = gm.build_table_metrics(
                "gold_trades", "2026-01-01", "2026-01-07", rc, "2026-01-07", None
            )
            gm.append_snapshot(m, history_log=self.log_path, compact_threshold=0)
        # File now has `threshold` lines; this append pushes it to threshold+1
        # and should trigger compaction (threshold+1 > threshold).
        final = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 777, "2026-01-07", None
        )
        ok = gm.append_snapshot(
            final, history_log=self.log_path, compact_threshold=threshold
        )
        self.assertTrue(ok)

        lines = self.log_path.read_text().strip().splitlines()
        self.assertEqual(len(lines), 1)  # compacted to one record for the key
        last = gm.read_last_snapshot(
            "gold_trades", "2026-01-01", "2026-01-07", history_log=self.log_path
        )
        self.assertEqual(last["row_count"], 777)  # latest record survived

    def test_append_below_threshold_does_not_compact(self) -> None:
        """Below the threshold the log stays append-only (no premature rewrite)."""
        for rc in (1, 2, 3):
            m = gm.build_table_metrics(
                "gold_trades", "2026-01-01", "2026-01-07", rc, "2026-01-07", None
            )
            gm.append_snapshot(m, history_log=self.log_path, compact_threshold=100)
        lines = self.log_path.read_text().strip().splitlines()
        self.assertEqual(len(lines), 3)  # all three retained, not compacted


# --------------------------------------------------------------------------- #
# gold_observability_report (end-to-end, but with snapshot_table monkeypatched
# so no real duckdb/MinIO is ever touched).
# --------------------------------------------------------------------------- #
class GoldObservabilityReportTests(unittest.TestCase):
    def setUp(self) -> None:
        from unittest.mock import patch

        self._tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmpdir.cleanup)
        self.log_path = Path(self._tmpdir.name) / "gold_metrics_history.jsonl"

        # Keep every report test fully offline/fast: stub the DuckDB connection
        # opener so gold_observability_report never attempts a real duckdb
        # connect + secret write. Individual tests that assert on connection
        # reuse re-patch it locally.
        conn_patch = patch.object(gm, "open_metrics_connection", return_value=None)
        conn_patch.start()
        self.addCleanup(conn_patch.stop)

    def test_empty_tables_returns_none(self) -> None:
        result = gm.gold_observability_report(
            "2026-01-01", "2026-01-07", tables=[], history_log=self.log_path
        )
        self.assertIsNone(result)

    def test_report_with_stubbed_snapshot_produces_lines_for_all_tables(self) -> None:
        from unittest.mock import patch

        with patch.object(gm, "snapshot_table", return_value=(100, "2026-01-07")):
            result = gm.gold_observability_report(
                "2026-01-01",
                "2026-01-07",
                tables=["gold_trades", "gold_economy_round"],
                history_log=self.log_path,
            )
        self.assertIsNotNone(result)
        self.assertIn("gold_trades", result)
        self.assertIn("gold_economy_round", result)
        self.assertEqual(result.count("\n") + 1, 2)

    def test_report_persists_snapshot_and_detects_same_window_rerun_delta(self) -> None:
        """A SAME-window re-run whose count jumped is flagged relative to the
        window's OWN persisted baseline (the core window-keying fix)."""
        from unittest.mock import patch

        # First build of the 01-01..01-07 window: 100 rows, no baseline yet.
        with patch.object(gm, "snapshot_table", return_value=(100, "2026-01-07")):
            first = gm.gold_observability_report(
                "2026-01-01", "2026-01-07", tables=["gold_trades"], history_log=self.log_path
            )
        self.assertIn("no previous baseline", first)
        self.assertNotIn("ANOMALY", first)

        # Re-run the SAME window; count jumped 100 -> 500 -> flagged vs its own baseline.
        with patch.object(gm, "snapshot_table", return_value=(500, "2026-01-07")):
            rerun = gm.gold_observability_report(
                "2026-01-01", "2026-01-07", tables=["gold_trades"], history_log=self.log_path
            )
        self.assertIn("ANOMALY", rerun)
        self.assertIn("+400", rerun)

    def test_report_does_not_use_a_different_window_as_baseline(self) -> None:
        """A contiguous NEXT window with a very different count is NOT compared
        against the prior window -- it reports 'no previous baseline', so normal
        week-to-week volume drift is never flagged as an anomaly."""
        from unittest.mock import patch

        with patch.object(gm, "snapshot_table", return_value=(100, "2026-01-07")):
            gm.gold_observability_report(
                "2026-01-01", "2026-01-07", tables=["gold_trades"], history_log=self.log_path
            )

        # A DIFFERENT window with 5x the rows: must NOT be flagged (no same-window baseline).
        with patch.object(gm, "snapshot_table", return_value=(500, "2026-01-14")):
            result = gm.gold_observability_report(
                "2026-01-08", "2026-01-14", tables=["gold_trades"], history_log=self.log_path
            )
        self.assertIn("no previous baseline", result)
        self.assertNotIn("ANOMALY", result)

    def test_report_propagates_when_snapshot_table_raises(self) -> None:
        """snapshot_table is documented as never-raising in production (its own
        bare-except guarantees that). gold_observability_report itself does NOT
        add a second inner swallow -- the actual best-effort boundary is the
        DRIVER's guarded try/except call site. So if a caller bypasses
        snapshot_table's contract (e.g. a broken monkeypatch that raises), the
        exception propagates out of the report. This documents that boundary."""
        from unittest.mock import patch

        def _boom(table, start, end, conn=None):
            if table == "gold_trades":
                raise RuntimeError("simulated duckdb failure")
            return 10, "2026-01-07"

        with patch.object(gm, "snapshot_table", side_effect=_boom):
            with self.assertRaises(RuntimeError):
                gm.gold_observability_report(
                    "2026-01-01", "2026-01-07", tables=["gold_trades"], history_log=self.log_path
                )

    def test_default_tables_excludes_dims_and_lifetime_rollup(self) -> None:
        self.assertNotIn("dim_players", gm.GOLD_OBSERVED_TABLES)
        self.assertNotIn("dim_team", gm.GOLD_OBSERVED_TABLES)
        self.assertNotIn("gold_player_position_density_total", gm.GOLD_OBSERVED_TABLES)

    def test_default_tables_count(self) -> None:
        """Sanity: the observed set matches the ~15 windowed terminal marts."""
        self.assertEqual(len(gm.GOLD_OBSERVED_TABLES), 15)

    def test_report_reuses_single_connection_across_tables(self) -> None:
        """The report opens ONE connection and passes it to every table's
        snapshot_table call (secret-churn fix): 15x -> 1x per window."""
        from unittest.mock import MagicMock, patch

        fake_conn = MagicMock(name="duckdb_conn")
        seen_conns = []

        def _capture(table, start, end, conn=None):
            seen_conns.append(conn)
            return 10, "2026-01-07"

        with patch.object(gm, "open_metrics_connection", return_value=fake_conn), \
             patch.object(gm, "snapshot_table", side_effect=_capture):
            gm.gold_observability_report(
                "2026-01-01",
                "2026-01-07",
                tables=["gold_trades", "gold_economy_round", "gold_weapon_usage"],
                history_log=self.log_path,
            )

        # Every table got the SAME shared connection object.
        self.assertEqual(len(seen_conns), 3)
        self.assertTrue(all(c is fake_conn for c in seen_conns))
        # The shared connection was closed exactly once at the end.
        fake_conn.close.assert_called_once()


# --------------------------------------------------------------------------- #
# snapshot_table best-effort contract (no real duckdb/MinIO; import forced to
# fail so the bare-except path is exercised offline).
# --------------------------------------------------------------------------- #
class SnapshotTableContractTests(unittest.TestCase):
    @staticmethod
    def _lake_settings():
        from cs_platform_common.lake_access import LakeSettings

        return LakeSettings.from_environment(
            {
                "OVH_S3_ENDPOINT_URL": "https://s3.waw.io.cloud.ovh.net",
                "OVH_S3_ACCESS_KEY_ID": "test-access-key",
                "OVH_S3_SECRET_ACCESS_KEY": "test-secret-key",
                "OVH_S3_BUCKET": "test-lake-bucket",
                "OVH_S3_REGION": "waw",
            }
        )

    def test_metrics_connection_has_the_lake_http_settings(self) -> None:
        from unittest.mock import patch

        from cs_platform_common.lake_access import LakeSettings

        settings = self._lake_settings()
        with patch.object(LakeSettings, "from_environment", return_value=settings):
            connection = gm.open_metrics_connection()
        self.addCleanup(connection.close)

        (seconds, retries) = connection.execute(
            "SELECT current_setting('http_timeout'), current_setting('http_retries')"
        ).fetchone()
        self.assertEqual(seconds, 30)
        # 30 is also DuckDB's own timeout; the retry count (its own is 3) is the lake's.
        self.assertEqual(retries, 8)

    def test_returns_none_none_when_duckdb_import_fails(self) -> None:
        """When duckdb is unavailable, open_metrics_connection returns None and
        snapshot_table degrades to (None, None) without raising -- the
        never-raise contract mirrored from delta_scan_count_summary."""
        from unittest.mock import patch

        with patch.object(gm, "open_metrics_connection", return_value=None):
            result = gm.snapshot_table("gold_trades", "2026-01-01", "2026-01-07")
        self.assertEqual(result, (None, None))

    def test_returns_none_none_when_query_raises(self) -> None:
        """A query error on a live-ish connection is swallowed to (None, None)."""
        from unittest.mock import MagicMock

        conn = MagicMock()
        conn.execute.side_effect = RuntimeError("boom")
        result = gm.snapshot_table("gold_trades", "2026-01-01", "2026-01-07", conn=conn)
        self.assertEqual(result, (None, None))

    def test_uses_shared_connection_without_closing_it(self) -> None:
        """When a shared conn is passed, snapshot_table must NOT close it (the
        caller owns the shared connection's lifecycle)."""
        from unittest.mock import MagicMock

        conn = MagicMock()
        conn.execute.return_value.fetchone.return_value = [42]
        from unittest.mock import patch

        with patch(
            "gold_pipeline.duckdb_paths.LakeSettings.from_environment",
            return_value=self._lake_settings(),
        ):
            row_count, _ = gm.snapshot_table(
                "gold_trades", "2026-01-01", "2026-01-07", conn=conn
            )
        self.assertEqual(row_count, 42)
        conn.close.assert_not_called()

    def test_window_dates_are_bound_as_query_parameters(self) -> None:
        """The window-scoped COUNT must bind window_start/window_end as query
        parameters (not f-string interpolated), so a malformed value fails as a
        normal bind error rather than corrupting the SQL text."""
        from unittest.mock import MagicMock

        conn = MagicMock()
        conn.execute.return_value.fetchone.return_value = [7]
        from unittest.mock import patch

        with patch(
            "gold_pipeline.duckdb_paths.LakeSettings.from_environment",
            return_value=self._lake_settings(),
        ):
            gm.snapshot_table("gold_trades", "2026-01-01", "2026-01-07", conn=conn)

        count_call = conn.execute.call_args_list[0]
        sql = count_call.args[0]
        params = count_call.args[1] if len(count_call.args) > 1 else None
        # The date values must NOT appear inline in the SQL text ...
        self.assertNotIn("2026-01-01", sql)
        self.assertNotIn("2026-01-07", sql)
        # ... they must be passed as the bind-parameter list, in order.
        self.assertEqual(params, ["2026-01-01", "2026-01-07"])
        # And the SQL must use placeholders.
        self.assertIn("?", sql)


# --------------------------------------------------------------------------- #
# Silver temporal boundary coverage-gap annotation.
# --------------------------------------------------------------------------- #
class CoverageGapNoteTests(unittest.TestCase):
    def test_event_state_mart_before_boundary_has_note(self) -> None:
        note = gm.expected_coverage_gap_note("gold_economy_round", "2026-03-10")
        self.assertIsNotNone(note)
        self.assertIn(gm.EVENT_STATE_BOUNDARY, note)

    def test_event_state_mart_on_or_after_boundary_has_no_note(self) -> None:
        self.assertIsNone(
            gm.expected_coverage_gap_note("gold_economy_round", gm.EVENT_STATE_BOUNDARY)
        )
        self.assertIsNone(
            gm.expected_coverage_gap_note("gold_economy_round", "2026-04-01")
        )

    def test_round_time_mart_is_not_annotated_as_empty_by_design(self) -> None:
        # Silver fills player_states round time from team_states for every date,
        # so position samples before 2026-02-17 are no longer expected empty.
        for table in ("gold_player_position_samples", "gold_player_position_density", "gold_round_timeline_summary"):
            self.assertIsNone(gm.expected_coverage_gap_note(table, "2026-02-01"))

    def test_non_boundary_dependent_mart_never_annotated(self) -> None:
        self.assertIsNone(gm.expected_coverage_gap_note("gold_trades", "2026-01-01"))

    def test_zero_to_nonzero_flag_is_annotated_for_boundary_mart(self) -> None:
        """A 0->nonzero transition for a boundary-dependent mart in a
        pre-boundary window is still flagged but annotated as expected."""
        m = gm.build_table_metrics(
            "gold_economy_round", "2026-03-01", "2026-03-08", 500, "2026-03-08", 0
        )
        self.assertTrue(m.is_anomaly)
        self.assertIn("expected", m.anomaly_reason)
        self.assertIn(gm.EVENT_STATE_BOUNDARY, m.anomaly_reason)

    def test_zero_to_nonzero_flag_not_annotated_for_non_boundary_mart(self) -> None:
        """gold_trades has no boundary, so its 0->nonzero flag carries no note."""
        m = gm.build_table_metrics(
            "gold_trades", "2026-03-01", "2026-03-08", 500, "2026-03-08", 0
        )
        self.assertTrue(m.is_anomaly)
        self.assertNotIn("expected", m.anomaly_reason)


# --------------------------------------------------------------------------- #
# Freshness label.
# --------------------------------------------------------------------------- #
class FreshnessLabelTests(unittest.TestCase):
    def test_label_says_table_max_not_just_max(self) -> None:
        """The printed freshness value is the table-wide max, not the window's;
        the label must make that explicit to avoid misreading old-window rebuilds."""
        m = gm.build_table_metrics(
            "gold_trades", "2026-01-01", "2026-01-07", 150, "2026-06-29", 100
        )
        line = gm.format_metrics_line(m)
        self.assertIn("freshness(table max match_date)=2026-06-29", line)


if __name__ == "__main__":
    unittest.main()
