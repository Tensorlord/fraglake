"""Unit tests for the lightweight cross-run observability of
``cs2_demo_processing`` (LLM-first run-health reporter).

Covers the pure aggregation core
(``cs_data_pipeline.demo_tasks.demo_run_health``) with synthetic
``fact_demo_processing_ops``-shaped row fixtures, plus the thin CLI shell
(``scripts/demo_run_health_report.py``): window parsing, markdown/JSON
rendering, fail-loud config handling, and the LLM-first output contract
(window bounds, units in field names, schema_version, drill-down cap,
deterministic anomaly flags).

The aggregation module is deliberately importable without psycopg2, dotenv,
or Airflow -- the pure-function core must not need any of them (AC4). The
CLI shell is loaded under a unique module name so its module-level
``import psycopg2`` cannot collide with other tests' sys.modules stubs.
"""

from __future__ import annotations

import importlib.util
import inspect
import json
import re
import subprocess
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from cs_data_pipeline.demo_tasks.demo_run_health import (
    BACKLOG_STALE_THRESHOLD_SECONDS,
    DRILL_DOWN_MAX_EXAMPLES,
    FAILURE_RATE_ANOMALY_THRESHOLD_RATIO,
    SCHEMA_VERSION,
    summarize_run_health,
)

# --- fixed test window (UTC) -------------------------------------------------
WINDOW_START = datetime(2026, 8, 6, tzinfo=timezone.utc)
WINDOW_END = datetime(2026, 8, 7, tzinfo=timezone.utc)
NOW = WINDOW_END


def _row(**overrides):
    """A ``fact_demo_processing_ops``-shaped row fixture (dict)."""
    base = {
        "hltv_match_id": 1000,
        "match_key": 1,
        "dem_file_s3_key": "1000-m1-dust2.dem",
        "map_name": "Dust2",
        "parser_status": "success",
        "processing_status": "processed",
        "demo_parse_error": None,
        "demo_processing_error": None,
        "created_at": WINDOW_START + timedelta(hours=1),
        "updated_at": WINDOW_START + timedelta(hours=1),
        "demo_parsed_at": WINDOW_START + timedelta(hours=1, minutes=1),
        "demo_processed_at": None,
    }
    base.update(overrides)
    return base


def _summarize(rows, **kwargs):
    return summarize_run_health(
        rows,
        window_start_utc=WINDOW_START,
        window_end_utc=WINDOW_END,
        generated_at_utc=NOW,
        now=NOW,
        **kwargs,
    )


# ---------------------------------------------------------------------------
# Aggregation core: contract fields and status totals
# ---------------------------------------------------------------------------


def test_contract_fields_and_status_counts():
    rows = [
        _row(hltv_match_id=1, parser_status="success"),
        _row(hltv_match_id=2, parser_status="failed", demo_parse_error="parser crashed"),
        _row(hltv_match_id=3, parser_status="pending"),
        _row(hltv_match_id=4, parser_status="processing"),
        _row(hltv_match_id=5, parser_status=None, processing_status=None),
    ]
    summary = _summarize(rows)

    assert summary["schema_version"] == SCHEMA_VERSION
    assert summary["window_start_utc"] == WINDOW_START.isoformat()
    assert summary["window_end_utc"] == WINDOW_END.isoformat()
    assert summary["generated_at_utc"] == NOW.isoformat()
    assert summary["row_count"] == 5
    assert summary["status_counts"] == {
        "success": 1,
        "failed": 1,
        "pending": 1,
        "processing": 1,
        "unknown": 1,
    }
    assert summary["success_count"] == 1
    assert summary["failure_count"] == 1
    assert summary["failure_rate_ratio"] == pytest.approx(1 / 5)
    # Exactly at the 0.2 threshold -> NOT high (strictly-greater rule).
    assert summary["anomaly_flags"]["failure_rate_high"] is False


def test_contract_field_names_include_units():
    summary = _summarize([])
    # Contract rule 2: units in field names (e.g. duration_median_seconds).
    assert "duration_median_seconds" in summary["duration_stats_seconds"]
    assert "failure_rate_ratio" in summary
    assert "backlog_count" in summary
    assert "schema_version" in summary


def test_window_bound_fields_are_iso8601_parseable():
    summary = _summarize([])
    for key in ("window_start_utc", "window_end_utc", "generated_at_utc"):
        parsed = datetime.fromisoformat(summary[key])
        assert parsed.tzinfo is not None


def test_null_and_empty_status_map_to_unknown_bucket():
    rows = [
        _row(hltv_match_id=1, parser_status=None, processing_status=None),
        _row(hltv_match_id=2, parser_status="", processing_status=None),
        _row(hltv_match_id=3, parser_status="  ", processing_status=None),
    ]
    summary = _summarize(rows)
    assert summary["status_counts"]["unknown"] == 3
    assert summary["status_counts"]["success"] == 0


def test_processing_status_fallback_when_parser_status_null():
    """A NULL parser_status (present-but-None, as RealDictCursor yields)
    must fall back to processing_status instead of landing in unknown."""
    rows = [
        _row(hltv_match_id=1, parser_status=None, processing_status="success"),
        _row(hltv_match_id=2, parser_status=None, processing_status="failed"),
        _row(hltv_match_id=3, parser_status=None, processing_status=None),
    ]
    summary = _summarize(rows)
    assert summary["status_counts"]["success"] == 1
    assert summary["status_counts"]["failed"] == 1
    assert summary["status_counts"]["unknown"] == 1


def test_whitespace_and_case_normalized_status():
    rows = [
        _row(hltv_match_id=1, parser_status="  FAILED  "),
        _row(hltv_match_id=2, parser_status="SUCCESS"),
    ]
    summary = _summarize(rows)
    assert summary["status_counts"]["failed"] == 1
    assert summary["status_counts"]["success"] == 1


# ---------------------------------------------------------------------------
# Aggregation core: failure-class histogram + drill-down cap
# ---------------------------------------------------------------------------


def test_failure_histogram_counts_and_classifies():
    rows = [
        _row(hltv_match_id=1, parser_status="failed", demo_parse_error="Request timed out after 30s"),
        _row(hltv_match_id=2, parser_status="failed", demo_parse_error="connection refused to parser host"),
        _row(hltv_match_id=3, parser_status="failed", demo_parse_error="weird opaque crash"),
    ]
    summary = _summarize(rows)
    histogram = {entry["failure_class"]: entry for entry in summary["failure_class_histogram"]}

    assert histogram["timeout"]["count"] == 1
    assert histogram["connection"]["count"] == 1
    assert histogram["unknown"]["count"] == 1
    # Successful/pending rows never appear in the failure histogram.
    assert sum(entry["count"] for entry in summary["failure_class_histogram"]) == 3


def test_explicit_failure_class_field_wins_over_keyword_derivation():
    row = _row(
        hltv_match_id=1,
        parser_status="failed",
        failure_class="parser-crash-v5",
        demo_parse_error="connection refused",  # would classify as connection otherwise
    )
    summary = _summarize([row])
    assert summary["failure_class_histogram"][0]["failure_class"] == "parser-crash-v5"


def test_failure_class_s3_key_path_in_parser_error_not_upload():
    """An S3 key path embedded in a parser error must NOT classify as upload."""
    row = _row(
        hltv_match_id=1,
        parser_status="failed",
        demo_parse_error="failed to parse demo at s3://cs-demos/1000-m1-dust2.dem: invalid header",
    )
    summary = _summarize([row])
    assert summary["failure_class_histogram"][0]["failure_class"] == "parser"


def test_failure_class_killed_in_unrelated_message_not_memory():
    """\"killed\" inside an unrelated message must NOT classify as memory."""
    row = _row(
        hltv_match_id=1,
        parser_status="failed",
        demo_parse_error="the worker process was killed by the scheduler during shutdown",
    )
    summary = _summarize([row])
    assert summary["failure_class_histogram"][0]["failure_class"] == "unknown"


def test_failure_class_genuine_upload_phrases_still_upload():
    """Word-boundary matching keeps real upload failures classified as upload."""
    rows = [
        _row(hltv_match_id=1, parser_status="failed", demo_parse_error="s3 upload rejected: access denied"),
        _row(hltv_match_id=2, parser_status="failed", demo_parse_error="upload to s3 failed with 403"),
        _row(hltv_match_id=3, parser_status="failed", demo_parse_error="minio put failed"),
    ]
    summary = _summarize(rows)
    histogram = {entry["failure_class"]: entry for entry in summary["failure_class_histogram"]}
    assert histogram["upload"]["count"] == 3


def test_failure_class_oom_word_boundary_not_substring():
    """\"oom\" only matches as a word; \"boom\"/\"room\" must not classify as memory."""
    rows = [
        _row(hltv_match_id=1, parser_status="failed", demo_parse_error="critical boom in allocator"),
        _row(hltv_match_id=2, parser_status="failed", demo_parse_error="no room left in buffer"),
    ]
    summary = _summarize(rows)
    histogram = {entry["failure_class"]: entry for entry in summary["failure_class_histogram"]}
    assert "memory" not in histogram


def test_failure_class_oom_killed_phrase_is_memory():
    """Memory-kill phrasing still classifies as memory (killed -> memory only with oom)."""
    row = _row(
        hltv_match_id=1,
        parser_status="failed",
        demo_parse_error="the parser process was killed by oom-killer",
    )
    summary = _summarize([row])
    assert summary["failure_class_histogram"][0]["failure_class"] == "memory"


def test_drill_down_examples_capped_at_five_per_class():
    rows = [
        _row(hltv_match_id=i, parser_status="failed", demo_parse_error=f"timeout on attempt {i}")
        for i in range(8)
    ]
    summary = _summarize(rows)
    assert summary["failure_class_histogram"][0]["count"] == 8
    assert len(summary["failure_class_histogram"][0]["examples"]) == DRILL_DOWN_MAX_EXAMPLES == 5
    match_ids = [int(ex["match_id"]) for ex in summary["failure_class_histogram"][0]["examples"]]
    assert match_ids == sorted(match_ids), "drill-down examples must be deterministic"


def test_drill_down_examples_carry_match_id_and_short_error():
    row = _row(hltv_match_id=42, parser_status="failed", demo_parse_error="boom " * 100)
    summary = _summarize([row])
    example = summary["failure_class_histogram"][0]["examples"][0]
    assert example["match_id"] == "42"
    assert len(example["error"]) < 200
    assert "\n" not in example["error"]


# ---------------------------------------------------------------------------
# Aggregation core: duration stats
# ---------------------------------------------------------------------------


def test_duration_stats_min_median_max_for_successes():
    rows = []
    for offset_seconds in (10, 20, 30, 40, 100):
        start = WINDOW_START + timedelta(hours=1)
        rows.append(
            _row(
                hltv_match_id=offset_seconds,
                created_at=start,
                demo_parsed_at=start + timedelta(seconds=offset_seconds),
            )
        )
    stats = _summarize(rows)["duration_stats_seconds"]
    assert stats["sample_count"] == 5
    assert stats["unknown_sample_count"] == 0
    assert stats["duration_min_seconds"] == 10.0
    assert stats["duration_median_seconds"] == 30.0
    assert stats["duration_max_seconds"] == 100.0


def test_empty_input_does_not_crash():
    summary = _summarize([])
    assert summary["row_count"] == 0
    assert summary["failure_rate_ratio"] is None
    assert summary["anomaly_flags"]["no_rows_in_window"] is True
    assert summary["anomaly_flags"]["failure_rate_high"] is False
    stats = summary["duration_stats_seconds"]
    assert stats["sample_count"] == 0
    assert stats["duration_min_seconds"] is None
    assert stats["duration_median_seconds"] is None
    assert stats["duration_max_seconds"] is None
    assert summary["failure_class_histogram"] == []
    assert summary["backlog_count"] == 0
    assert summary["unbucketed_row_count"] == 0


def test_all_failed_input():
    rows = [_row(hltv_match_id=i, parser_status="failed") for i in range(3)]
    summary = _summarize(rows)
    assert summary["failure_rate_ratio"] == 1.0
    assert summary["anomaly_flags"]["failure_rate_high"] is True
    assert summary["status_counts"]["success"] == 0
    assert summary["duration_stats_seconds"]["sample_count"] == 0


def test_missing_timestamp_fields_do_not_crash_duration():
    rows = [
        _row(hltv_match_id=1, created_at=None),
        _row(hltv_match_id=2, demo_parsed_at=None, demo_processed_at=None, updated_at=None),
        _row(hltv_match_id=3),
    ]
    summary = _summarize(rows)
    stats = summary["duration_stats_seconds"]
    assert stats["sample_count"] == 1
    assert stats["unknown_sample_count"] == 2
    assert stats["duration_median_seconds"] == 60.0
    assert summary["unbucketed_row_count"] == 1  # row 1 has no created_at


def test_negative_duration_clamped_to_zero():
    row = _row(
        hltv_match_id=1,
        created_at=WINDOW_START + timedelta(hours=2),
        demo_parsed_at=WINDOW_START + timedelta(hours=2) - timedelta(minutes=5),
    )
    stats = _summarize([row])["duration_stats_seconds"]
    assert stats["duration_median_seconds"] == 0.0


def test_iso_string_and_naive_datetime_timestamps_handled():
    rows = [
        _row(
            hltv_match_id=1,
            created_at="2026-08-06T01:00:00Z",
            demo_parsed_at="2026-08-06T01:01:00Z",
        ),
        _row(
            hltv_match_id=2,
            created_at="2026-08-06T02:00:00",
            demo_parsed_at="2026-08-06T02:01:00",
        ),
        _row(
            hltv_match_id=3,
            created_at="not-a-timestamp",
            demo_parsed_at="2026-08-06T03:01:00Z",
        ),
    ]
    summary = _summarize(rows)
    stats = summary["duration_stats_seconds"]
    assert stats["sample_count"] == 2
    assert stats["duration_median_seconds"] == 60.0
    assert stats["unknown_sample_count"] == 1


# ---------------------------------------------------------------------------
# Aggregation core: backlog
# ---------------------------------------------------------------------------


def test_backlog_threshold_boundary_is_strictly_greater():
    stale_age = BACKLOG_STALE_THRESHOLD_SECONDS
    rows = [
        # Age exactly at threshold -> NOT backlog (strictly-greater rule:
        # "older than" the threshold).
        _row(
            hltv_match_id=1,
            parser_status="pending",
            updated_at=NOW - timedelta(seconds=stale_age),
        ),
        # Age just past threshold -> backlog.
        _row(
            hltv_match_id=2,
            parser_status="pending",
            updated_at=NOW - timedelta(seconds=stale_age + 1),
        ),
        # Fresh pending row -> not backlog.
        _row(
            hltv_match_id=3,
            parser_status="pending",
            updated_at=NOW - timedelta(hours=1),
        ),
    ]
    summary = _summarize(rows)
    assert summary["backlog_count"] == 1
    assert summary["anomaly_flags"]["backlog_nonzero"] is True
    assert summary["backlog_examples"][0]["match_id"] == "2"


def test_backlog_counts_processing_rows_and_unknown_age():
    rows = [
        _row(
            hltv_match_id=1,
            parser_status="processing",
            updated_at=NOW - timedelta(days=2),
        ),
        # Unknown age for a pending row -> conservatively counted as backlog.
        _row(hltv_match_id=2, parser_status="pending", created_at=None, updated_at=None),
    ]
    summary = _summarize(rows)
    assert summary["backlog_count"] == 2
    ages = {example["match_id"]: example["age_seconds"] for example in summary["backlog_examples"]}
    assert ages["2"] is None


def test_backlog_examples_capped_and_oldest_first():
    rows = [
        _row(
            hltv_match_id=i,
            parser_status="pending",
            updated_at=NOW - timedelta(days=1) - timedelta(hours=i),
        )
        for i in range(8)
    ]
    summary = _summarize(rows)
    assert summary["backlog_count"] == 8
    assert len(summary["backlog_examples"]) == DRILL_DOWN_MAX_EXAMPLES
    ages = [example["age_seconds"] for example in summary["backlog_examples"]]
    assert ages == sorted(ages, reverse=True)


def test_no_backlog_when_nothing_stale():
    rows = [_row(hltv_match_id=i, parser_status="pending", updated_at=NOW - timedelta(minutes=10)) for i in range(3)]
    summary = _summarize(rows)
    assert summary["backlog_count"] == 0
    assert summary["anomaly_flags"]["backlog_nonzero"] is False


# ---------------------------------------------------------------------------
# Aggregation core: per-day bucketing (UTC)
# ---------------------------------------------------------------------------


def test_per_day_bucketing_utc():
    week_start = datetime(2026, 8, 1, tzinfo=timezone.utc)
    week_end = datetime(2026, 8, 8, tzinfo=timezone.utc)
    rows = [
        _row(
            hltv_match_id=1,
            created_at=datetime(2026, 8, 1, 23, 30, tzinfo=timezone.utc),
            parser_status="success",
        ),
        _row(
            hltv_match_id=2,
            created_at=datetime(2026, 8, 2, 0, 30, tzinfo=timezone.utc),
            parser_status="failed",
            demo_parse_error="timeout",
        ),
        _row(
            hltv_match_id=3,
            created_at=datetime(2026, 8, 7, 23, 59, tzinfo=timezone.utc),
            parser_status="pending",
        ),
        _row(hltv_match_id=4, created_at=None, parser_status="success"),
    ]
    summary = summarize_run_health(
        rows,
        window_start_utc=week_start,
        window_end_utc=week_end,
        generated_at_utc=week_end,
        now=week_end,
    )
    breakdown = {entry["day_utc"]: entry for entry in summary["per_day_breakdown"]}
    assert [entry["day_utc"] for entry in summary["per_day_breakdown"]] == [
        "2026-08-01",
        "2026-08-02",
        "2026-08-03",
        "2026-08-04",
        "2026-08-05",
        "2026-08-06",
        "2026-08-07",
    ]
    assert breakdown["2026-08-01"]["row_count"] == 1
    assert breakdown["2026-08-01"]["success_count"] == 1
    assert breakdown["2026-08-02"]["failure_count"] == 1
    assert breakdown["2026-08-02"]["failure_rate_ratio"] == 1.0
    assert breakdown["2026-08-03"]["row_count"] == 0
    assert breakdown["2026-08-03"]["failure_rate_ratio"] is None
    assert breakdown["2026-08-07"]["pending_count"] == 1
    assert summary["unbucketed_row_count"] == 1


def test_per_day_breakdown_present_even_for_empty_window():
    summary = _summarize([])
    assert len(summary["per_day_breakdown"]) == 1
    assert summary["per_day_breakdown"][0]["day_utc"] == "2026-08-06"
    assert summary["per_day_breakdown"][0]["row_count"] == 0


# ---------------------------------------------------------------------------
# Aggregation core: deterministic anomaly flags
# ---------------------------------------------------------------------------


def test_failure_rate_anomaly_on_off_boundary():
    # 1 failure / 5 rows = 0.2 == threshold -> NOT flagged.
    at_threshold = [_row(hltv_match_id=i, parser_status="failed") for i in range(1)] + [
        _row(hltv_match_id=100 + i, parser_status="success") for i in range(4)
    ]
    assert _summarize(at_threshold)["anomaly_flags"]["failure_rate_high"] is False

    # 1 failure / 4 rows = 0.25 > threshold -> flagged.
    above_threshold = [_row(hltv_match_id=i, parser_status="failed") for i in range(1)] + [
        _row(hltv_match_id=100 + i, parser_status="success") for i in range(3)
    ]
    assert _summarize(above_threshold)["anomaly_flags"]["failure_rate_high"] is True

    # Sanity: the boundary uses the documented constant.
    assert FAILURE_RATE_ANOMALY_THRESHOLD_RATIO == 0.2


def test_duration_regression_anomaly_flag():
    def success_row(match_id, start_iso, end_iso):
        return _row(
            hltv_match_id=match_id,
            created_at=datetime.fromisoformat(start_iso),
            demo_parsed_at=datetime.fromisoformat(end_iso),
        )

    # First half fast (10s/20s), second half slow (90s/110s): 100 > 15*1.5.
    regressing = [
        success_row(1, "2026-08-06T01:00:00+00:00", "2026-08-06T01:00:10+00:00"),
        success_row(2, "2026-08-06T02:00:00+00:00", "2026-08-06T02:00:20+00:00"),
        success_row(3, "2026-08-06T22:00:00+00:00", "2026-08-06T22:01:30+00:00"),
        success_row(4, "2026-08-06T23:00:00+00:00", "2026-08-06T23:01:50+00:00"),
    ]
    summary = _summarize(regressing)
    stats = summary["duration_stats_seconds"]
    assert stats["duration_first_half_median_seconds"] == 15.0
    assert stats["duration_second_half_median_seconds"] == 100.0
    assert summary["anomaly_flags"]["duration_regression"] is True

    # Second-half median exactly 1.5x first-half -> NOT flagged (strict >).
    boundary = [
        success_row(1, "2026-08-06T01:00:00+00:00", "2026-08-06T01:00:10+00:00"),
        success_row(3, "2026-08-06T22:00:00+00:00", "2026-08-06T22:00:15+00:00"),
    ]
    summary_boundary = _summarize(boundary)
    assert summary_boundary["duration_stats_seconds"]["duration_second_half_median_seconds"] == 15.0
    assert summary_boundary["anomaly_flags"]["duration_regression"] is False

    # All rows in one half -> regression is not meaningful -> not flagged.
    single_half = [
        success_row(1, "2026-08-06T01:00:00+00:00", "2026-08-06T01:00:10+00:00"),
        success_row(2, "2026-08-06T02:00:00+00:00", "2026-08-06T02:00:20+00:00"),
    ]
    assert _summarize(single_half)["anomaly_flags"]["duration_regression"] is False


def test_invalid_window_bounds_raise():
    with pytest.raises(ValueError):
        summarize_run_health([], window_start_utc=NOW, window_end_utc=WINDOW_START, generated_at_utc=NOW)
    with pytest.raises(ValueError):
        summarize_run_health([], window_start_utc="not-a-date", window_end_utc=NOW, generated_at_utc=NOW)


# ---------------------------------------------------------------------------
# Aggregation core: no Airflow dependency (AC4)
# ---------------------------------------------------------------------------


def test_aggregation_module_has_no_airflow_import():
    import cs_data_pipeline.demo_tasks.demo_run_health as module

    source = inspect.getsource(module)
    imported_root_names = {
        match.group(1).split(".")[0]
        for match in re.finditer(r"^\s*(?:import|from)\s+([A-Za-z0-9_.]+)", source, re.MULTILINE)
    }
    assert "airflow" not in imported_root_names


# ---------------------------------------------------------------------------
# CLI shell: window parsing
# ---------------------------------------------------------------------------

_SCRIPTS_DIR = Path(__file__).resolve().parents[2] / "scripts"
_CLI_PATH = _SCRIPTS_DIR / "demo_run_health_report.py"


def _load_cli(monkeypatch=None):
    """Load the CLI module under a unique name.

    Stubs psycopg2/dotenv only if absent, so the module imports on minimal
    hosts; real psycopg2 is never reached because tests inject ``fetch_rows``.
    """
    if monkeypatch is not None and "psycopg2" not in sys.modules:
        psycopg2_module = types.ModuleType("psycopg2")
        psycopg2_module.connect = lambda *args, **kwargs: None
        psycopg2_extras = types.ModuleType("psycopg2.extras")
        psycopg2_extras.RealDictCursor = object
        monkeypatch.setitem(sys.modules, "psycopg2", psycopg2_module)
        monkeypatch.setitem(sys.modules, "psycopg2.extras", psycopg2_extras)
    spec = importlib.util.spec_from_file_location("demo_run_health_report_under_test", _CLI_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["demo_run_health_report_under_test"] = module
    spec.loader.exec_module(module)
    return module


def test_cli_parse_window_valid_and_invalid():
    module = _load_cli()
    reference = datetime(2026, 8, 6, 12, 0, tzinfo=timezone.utc)

    start_24, end_24 = module.parse_window("24h", now=reference)
    assert start_24 == datetime(2026, 8, 5, 12, 0, tzinfo=timezone.utc)
    assert end_24 == reference

    start_7, end_7 = module.parse_window("7d", now=reference)
    assert start_7 == datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc)
    assert end_7 == reference

    for invalid in ("48h", "garbage", "", "24H"):
        with pytest.raises(ValueError, match="Invalid --window"):
            module.parse_window(invalid, now=reference)


# ---------------------------------------------------------------------------
# CLI shell: rendering
# ---------------------------------------------------------------------------


def _sample_summary():
    rows = [
        _row(hltv_match_id=1, parser_status="success"),
        _row(hltv_match_id=2, parser_status="failed", demo_parse_error="connection refused"),
        _row(hltv_match_id=3, parser_status="pending", updated_at=NOW - timedelta(days=1)),
    ]
    return _summarize(rows)


def test_cli_render_json_parses_to_identical_structure():
    module = _load_cli()
    summary = _sample_summary()
    payload = json.loads(module.render_json(summary))
    assert payload == summary
    assert payload["schema_version"] == SCHEMA_VERSION


def test_cli_render_markdown_contains_contract_fields():
    module = _load_cli()
    summary = _sample_summary()
    text = module.render_markdown(summary)

    assert "# Demo Processing Run Health" in text
    assert summary["window_start_utc"] in text
    assert summary["window_end_utc"] in text
    assert "## status_counts" in text
    assert "## duration_stats_seconds" in text
    assert "## failure_class_histogram" in text
    assert "## backlog_examples" in text
    assert "## anomaly_flags" in text
    assert "## per_day_breakdown" in text
    assert "| failure_rate_ratio | 0.3333 |" in text
    assert "schema_version" in text


# ---------------------------------------------------------------------------
# CLI shell: end-to-end with injected fetch_rows
# ---------------------------------------------------------------------------


def _fake_rows():
    return [
        {
            "hltv_match_id": 1,
            "match_key": 1,
            "dem_file_s3_key": "1-m1-dust2.dem",
            "map_name": "Dust2",
            "parser_status": "success",
            "processing_status": "processed",
            "demo_parse_error": None,
            "demo_processing_error": None,
            "created_at": datetime(2026, 8, 6, 1, 0, tzinfo=timezone.utc),
            "updated_at": datetime(2026, 8, 6, 1, 0, tzinfo=timezone.utc),
            "demo_parsed_at": datetime(2026, 8, 6, 1, 1, 0, tzinfo=timezone.utc),
            "demo_processed_at": None,
        },
        {
            "hltv_match_id": 2,
            "match_key": 2,
            "dem_file_s3_key": "2-m1-mirage.dem",
            "map_name": "Mirage",
            "parser_status": "failed",
            "processing_status": None,
            "demo_parse_error": "timeout after 60s",
            "demo_processing_error": None,
            "created_at": datetime(2026, 8, 6, 2, 0, tzinfo=timezone.utc),
            "updated_at": datetime(2026, 8, 6, 2, 0, tzinfo=timezone.utc),
            "demo_parsed_at": None,
            "demo_processed_at": None,
        },
    ]


@pytest.fixture
def _pg_env(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_PORT", "5432")
    monkeypatch.setenv("POSTGRES_DATABASE", "hltv_metadata")
    monkeypatch.setenv("POSTGRES_USER", "reader")
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")


def test_cli_conn_params_sslmode_defaults_require_and_honors_env(monkeypatch, _pg_env):
    """POSTGRES_SSLMODE defaults to 'require' but is overridable via env
    (a server-local Postgres .env sets disable)."""
    module = _load_cli(monkeypatch)

    monkeypatch.delenv("POSTGRES_SSLMODE", raising=False)
    params = module._build_conn_params()
    assert params.sslmode == "require"

    monkeypatch.setenv("POSTGRES_SSLMODE", "disable")
    params = module._build_conn_params()
    assert params.sslmode == "disable"


@pytest.mark.parametrize("window", ["24h", "7d"])
def test_cli_main_produces_markdown_for_valid_windows(window, monkeypatch, capsys, _pg_env):
    module = _load_cli(monkeypatch)
    captured_schemas = []

    def fake_fetch(params, schema, window_start, window_end):
        captured_schemas.append(schema)
        assert window_end > window_start
        return _fake_rows()

    code = module.main(["--window", window], fetch_rows=fake_fetch)
    out = capsys.readouterr().out

    assert code == 0
    assert captured_schemas == ["hltv_metadata_bronze"]
    assert "# Demo Processing Run Health" in out
    assert "| success | 1 |" in out
    assert "| failed | 1 |" in out


def test_cli_main_json_output_has_same_summary_structure(monkeypatch, capsys, _pg_env):
    module = _load_cli(monkeypatch)
    code = module.main(["--window", "24h", "--json"], fetch_rows=lambda *a: _fake_rows())
    payload = json.loads(capsys.readouterr().out)

    assert code == 0
    assert payload["row_count"] == 2
    assert payload["success_count"] == 1
    assert payload["failure_count"] == 1
    assert payload["status_counts"]["failed"] == 1
    assert "window_start_utc" in payload and "window_end_utc" in payload
    assert payload["schema_version"] == SCHEMA_VERSION
    assert payload["failure_class_histogram"][0]["failure_class"] == "timeout"


def test_cli_main_missing_env_fails_loud(monkeypatch, capsys):
    module = _load_cli(monkeypatch)
    for var in ("POSTGRES_HOST", "POSTGRES_DATABASE", "POSTGRES_USER", "POSTGRES_PASSWORD"):
        monkeypatch.delenv(var, raising=False)

    code = module.main(["--window", "24h"], fetch_rows=lambda *a: _fake_rows())
    err = capsys.readouterr().err

    assert code != 0
    assert "Missing PostgreSQL credentials" in err


def test_cli_main_invalid_window_exits_nonzero_subprocess():
    result = subprocess.run(
        [sys.executable, str(_CLI_PATH), "--window", "48h"],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode != 0
    assert "Invalid --window" in result.stderr


def test_cli_main_missing_config_fails_loud_subprocess(tmp_path):
    missing = tmp_path / "missing.env"
    result = subprocess.run(
        [sys.executable, str(_CLI_PATH), "--config", str(missing)],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode != 0
    assert str(missing.resolve()) in result.stderr
