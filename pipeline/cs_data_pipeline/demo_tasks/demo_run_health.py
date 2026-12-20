"""Lightweight cross-run observability for ``cs2_demo_processing``.

The DAG writes one row per parsed ``.dem`` file into
``hltv_metadata_bronze.fact_demo_processing_ops`` (see
``silver/postgres_schema.sql`` for the canonical DDL: ``parser_status``,
``demo_parse_error``, ``demo_parsed_at``, ``created_at``, ``updated_at``,
``demo_processed_at``, ...). Until this module existed, answering "how has the
DAG been doing over the last 24h / 7d" meant hand-writing SQL against
Postgres every time.

This module is the pure-aggregation core of a small read-only **run-health
reporter**. It takes rows shaped like ``fact_demo_processing_ops`` records
(plain dicts) and returns a summary dict that is designed to be consumed by an
LLM agent (incident analysis, daily health summaries) rather than by a human
skimming a dashboard. The output contract is therefore self-describing and
reasoning-friendly:

1. **Explicit window bounds** -- every summary includes ``window_start_utc``
   / ``window_end_utc`` (ISO 8601) and ``generated_at_utc``; the consumer
   never has to guess which period the numbers cover.
2. **Units in field names** -- e.g. ``duration_median_seconds``,
   ``failure_rate_ratio``, ``backlog_count``.
3. **``schema_version``** (starts at 1) so downstream analysis prompts can
   rely on a stable shape; bump on any breaking change.
4. **Aggregates + drill-down, never raw dumps** -- per failure class, at most
   ``DRILL_DOWN_MAX_EXAMPLES`` examples (match id + short error string).
5. **Deterministic anomaly flags** -- boolean flags computed against fixed,
   documented thresholds; the thresholds live as named constants at the top
   of this module. Interpretation stays with the LLM; detection stays
   deterministic.

Design rules that keep this module trivially testable:

* It is a **pure function**: ``summarize_run_health(rows, ...)`` -> dict. No
  I/O, no Postgres, no Airflow imports (verified by a unit test).
* Rows are plain dicts; missing/NULL fields never crash aggregation -- they
  are counted into explicit ``unknown`` buckets.
* Timestamps are UTC; both ``datetime`` objects and ISO 8601 strings are
  accepted and normalized.

The CLI shell that feeds rows into this function lives in
``pipeline/scripts/demo_run_health_report.py`` (window parsing, Postgres
fetch, markdown/JSON rendering).
"""

from __future__ import annotations

import re
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any, Iterable, List, Mapping, Optional, Pattern, Tuple

# --- LLM-first output contract version --------------------------------------
SCHEMA_VERSION = 1

# --- Fixed, documented anomaly thresholds (contract rule 5) -----------------
# A run window is flagged "failure_rate_high" when the ratio of failed rows
# to all rows is STRICTLY greater than this.
FAILURE_RATE_ANOMALY_THRESHOLD_RATIO = 0.2

# A run window is flagged "backlog_nonzero" when this many or more pending /
# processing rows have been sitting without progress.
BACKLOG_STALE_THRESHOLD_SECONDS = 4 * 60 * 60  # 4 hours

# A run window is flagged "duration_regression" when the median successful
# parse duration in the window's second half STRICTLY exceeds the first
# half's median by this factor (and both halves have at least one sample).
DURATION_REGRESSION_THRESHOLD_RATIO = 1.5

# Drill-down cap (contract rule 4): per failure class / for backlog, never
# emit more than this many examples.
DRILL_DOWN_MAX_EXAMPLES = 5

# Statuses that mean "work is sitting around waiting" for backlog purposes.
BACKLOG_STATUSES = frozenset({"pending", "processing"})

# Ordered (keyword, class label) pairs used to derive a deterministic
# failure class from an error string when a row has no explicit
# ``failure_class`` field. Earlier entries win. Matching is word-boundary
# aware (see ``_FAILURE_KEYWORD_PATTERNS``) so coincidental substrings --
# e.g. "s3" inside a bucket path, "oom" inside "boom", "killed" in an
# unrelated shutdown message -- cannot flip the class. Ambiguous single
# tokens ("s3", "killed") therefore require a more specific phrase
# ("s3 upload", "upload to s3"; "oom" only).
_FAILURE_KEYWORDS: Tuple[Tuple[str, str], ...] = (
    ("timed out", "timeout"),
    ("timeout", "timeout"),
    ("connection refused", "connection"),
    ("could not connect", "connection"),
    ("connection", "connection"),
    ("network", "connection"),
    ("dns", "connection"),
    ("out of memory", "memory"),
    ("memory error", "memory"),
    ("oom", "memory"),
    ("minio", "upload"),
    ("s3 upload", "upload"),
    ("upload to s3", "upload"),
    ("upload", "upload"),
    ("databricks", "databricks"),
    ("demoinfocs", "parser"),
    ("parser", "parser"),
    ("parse", "parser"),
)

# Precompiled word-boundary regexes for the keywords above. ``\b`` around a
# phrase means both ends must sit between a word character and a non-word
# character (or the string edge), so e.g. "s3://bucket/key" no longer
# matches the bare "s3" keyword (removed; replaced by explicit upload
# phrases) and "killed" no longer maps to memory unless "oom"/"memory"
# appears.
_FAILURE_KEYWORD_PATTERNS: Tuple[Tuple[Pattern[str], str], ...] = tuple(
    (re.compile(rf"\b{re.escape(keyword)}\b"), label)
    for keyword, label in _FAILURE_KEYWORDS
)

_EMPTY_ERROR_TEXT = "<no error message>"

_UNKNOWN_STATUS = "unknown"


# --- timestamp helpers -------------------------------------------------------


def _coerce_utc_datetime(value: Any) -> Optional[datetime]:
    """Normalize a row timestamp to an aware UTC datetime (or ``None``).

    Accepts ``datetime`` objects and ISO 8601 strings. Naive datetimes are
    assumed to be UTC (the table stores UTC). Unparseable/missing values
    return ``None`` -- the caller counts them into an unknown bucket.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    return None


def _iso_utc(dt: datetime) -> str:
    """Render an aware UTC datetime as an ISO 8601 string."""
    return dt.astimezone(timezone.utc).isoformat()


# --- row field extraction ----------------------------------------------------


def _row_status(row: Mapping[str, Any]) -> str:
    """Normalized ``parser_status`` (fallback ``processing_status``).

    Falls back to ``processing_status`` when ``parser_status`` is missing,
    NULL, or empty (a real NULL column arrives as a present-but-``None``
    value from psycopg2's ``RealDictCursor``). Missing/empty values map to
    ``"unknown"`` instead of crashing.
    """
    raw = row.get("parser_status")
    if raw is None or not str(raw).strip():
        raw = row.get("processing_status")
    if raw is None:
        return _UNKNOWN_STATUS
    text = str(raw).strip().lower()
    return text if text else _UNKNOWN_STATUS


def _row_error_text(row: Mapping[str, Any]) -> Optional[str]:
    """First non-empty error/class field in priority order."""
    for field in ("failure_class", "demo_parse_error", "demo_processing_error", "error"):
        raw = row.get(field)
        if raw is None:
            continue
        text = str(raw).strip()
        if text:
            return text
    return None


def _classify_failure(row: Mapping[str, Any]) -> str:
    """Deterministic failure class for a row.

    Priority: explicit ``failure_class`` field, else keyword classification
    of the first non-empty error field, else ``"unknown"``.
    """
    explicit = row.get("failure_class")
    if explicit is not None:
        label = str(explicit).strip().lower()
        if label:
            return label
    error_text = _row_error_text(row)
    if error_text is None:
        return _UNKNOWN_STATUS
    lowered = error_text.lower()
    for pattern, label in _FAILURE_KEYWORD_PATTERNS:
        if pattern.search(lowered):
            return label
    return _UNKNOWN_STATUS


def _short_error(row: Mapping[str, Any], max_chars: int = 160) -> str:
    """One-line, truncated error string for drill-down examples."""
    text = _row_error_text(row) or _EMPTY_ERROR_TEXT
    collapsed = " ".join(text.split())
    if len(collapsed) <= max_chars:
        return collapsed
    return collapsed[: max_chars - 3] + "..."


def _row_match_id(row: Mapping[str, Any]) -> str:
    """Best available match identifier for examples (string form)."""
    for field in ("hltv_match_id", "match_key", "dem_file_s3_key"):
        raw = row.get(field)
        if raw is not None:
            text = str(raw).strip()
            if text:
                return text
    return "unknown"


# --- duration ----------------------------------------------------------------


def _row_duration_seconds(row: Mapping[str, Any]) -> Optional[float]:
    """Elapsed seconds of a successful parse, or ``None`` when unknowable.

    ``start`` is ``created_at``; ``end`` is the first of ``demo_parsed_at``,
    ``demo_processed_at``, ``updated_at``. Negative durations (clock skew)
    are clamped to 0.
    """
    start = _coerce_utc_datetime(row.get("created_at"))
    if start is None:
        return None
    end = None
    for field in ("demo_parsed_at", "demo_processed_at", "updated_at"):
        end = _coerce_utc_datetime(row.get(field))
        if end is not None:
            break
    if end is None:
        return None
    seconds = (end - start).total_seconds()
    return max(0.0, seconds)


# --- public aggregation ------------------------------------------------------


def summarize_run_health(
    rows: Iterable[Mapping[str, Any]],
    *,
    window_start_utc: datetime | str,
    window_end_utc: datetime | str,
    generated_at_utc: Optional[datetime | str] = None,
    now: Optional[datetime | str] = None,
) -> dict[str, Any]:
    """Aggregate ``fact_demo_processing_ops``-shaped rows into a summary dict.

    Pure function: rows in, summary dict out. See the module docstring for
    the LLM-first output contract.

    Args:
        rows: Iterable of plain dicts shaped like
            ``hltv_metadata_bronze.fact_demo_processing_ops`` records
            (``parser_status``, ``created_at``, ``demo_parsed_at``,
            ``demo_parse_error``, ...). ``hltv_match_id`` / ``match_key`` /
            ``dem_file_s3_key`` are used as match identifiers in examples.
        window_start_utc: Inclusive window start (datetime or ISO 8601 str).
        window_end_utc: Exclusive window end (datetime or ISO 8601 str).
        generated_at_utc: Report generation time; defaults to ``now`` then to
            wall clock. Pass explicitly for deterministic tests.
        now: "Current" instant used for backlog age; defaults to
            ``generated_at_utc`` then wall clock. Pass explicitly for
            deterministic tests.

    Returns:
        A JSON-serializable summary dict (see module docstring contract).
    """
    window_start = _coerce_utc_datetime(window_start_utc)
    window_end = _coerce_utc_datetime(window_end_utc)
    if window_start is None or window_end is None:
        raise ValueError("window_start_utc and window_end_utc must be parseable datetimes")
    if window_start >= window_end:
        raise ValueError("window_start_utc must be earlier than window_end_utc")

    generated_at = _coerce_utc_datetime(generated_at_utc)
    if generated_at is None:
        generated_at = datetime.now(timezone.utc)
    effective_now = _coerce_utc_datetime(now)
    if effective_now is None:
        effective_now = generated_at

    row_list: List[Mapping[str, Any]] = list(rows)

    # --- status totals ------------------------------------------------------
    status_counts = Counter()
    for row in row_list:
        status_counts[_row_status(row)] += 1
    success_count = status_counts.get("success", 0)
    failure_count = status_counts.get("failed", 0)
    row_count = len(row_list)
    failure_rate_ratio = None
    if row_count > 0:
        failure_rate_ratio = failure_count / row_count

    # --- duration stats for successful runs ---------------------------------
    durations: List[float] = []
    duration_unknown = 0
    first_half_durations: List[float] = []
    second_half_durations: List[float] = []
    midpoint = window_start + (window_end - window_start) / 2
    for row in row_list:
        if _row_status(row) != "success":
            continue
        duration_seconds = _row_duration_seconds(row)
        if duration_seconds is None:
            duration_unknown += 1
            continue
        durations.append(duration_seconds)
        created_at = _coerce_utc_datetime(row.get("created_at"))
        if created_at is not None:
            if created_at < midpoint:
                first_half_durations.append(duration_seconds)
            else:
                second_half_durations.append(duration_seconds)
    first_half_median = median(first_half_durations) if first_half_durations else None
    second_half_median = median(second_half_durations) if second_half_durations else None

    duration_stats: dict[str, Any] = {
        "sample_count": len(durations),
        "unknown_sample_count": duration_unknown,
        "duration_min_seconds": min(durations) if durations else None,
        "duration_median_seconds": median(durations) if durations else None,
        "duration_max_seconds": max(durations) if durations else None,
        "duration_first_half_median_seconds": first_half_median,
        "duration_second_half_median_seconds": second_half_median,
    }

    # --- failure-class histogram + drill-down -------------------------------
    failure_rows = [row for row in row_list if _row_status(row) == "failed"]
    failure_classes: Counter = Counter()
    examples_by_class: dict[str, List[dict[str, str]]] = {}
    for row in failure_rows:
        failure_class = _classify_failure(row)
        failure_classes[failure_class] += 1
        examples_by_class.setdefault(failure_class, []).append(
            {
                "match_id": _row_match_id(row),
                "error": _short_error(row),
            }
        )
    failure_class_histogram: List[dict[str, Any]] = []
    for failure_class in sorted(failure_classes, key=lambda cls: (-failure_classes[cls], cls)):
        examples = sorted(examples_by_class[failure_class], key=lambda ex: ex["match_id"])
        failure_class_histogram.append(
            {
                "failure_class": failure_class,
                "count": failure_classes[failure_class],
                "examples": examples[:DRILL_DOWN_MAX_EXAMPLES],
            }
        )

    # --- backlog ------------------------------------------------------------
    backlog_rows: List[Tuple[Mapping[str, Any], float]] = []
    for row in row_list:
        if _row_status(row) not in BACKLOG_STATUSES:
            continue
        last_activity = _coerce_utc_datetime(row.get("updated_at"))
        if last_activity is None:
            last_activity = _coerce_utc_datetime(row.get("created_at"))
        if last_activity is None:
            # Unknown age for a pending/processing row is conservatively
            # treated as stale -- a health reporter should surface it.
            backlog_rows.append((row, float("inf")))
            continue
        age_seconds = (effective_now - last_activity).total_seconds()
        if age_seconds > BACKLOG_STALE_THRESHOLD_SECONDS:
            backlog_rows.append((row, age_seconds))
    backlog_rows.sort(key=lambda item: item[1], reverse=True)
    backlog_examples = [
        {
            "match_id": _row_match_id(row),
            "status": _row_status(row),
            "age_seconds": int(age) if age != float("inf") else None,
        }
        for row, age in backlog_rows[:DRILL_DOWN_MAX_EXAMPLES]
    ]

    # --- per-day breakdown (UTC) --------------------------------------------
    # Days touched by the half-open window [start, end): the last day is
    # (end - 1 microsecond).date(), so a window ending exactly at midnight
    # does not emit a spurious zero-length final day.
    start_day = window_start.date()
    last_day = (window_end - timedelta(microseconds=1)).date()
    day_buckets = {
        start_day + timedelta(days=offset)
        for offset in range((last_day - start_day).days + 1)
    }
    day_status_counts: dict[date, Counter] = {day: Counter() for day in day_buckets}
    unbucketed_row_count = 0
    for row in row_list:
        created_at = _coerce_utc_datetime(row.get("created_at"))
        if created_at is None or created_at.date() not in day_buckets:
            unbucketed_row_count += 1
            continue
        day_status_counts[created_at.date()][_row_status(row)] += 1
    per_day_breakdown: List[dict[str, Any]] = []
    for day in sorted(day_buckets):
        counts = day_status_counts[day]
        day_total = sum(counts.values())
        day_failures = counts.get("failed", 0)
        per_day_breakdown.append(
            {
                "day_utc": day.isoformat(),
                "row_count": day_total,
                "success_count": counts.get("success", 0),
                "failure_count": day_failures,
                "pending_count": counts.get("pending", 0),
                "processing_count": counts.get("processing", 0),
                "unknown_status_count": counts.get(_UNKNOWN_STATUS, 0),
                "failure_rate_ratio": (day_failures / day_total) if day_total > 0 else None,
            }
        )

    # --- deterministic anomaly flags (contract rule 5) ----------------------
    anomaly_flags = {
        "no_rows_in_window": row_count == 0,
        "failure_rate_high": bool(
            failure_rate_ratio is not None
            and failure_rate_ratio > FAILURE_RATE_ANOMALY_THRESHOLD_RATIO
        ),
        "backlog_nonzero": len(backlog_rows) > 0,
        "duration_regression": bool(
            first_half_median is not None
            and second_half_median is not None
            and first_half_median > 0
            and second_half_median > first_half_median * DURATION_REGRESSION_THRESHOLD_RATIO
        ),
    }

    return {
        "schema_version": SCHEMA_VERSION,
        "window_start_utc": _iso_utc(window_start),
        "window_end_utc": _iso_utc(window_end),
        "generated_at_utc": _iso_utc(generated_at),
        "row_count": row_count,
        "status_counts": {
            "success": success_count,
            "failed": failure_count,
            "pending": status_counts.get("pending", 0),
            "processing": status_counts.get("processing", 0),
            _UNKNOWN_STATUS: status_counts.get(_UNKNOWN_STATUS, 0),
        },
        "success_count": success_count,
        "failure_count": failure_count,
        "failure_rate_ratio": failure_rate_ratio,
        "duration_stats_seconds": duration_stats,
        "failure_class_histogram": failure_class_histogram,
        "backlog_count": len(backlog_rows),
        "backlog_examples": backlog_examples,
        "anomaly_flags": anomaly_flags,
        "per_day_breakdown": per_day_breakdown,
        "unbucketed_row_count": unbucketed_row_count,
    }
