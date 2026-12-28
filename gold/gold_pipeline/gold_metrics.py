"""gold_pipeline/gold_metrics.py
--------------------------------
Lightweight, single-node observability for the gold build: per-window row
deltas + max(match_date) freshness per gold table, plus a simple anomaly
signal for unexpected row-count deltas.

Design
------
``gold_pipeline_runs`` / ``main.logs`` is DEAD (retired alongside the
Trino bootstrap + watermark plane) -- this module does NOT reuse or reference
it. Instead:

* Pure compute functions (:func:`compute_row_delta`, :func:`detect_anomaly`,
  :func:`build_table_metrics`, :func:`format_metrics_line`) contain all the
  logic and take plain Python values in/out -- they are fully unit-testable
  with zero I/O.
* Best-effort DuckDB ``delta_scan`` I/O (:func:`snapshot_table`) reads one
  gold Delta table's row_count + max(match_date) for a window. Any failure
  (missing duckdb, missing/unreachable OVH Object Storage, query error) returns ``None``
  and never raises -- this mirrors the existing
  ``delta_scan_count_summary`` contract in
  ``scripts/rebuild_gold_dbt_weekly.py`` so a metrics failure can never abort
  a build.
* A tiny append-only JSONL baseline log
  (``scripts/logs/gold_metrics_history.jsonl`` by default) persists one line
  per (table, window) snapshot. The baseline for a window is that SAME
  window's most recent prior record -- the log is keyed on
  ``(table, window_start, window_end)`` -- so the delta answers "did
  rebuilding THIS window change its row count", not "how does this week
  compare to last week". Keying on ``table`` alone would flag normal
  week-to-week volume drift and, on a fresh ``--reset`` run, diff window 1
  against the previous run's final window (a burst of false anomalies).
  ``scripts/logs/`` is already covered by the repo's ``logs/`` .gitignore
  entry.

Anomaly rule (untuned; a reasonable, documented default -- see
:func:`detect_anomaly`):

* A transition between zero and non-zero rows (in either direction) is
  ALWAYS flagged, regardless of magnitude. When the table+window is a known
  silver temporal-boundary coverage onset (event states from 2026-03-17), the flag
  is still raised but the reason is ANNOTATED as expected-by-design so backfill isn't misread as
  corruption (see :func:`expected_coverage_gap_note`).
* Otherwise, a relative delta whose magnitude exceeds 50% is flagged, but
  only once the baseline count clears a small floor (default 20 rows) --
  this avoids noisy flags on tiny-N windows where a swing from e.g. 2 rows
  to 4 rows is expected noise, not a real anomaly.

Tables covered
--------------
The ~15 match_date-windowed terminal gold marts (the ``.py`` models under
``models/marts/gold/`` that carry a ``match_date`` column and are rebuilt
per-window). ``dim_players`` / ``dim_team`` are explicitly EXCLUDED -- they
are global identity dimensions with no ``match_date`` window.
``gold_player_position_density_total`` is also excluded -- it is a lifetime
rollup aggregated across all match_dates, not a per-window table.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Optional

from cs_platform_common.lake_access import LakeSettings, apply_httpfs_settings, build_secret_ddl

# --------------------------------------------------------------------------- #
# Tables covered by observability: the match_date-windowed terminal gold
# marts. Kept as a plain tuple (not imported from a dbt manifest) so this
# module has zero dbt/DuckDB-at-import-time dependency and stays trivially
# unit-testable. Update this list if a windowed mart is added/removed.
# --------------------------------------------------------------------------- #
GOLD_OBSERVED_TABLES: tuple[str, ...] = (
    "gold_clutch_events",
    "gold_damage_sources",
    "gold_economy_round",
    "gold_match_player_summary",
    "gold_match_team_summary",
    "gold_objective_events",
    "gold_opening_duels",
    "gold_player_position_density",
    "gold_player_position_samples",
    "gold_player_round_stats",
    "gold_round_timeline_summary",
    "gold_team_round_stats",
    "gold_trades",
    "gold_utility_impact",
    "gold_weapon_usage",
)

# Explicitly excluded: static identity dims (no match_date window) and the
# lifetime rollup (aggregates across all match_dates, not per-window).
GOLD_EXCLUDED_TABLES: tuple[str, ...] = (
    "dim_players",
    "dim_team",
    "gold_player_position_density_total",
)

# Anomaly thresholds (untuned defaults -- see module docstring).
DEFAULT_RELATIVE_DELTA_THRESHOLD = 0.5  # 50% relative change
DEFAULT_BASELINE_FLOOR = 20  # rows; below this, relative-delta noise is ignored

# Silver temporal data boundaries (see MEMORY: "Silver Temporal Data
# Boundaries"). Before these dates the underlying silver inputs are empty by
# DESIGN, so a windowed rebuild that crosses one of these dates will show a
# legitimate 0->nonzero transition for the affected marts as coverage begins.
# That is expected backfill behaviour, not corruption -- so the always-flag
# 0<->nonzero rule is annotated (not suppressed) for these marts when the
# window ends before the boundary, so an operator reading the report is not
# misled into treating expected-by-design coverage gaps as data health issues.
EVENT_STATE_BOUNDARY = "2026-03-17"  # player_event_states / team_event_states begin

# Marts whose row counts depend on event-state availability (empty before
# EVENT_STATE_BOUNDARY -- rows are still produced via fallback for the round
# marts, but the event-state-derived marts genuinely start empty).
_EVENT_STATE_DEPENDENT_TABLES: frozenset[str] = frozenset(
    {
        "gold_economy_round",
        "gold_player_round_stats",
        "gold_team_round_stats",
    }
)

# Default JSONL history log location, relative to the repo root. Already
# covered by the repo-root ``logs/`` .gitignore entry (scripts/logs/).
DEFAULT_HISTORY_LOG = Path(__file__).resolve().parent.parent / "scripts" / "logs" / "gold_metrics_history.jsonl"

# JSONL log compaction bound. The log is append-only, so without a bound it
# would grow forever and read_last_snapshot's O(n) scan would slow linearly.
# After an append that pushes the line count past this threshold, the log is
# compacted in place to the LATEST record per (table, window_start,
# window_end) key. With ~15 windowed marts x ~18 weekly windows the compacted
# steady-state is ~270 lines, so a 2000-line trigger compacts roughly once per
# ~7 full rebuilds while never losing the latest baseline for any key.
DEFAULT_HISTORY_COMPACT_THRESHOLD = 2000


# --------------------------------------------------------------------------- #
# Pure data model
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class TableMetrics:
    """One table's observability record for a single window."""

    table: str
    window_start: str
    window_end: str
    row_count: Optional[int]
    max_match_date: Optional[str]
    previous_row_count: Optional[int]
    row_delta: Optional[int]
    relative_delta: Optional[float]
    is_anomaly: bool
    anomaly_reason: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "table": self.table,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "row_count": self.row_count,
            "max_match_date": self.max_match_date,
            "previous_row_count": self.previous_row_count,
            "row_delta": self.row_delta,
            "relative_delta": self.relative_delta,
            "is_anomaly": self.is_anomaly,
            "anomaly_reason": self.anomaly_reason,
        }


# --------------------------------------------------------------------------- #
# Pure compute functions (no I/O; fully unit-testable)
# --------------------------------------------------------------------------- #
def expected_coverage_gap_note(table: str, window_end: str) -> Optional[str]:
    """Return a note if ``table`` is expected to be empty for this window.

    A windowed rebuild whose ``window_end`` falls before a silver temporal
    boundary will legitimately produce zero rows for the marts that depend on
    the data that only begins at that boundary. Returns a short human-readable
    note in that case (to annotate a 0<->nonzero anomaly reason), else
    ``None``. Pure string comparison -- ISO ``YYYY-MM-DD`` dates sort
    lexicographically, so no date parsing is needed.
    """
    if table in _EVENT_STATE_DEPENDENT_TABLES and window_end < EVENT_STATE_BOUNDARY:
        return (
            f"expected: {table} is event-state-dependent; event states begin "
            f"{EVENT_STATE_BOUNDARY} (silver temporal boundary), so pre-boundary "
            f"windows are empty by design"
        )
    return None


def compute_row_delta(
    current: Optional[int], previous: Optional[int]
) -> tuple[Optional[int], Optional[float]]:
    """Return ``(row_delta, relative_delta)`` for ``current`` vs ``previous``.

    * If either value is ``None`` (unknown -- e.g. delta_scan failed, or no
      prior baseline exists), both outputs are ``None``: an unknown delta is
      not "zero change", it is "we cannot say".
    * ``row_delta = current - previous``.
    * ``relative_delta = row_delta / previous`` when ``previous > 0``.
    * When ``previous == 0`` and ``current`` is non-zero, ``relative_delta``
      is ``None`` (division by zero is meaningless here); the 0<->nonzero
      transition is instead caught explicitly by :func:`detect_anomaly`.
    * When ``previous == 0`` and ``current == 0``, ``relative_delta`` is
      ``0.0`` (no change).
    """
    if current is None or previous is None:
        return None, None

    row_delta = current - previous
    if previous == 0:
        relative_delta = 0.0 if current == 0 else None
    else:
        relative_delta = row_delta / previous
    return row_delta, relative_delta


def detect_anomaly(
    current: Optional[int],
    previous: Optional[int],
    *,
    relative_delta_threshold: float = DEFAULT_RELATIVE_DELTA_THRESHOLD,
    baseline_floor: int = DEFAULT_BASELINE_FLOOR,
    coverage_gap_note: Optional[str] = None,
) -> tuple[bool, Optional[str]]:
    """Return ``(is_anomaly, reason)`` for a row-count transition.

    Rules (see module docstring for rationale):

    1. Unknown current or previous count -> never an anomaly (nothing to
       compare; ``current is None`` means this run's count itself is
       unknown, which is a separate "metrics failed" concern, not a data
       anomaly).
    2. A transition between zero and non-zero rows (in either direction) is
       ALWAYS flagged, regardless of the baseline floor. When
       ``coverage_gap_note`` is supplied (this table+window is expected to be
       empty by design -- a silver temporal boundary backfill), the flag is
       still raised but the reason is ANNOTATED with that note so an operator
       is not misled into treating expected coverage onset as corruption.
    3. Otherwise, flag when ``previous >= baseline_floor`` AND
       ``abs(relative_delta) > relative_delta_threshold``.
    4. Below the baseline floor (and not a 0<->nonzero transition), never
       flag -- small-N swings are expected noise.
    """
    if current is None or previous is None:
        return False, None

    if previous == 0 and current != 0:
        reason = f"went from 0 to {current} rows"
        if coverage_gap_note:
            reason += f" [{coverage_gap_note}]"
        return True, reason
    if previous != 0 and current == 0:
        reason = f"dropped from {previous} rows to 0"
        if coverage_gap_note:
            reason += f" [{coverage_gap_note}]"
        return True, reason

    if previous < baseline_floor:
        return False, None

    row_delta = current - previous
    relative_delta = row_delta / previous
    if abs(relative_delta) > relative_delta_threshold:
        direction = "increase" if relative_delta > 0 else "decrease"
        pct = abs(relative_delta) * 100
        return True, (
            f"{pct:.1f}% {direction} vs previous ({previous} -> {current} rows), "
            f"exceeds {relative_delta_threshold * 100:.0f}% threshold"
        )
    return False, None


def build_table_metrics(
    table: str,
    window_start: str,
    window_end: str,
    row_count: Optional[int],
    max_match_date: Optional[str],
    previous_row_count: Optional[int],
    *,
    relative_delta_threshold: float = DEFAULT_RELATIVE_DELTA_THRESHOLD,
    baseline_floor: int = DEFAULT_BASELINE_FLOOR,
) -> TableMetrics:
    """Assemble a :class:`TableMetrics` record from raw snapshot values.

    Pure function: no I/O. ``row_count`` / ``max_match_date`` are the
    CURRENT window's snapshot (``None`` if the snapshot failed);
    ``previous_row_count`` is the prior baseline for this table (``None`` if
    no baseline exists yet, e.g. first run). A 0<->nonzero flag for a mart
    whose data begins at a silver temporal boundary is annotated (not
    suppressed) via :func:`expected_coverage_gap_note`.
    """
    row_delta, relative_delta = compute_row_delta(row_count, previous_row_count)
    is_anomaly, reason = detect_anomaly(
        row_count,
        previous_row_count,
        relative_delta_threshold=relative_delta_threshold,
        baseline_floor=baseline_floor,
        coverage_gap_note=expected_coverage_gap_note(table, window_end),
    )
    return TableMetrics(
        table=table,
        window_start=window_start,
        window_end=window_end,
        row_count=row_count,
        max_match_date=max_match_date,
        previous_row_count=previous_row_count,
        row_delta=row_delta,
        relative_delta=relative_delta,
        is_anomaly=is_anomaly,
        anomaly_reason=reason,
    )


def format_metrics_line(metrics: TableMetrics) -> str:
    """Render one :class:`TableMetrics` record as a single human-readable line.

    Intended for console/log output alongside the existing
    ``delta_scan_count_summary`` one-liner. Never raises.
    """
    if metrics.row_count is None:
        return f"  {metrics.table}: row count unavailable (delta_scan failed or table missing)"

    freshness = metrics.max_match_date or "n/a"
    delta_part = ""
    if metrics.row_delta is not None:
        sign = "+" if metrics.row_delta >= 0 else ""
        pct = f" ({metrics.relative_delta * 100:+.1f}%)" if metrics.relative_delta is not None else ""
        delta_part = f", delta {sign}{metrics.row_delta}{pct} vs previous"
    else:
        delta_part = ", no previous baseline"

    line = (
        f"  {metrics.table}: rows={metrics.row_count} "
        f"freshness(table max match_date)={freshness}"
        f"{delta_part}"
    )
    if metrics.is_anomaly:
        line += f"  [ANOMALY: {metrics.anomaly_reason}]"
    return line


# --------------------------------------------------------------------------- #
# Best-effort DuckDB delta_scan I/O (mirrors delta_scan_count_summary's
# never-raise contract). Local imports so this module has zero hard
# dependency on duckdb at import time.
# --------------------------------------------------------------------------- #
def open_metrics_connection():  # noqa: ANN201 - returns a duckdb connection or None
    """Open ONE DuckDB connection with a TEMPORARY S3 secret, or ``None``.

    Best-effort: any failure (missing duckdb, bad env, etc.) returns
    ``None`` and never raises. The secret is ``TEMPORARY`` (session-scoped,
    in-memory) rather than ``PERSISTENT`` so it does not churn the on-disk
    DuckDB secret store; the caller opens this connection ONCE per window and
    reuses it across all observed tables (15x fewer connections + secret
    writes per window than a per-table connection). Caller owns closing it.
    """
    try:
        import duckdb  # local import; optional dependency

        settings = LakeSettings.from_environment()

        conn = duckdb.connect()
        ddl = build_secret_ddl(settings, secret_name="_gold_metrics_snapshot").reveal()
        conn.execute(ddl.replace("CREATE OR REPLACE SECRET", "CREATE OR REPLACE TEMPORARY SECRET", 1))
        apply_httpfs_settings(conn)
        return conn
    except Exception:
        return None


def snapshot_table(
    table: str,
    window_start: str,
    window_end: str,
    conn=None,  # noqa: ANN001 - optional reused duckdb connection
) -> tuple[Optional[int], Optional[str]]:
    """Return ``(row_count, max_match_date)`` for ``table`` over the window.

    Best-effort: ANY failure (missing duckdb package, missing env vars,
    unreachable MinIO, missing table, query error) returns ``(None, None)``
    and never raises. Mirrors ``delta_scan_count_summary`` in
    ``scripts/rebuild_gold_dbt_weekly.py``.

    ``row_count`` is scoped to the window (``match_date BETWEEN start AND
    end``); ``max_match_date`` is the table-wide freshness watermark (not
    window-scoped) so staleness is visible even when the current window
    itself is empty.

    ``conn`` -- optional pre-opened connection (from
    :func:`open_metrics_connection`) to reuse across tables. When omitted, a
    throwaway connection + TEMPORARY secret is opened and closed for this one
    call (still never PERSISTENT). Passing a shared connection avoids opening
    15 connections + writing the secret 15 times per window.

    Path resolution reuses :func:`gold_pipeline.duckdb_paths.gold_delta_path`
    -- no hardcoded s3 paths. ``window_start`` / ``window_end`` are bound as
    query PARAMETERS (not string-interpolated), so a malformed date value
    fails at bind time as a normal query error (still swallowed to
    ``(None, None)``) rather than corrupting the SQL text. The ``delta_scan``
    path is a table identifier from the fixed :data:`GOLD_OBSERVED_TABLES`
    allow-list -- DuckDB cannot bind a scan target as a parameter, so it is
    interpolated, but it is never user-controlled.
    """
    try:
        from gold_pipeline.duckdb_paths import gold_delta_path

        path = gold_delta_path(table)

        own_conn = conn is None
        active = conn if conn is not None else open_metrics_connection()
        if active is None:
            return None, None
        try:
            row_count = active.execute(
                f"SELECT COUNT(*) FROM delta_scan('{path}') "
                "WHERE match_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)",
                [window_start, window_end],
            ).fetchone()[0]
            max_match_date_raw = active.execute(
                f"SELECT MAX(match_date) FROM delta_scan('{path}')"
            ).fetchone()[0]
            max_match_date = str(max_match_date_raw) if max_match_date_raw is not None else None
            return int(row_count), max_match_date
        finally:
            if own_conn:
                active.close()
    except Exception:
        return None, None


# --------------------------------------------------------------------------- #
# Append-only JSONL baseline log
# --------------------------------------------------------------------------- #
def read_last_snapshot(
    table: str,
    window_start: str,
    window_end: str,
    history_log: Path = DEFAULT_HISTORY_LOG,
) -> Optional[dict[str, Any]]:
    """Return the most recent JSONL record for this *same window*, or ``None``.

    The baseline is keyed on ``(table, window_start, window_end)`` -- NOT on
    ``table`` alone. This is deliberate: the observability signal we want is
    "did rebuilding THIS window change its row count", so a window must be
    compared to its OWN prior build, not to a different calendar window.

    Keying on ``table`` alone would compare contiguous windows to each other
    (flagging normal week-to-week volume drift as an anomaly) and, on a fresh
    ``--reset`` run, would diff window 1 against the previous run's final
    window (a burst of false anomalies, since the append-only log is never
    truncated). Window-keying resolves both.

    Best-effort: a missing file, unreadable file, or malformed lines never
    raise -- malformed lines are skipped, a missing file yields ``None``.
    """
    if not history_log.exists():
        return None
    last: Optional[dict[str, Any]] = None
    try:
        with history_log.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except (json.JSONDecodeError, ValueError):
                    continue
                if (
                    record.get("table") == table
                    and record.get("window_start") == window_start
                    and record.get("window_end") == window_end
                ):
                    last = record
    except OSError:
        return None
    return last


def append_snapshot(
    metrics: TableMetrics,
    history_log: Path = DEFAULT_HISTORY_LOG,
    *,
    compact_threshold: int = DEFAULT_HISTORY_COMPACT_THRESHOLD,
) -> bool:
    """Append ``metrics`` as one JSONL line to ``history_log``.

    Best-effort: creates parent directories as needed. Returns ``True`` on
    success, ``False`` on any I/O error (never raises) so a logging failure
    can never abort the build.

    Bounded growth: after the append, if the file exceeds ``compact_threshold``
    lines it is compacted in place (see :func:`compact_history_log`) to the
    latest record per key, so the append-only log cannot grow without bound and
    the per-window read scan stays cheap. Passing ``compact_threshold <= 0``
    disables compaction (used by tests that assert raw append behaviour).
    """
    try:
        history_log.parent.mkdir(parents=True, exist_ok=True)
        # Single-writer assumption: the gold rebuild driver runs serially
        # (--threads 1), so one process appends at a time. Emit the record +
        # trailing newline in ONE write() call so a line is never torn across
        # two partial writes if that assumption is ever violated.
        line = json.dumps(metrics.to_dict(), sort_keys=True) + "\n"
        with history_log.open("a", encoding="utf-8") as fh:
            fh.write(line)
    except OSError:
        return False

    if compact_threshold and compact_threshold > 0:
        # Compaction is itself best-effort: a failure to compact must never
        # fail the append (the record is already durably written above).
        try:
            if _line_count_at_least(history_log, compact_threshold + 1):
                compact_history_log(history_log)
        except OSError:
            pass
    return True


def _line_count_at_least(history_log: Path, n: int) -> bool:
    """Return True if ``history_log`` has at least ``n`` lines (early-exit).

    Cheap check that stops scanning as soon as the threshold is reached, so it
    does not itself become an O(n) full read on every append.
    """
    count = 0
    with history_log.open("r", encoding="utf-8") as fh:
        for _ in fh:
            count += 1
            if count >= n:
                return True
    return False


def compact_history_log(history_log: Path = DEFAULT_HISTORY_LOG) -> bool:
    """Rewrite ``history_log`` keeping only the LATEST record per key.

    Key = ``(table, window_start, window_end)``. The last (most recent)
    record for each key is retained in first-seen order of the compacted set;
    all earlier duplicates are dropped. This bounds the file to one line per
    observed (table, window) pair and keeps :func:`read_last_snapshot` fast,
    while GUARANTEEING the current anomaly baseline for every key survives.

    Safe rewrite: the compacted content is written to a sibling temp file and
    then atomically ``os.replace``'d over the original, so a crash mid-compact
    leaves the original log intact. Malformed lines are skipped (same as the
    reader). Returns ``True`` on success, ``False`` on any I/O error (never
    raises) -- a compaction failure leaves the append-only log untouched.
    """
    if not history_log.exists():
        return True
    try:
        latest: dict[tuple, str] = {}
        order: list[tuple] = []
        with history_log.open("r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    record = json.loads(stripped)
                except (json.JSONDecodeError, ValueError):
                    continue
                key = (
                    record.get("table"),
                    record.get("window_start"),
                    record.get("window_end"),
                )
                if key not in latest:
                    order.append(key)
                # Overwrite so the LATEST occurrence for the key wins.
                latest[key] = json.dumps(record, sort_keys=True) + "\n"

        tmp = history_log.with_suffix(history_log.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            for key in order:
                fh.write(latest[key])
        os.replace(tmp, history_log)
        return True
    except OSError:
        return False


# --------------------------------------------------------------------------- #
# Top-level orchestration: one call per window from the driver.
# --------------------------------------------------------------------------- #
def gold_observability_report(
    window_start: str,
    window_end: str,
    *,
    tables: Iterable[str] = GOLD_OBSERVED_TABLES,
    history_log: Path = DEFAULT_HISTORY_LOG,
    relative_delta_threshold: float = DEFAULT_RELATIVE_DELTA_THRESHOLD,
    baseline_floor: int = DEFAULT_BASELINE_FLOOR,
) -> Optional[str]:
    """Build + log a per-window observability report; return it as one string.

    For each table in ``tables``: snapshot current row_count + freshness via
    :func:`snapshot_table`, look up the previous baseline via
    :func:`read_last_snapshot`, compute the delta/anomaly via
    :func:`build_table_metrics`, append the new snapshot via
    :func:`append_snapshot`, and format a line via :func:`format_metrics_line`.

    Best-effort end-to-end: this function is designed to be called from a
    guarded ``try/except`` at the call site (mirroring
    ``delta_scan_count_summary``'s contract) so ANY unexpected failure here
    never aborts the build. Returns ``None`` only if ``tables`` is empty;
    otherwise always returns a joined multi-line string (individual table
    rows degrade gracefully to "unavailable" on per-table failures).

    Opens ONE DuckDB connection (with a session-scoped TEMPORARY secret) and
    reuses it across all tables, so a full window costs a single connection +
    a single secret write rather than one per table (RAM-friendly on this
    single node).
    """
    lines: list[str] = []
    # One shared connection per window (never PERSISTENT secret). ``None`` when
    # duckdb is unavailable/unreachable -- snapshot_table then degrades every
    # table to (None, None) via its own best-effort path. Never raises.
    conn = open_metrics_connection()
    try:
        for table in tables:
            row_count, max_match_date = snapshot_table(
                table, window_start, window_end, conn=conn
            )
            # Baseline is this SAME window's prior build (window-keyed), so the
            # delta answers "did rebuilding this window change its row count".
            previous = read_last_snapshot(
                table, window_start, window_end, history_log=history_log
            )
            previous_row_count = previous.get("row_count") if previous else None

            metrics = build_table_metrics(
                table,
                window_start,
                window_end,
                row_count,
                max_match_date,
                previous_row_count,
                relative_delta_threshold=relative_delta_threshold,
                baseline_floor=baseline_floor,
            )
            append_snapshot(metrics, history_log=history_log)
            lines.append(format_metrics_line(metrics))
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    if not lines:
        return None
    return "\n".join(lines)
