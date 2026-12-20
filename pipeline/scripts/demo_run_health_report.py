#!/usr/bin/env python3
"""Read-only run-health reporter for ``cs2_demo_processing``.

Thin IO shell around ``cs_data_pipeline.demo_tasks.demo_run_health``: parses
``--window {24h,7d}``, fetches ``fact_demo_processing_ops`` rows from
Postgres for that window, and prints a summary in markdown (default) or JSON
(``--json``) per the LLM-first output contract defined in the aggregation
module.

Design rules:

* **Read-only reporter**: exit code 0 always for a successful report (even an
  empty window); non-zero only on connection/config failure or invalid
  arguments.
* **Env-based config** uses the standard POSTGRES_* variables
  (``POSTGRES_HOST`` / ``POSTGRES_PORT`` / ``POSTGRES_DATABASE`` /
  ``POSTGRES_USER`` / ``POSTGRES_PASSWORD`` / ``POSTGRES_SSLMODE``, arg >
  env > default via ``cs_data_pipeline.utils.config.resolve``). Credentials
  missing -> fail loud, non-zero exit.
* **Fail-loud ``--config``**: when an explicit ``--config`` path is given it
  routes through ``load_required_env_file`` (the shared helper in
  ``cs_data_pipeline.config.env_file``), so a
  typo'd/missing path fails immediately instead of booting on defaults.
* The aggregation core itself is a pure function with no I/O; this script is
  deliberately thin so it can be exercised in tests via an injected
  ``fetch_rows`` callable.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

# Add the pipeline/ directory (sibling of scripts/) to Python path so
# cs_data_pipeline is importable regardless of cwd/PYTHONPATH (standard
# script bootstrap).
_script_dir = Path(__file__).resolve().parent.parent
if str(_script_dir) not in sys.path:
    sys.path.insert(0, str(_script_dir))

try:
    import psycopg2
    from psycopg2.extras import RealDictCursor

    PSYCOPG2_AVAILABLE = True
except ImportError:  # pragma: no cover - exercised on minimal test hosts
    PSYCOPG2_AVAILABLE = False
    psycopg2 = None
    RealDictCursor = None

from cs_data_pipeline.config.env_file import MissingEnvFileError, load_required_env_file
from cs_data_pipeline.demo_tasks.demo_run_health import summarize_run_health
from cs_data_pipeline.utils.config import resolve

logger = logging.getLogger(__name__)

DEFAULT_SCHEMA = "hltv_metadata_bronze"
WINDOW_CHOICES = ("24h", "7d")

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_ROW_SELECT_COLUMNS = (
    "hltv_match_id",
    "match_key",
    "dem_file_s3_key",
    "map_name",
    "parser_status",
    "processing_status",
    "demo_parse_error",
    "demo_processing_error",
    "created_at",
    "updated_at",
    "demo_parsed_at",
    "demo_processed_at",
)


def _validate_identifier(value: str, *, name: str) -> str:
    text = str(value or "").strip()
    if not _IDENTIFIER_RE.match(text):
        raise ValueError(f"Invalid PostgreSQL identifier for {name}: {value!r}")
    return text


def parse_window(value: str, *, now: Optional[datetime] = None) -> tuple[datetime, datetime]:
    """Parse ``--window`` into inclusive ``(window_start_utc, window_end_utc)``.

    Only ``24h`` and ``7d`` are accepted; anything else raises ``ValueError``
    with a clear message (fail loud). ``now`` defaults to wall-clock UTC.
    """
    reference = now or datetime.now(timezone.utc)
    if value == "24h":
        start = reference - timedelta(hours=24)
    elif value == "7d":
        start = reference - timedelta(days=7)
    else:
        raise ValueError(f"Invalid --window {value!r}; must be one of: {', '.join(WINDOW_CHOICES)}")
    return start, reference


@dataclass(frozen=True)
class PostgresConnParams:
    host: str
    port: int
    database: str
    user: str
    password: str
    sslmode: str = "require"


def _build_conn_params() -> PostgresConnParams:
    """Resolve Postgres connection params from env (arg > env > default).

    Uses the standard POSTGRES_* variables. Raises
    ``ValueError`` naming the missing variables when any required one is
    absent -- fail loud, never boot on partial defaults. SSL mode honors
    ``POSTGRES_SSLMODE`` and
    defaults to ``require`` when unset, preserving the remote-host TLS behavior the
    reporter was validated against; VPS-local Postgres sets
    ``POSTGRES_SSLMODE=disable`` in its .env to opt out.
    """
    host = resolve(None, "POSTGRES_HOST")
    port_raw = resolve(None, "POSTGRES_PORT", "5432")
    database = resolve(None, "POSTGRES_DATABASE")
    user = resolve(None, "POSTGRES_USER")
    password = resolve(None, "POSTGRES_PASSWORD")
    sslmode = resolve(None, "POSTGRES_SSLMODE", "require")

    missing = [
        name
        for name, value in (
            ("POSTGRES_HOST", host),
            ("POSTGRES_DATABASE", database),
            ("POSTGRES_USER", user),
            ("POSTGRES_PASSWORD", password),
        )
        if not value
    ]
    if missing:
        raise ValueError(
            "Missing PostgreSQL credentials; set environment variables: "
            + ", ".join(missing)
        )
    try:
        port = int(port_raw)
    except (TypeError, ValueError):
        raise ValueError(f"Invalid POSTGRES_PORT: {port_raw!r}") from None
    if not (0 < port < 65536):
        raise ValueError(f"Invalid POSTGRES_PORT: {port_raw!r}")

    return PostgresConnParams(
        host=host,
        port=port,
        database=database,
        user=user,
        password=password,
        sslmode=sslmode,
    )


def _fetch_rows(
    params: PostgresConnParams,
    schema: str,
    window_start: datetime,
    window_end: datetime,
) -> List[dict[str, Any]]:
    """Fetch ``fact_demo_processing_ops`` rows for the window as dicts."""
    if not PSYCOPG2_AVAILABLE:
        raise RuntimeError(
            "psycopg2 not installed; install with: pip install psycopg2-binary"
        )
    connection = psycopg2.connect(
        host=params.host,
        port=params.port,
        database=params.database,
        user=params.user,
        password=params.password,
        connect_timeout=10,
        application_name="demo_run_health_report",
        sslmode=params.sslmode,
    )
    try:
        columns = ", ".join(_ROW_SELECT_COLUMNS)
        query = f"""
        SELECT {columns}
        FROM {schema}.fact_demo_processing_ops
        WHERE created_at >= %s AND created_at < %s
        ORDER BY created_at
        """
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(query, (window_start, window_end))
            return [dict(row) for row in cursor.fetchall()]
    finally:
        connection.close()


def _fmt_ratio(value: Optional[float]) -> str:
    if value is None:
        return "n/a"
    return f"{value:.4f}"


def _fmt_seconds(value: Optional[float]) -> str:
    if value is None:
        return "n/a"
    return f"{value:.1f}"


def render_markdown(summary: Dict[str, Any]) -> str:
    """Render the summary as markdown, mirroring the JSON field names."""
    lines: List[str] = ["# Demo Processing Run Health", ""]
    for key in (
        "schema_version",
        "window_start_utc",
        "window_end_utc",
        "generated_at_utc",
    ):
        lines.append(f"- **{key}**: {summary.get(key)}")
    lines.append("")
    lines.append("| metric | value |")
    lines.append("| --- | --- |")
    for key in (
        "row_count",
        "success_count",
        "failure_count",
        "backlog_count",
        "unbucketed_row_count",
    ):
        lines.append(f"| {key} | {summary.get(key)} |")
    lines.append(f"| failure_rate_ratio | {_fmt_ratio(summary.get('failure_rate_ratio'))} |")
    lines.append("")

    lines.append("## status_counts")
    lines.append("| status | count |")
    lines.append("| --- | --- |")
    for status, count in (summary.get("status_counts") or {}).items():
        lines.append(f"| {status} | {count} |")
    lines.append("")

    lines.append("## duration_stats_seconds")
    lines.append("| metric | value |")
    lines.append("| --- | --- |")
    duration_stats = summary.get("duration_stats_seconds") or {}
    for key in ("sample_count", "unknown_sample_count"):
        lines.append(f"| {key} | {duration_stats.get(key)} |")
    for key in (
        "duration_min_seconds",
        "duration_median_seconds",
        "duration_max_seconds",
        "duration_first_half_median_seconds",
        "duration_second_half_median_seconds",
    ):
        lines.append(f"| {key} | {_fmt_seconds(duration_stats.get(key))} |")
    lines.append("")

    lines.append("## failure_class_histogram")
    lines.append("| failure_class | count | examples |")
    lines.append("| --- | --- | --- |")
    histogram = summary.get("failure_class_histogram") or []
    if histogram:
        for entry in histogram:
            examples = "; ".join(
                f"{example.get('match_id')}: {example.get('error')}"
                for example in (entry.get("examples") or [])
            )
            lines.append(f"| {entry.get('failure_class')} | {entry.get('count')} | {examples} |")
    else:
        lines.append("| _none_ | 0 | - |")
    lines.append("")

    lines.append("## backlog_examples")
    lines.append("| match_id | status | age_seconds |")
    lines.append("| --- | --- | --- |")
    backlog_examples = summary.get("backlog_examples") or []
    if backlog_examples:
        for example in backlog_examples:
            age = example.get("age_seconds")
            lines.append(
                f"| {example.get('match_id')} | {example.get('status')} | {age if age is not None else 'n/a'} |"
            )
    else:
        lines.append("| _none_ | - | - |")
    lines.append("")

    lines.append("## anomaly_flags")
    lines.append("| flag | value |")
    lines.append("| --- | --- |")
    for flag, value in (summary.get("anomaly_flags") or {}).items():
        lines.append(f"| {flag} | {value} |")
    lines.append("")

    lines.append("## per_day_breakdown")
    lines.append(
        "| day_utc | row_count | success | failed | pending | processing | unknown | failure_rate_ratio |"
    )
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for entry in summary.get("per_day_breakdown") or []:
        lines.append(
            "| {day} | {row_count} | {success} | {failed} | {pending} | {processing} | {unknown} | {ratio} |".format(
                day=entry.get("day_utc"),
                row_count=entry.get("row_count"),
                success=entry.get("success_count"),
                failed=entry.get("failure_count"),
                pending=entry.get("pending_count"),
                processing=entry.get("processing_count"),
                unknown=entry.get("unknown_status_count"),
                ratio=_fmt_ratio(entry.get("failure_rate_ratio")),
            )
        )
    lines.append("")

    return "\n".join(lines)


def render_json(summary: Dict[str, Any]) -> str:
    """Render the summary as pretty JSON (identical structure to markdown)."""
    return json.dumps(summary, indent=2, sort_keys=True)


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="demo_run_health_report.py",
        description=(
            "Read-only run-health reporter for cs2_demo_processing: aggregates "
            "fact_demo_processing_ops rows for a window and prints a markdown "
            "(default) or JSON summary per the LLM-first output contract."
        ),
    )
    parser.add_argument(
        "--window",
        default="24h",
        help=f"Reporting window; one of: {', '.join(WINDOW_CHOICES)} (default: 24h)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit JSON instead of markdown (identical summary structure)",
    )
    parser.add_argument(
        "--config",
        "-c",
        help="Path to a .env file with POSTGRES_* settings (fail-loud on missing file)",
    )
    parser.add_argument(
        "--schema",
        default=DEFAULT_SCHEMA,
        help=f"Postgres schema holding fact_demo_processing_ops (default: {DEFAULT_SCHEMA})",
    )
    return parser.parse_args(argv)


def main(
    argv: Optional[List[str]] = None,
    *,
    fetch_rows: Callable[..., List[dict[str, Any]]] = _fetch_rows,
) -> int:
    """Run the reporter; returns the process exit code.

    ``fetch_rows`` is injectable for tests (default: real Postgres fetch).
    Exit 0 always for a successful report; non-zero only on invalid args (2),
    or config/connection failure (1).
    """
    args = _parse_args(argv)

    try:
        window_start, window_end = parse_window(args.window)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.config:
        try:
            load_required_env_file(args.config)
        except MissingEnvFileError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1

    try:
        schema = _validate_identifier(args.schema, name="--schema")
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    try:
        params = _build_conn_params()
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    try:
        rows = fetch_rows(params, schema, window_start, window_end)
    except Exception as exc:  # connection or query failure -> fail loud, non-zero
        logger.exception("failed to fetch fact_demo_processing_ops rows")
        print(f"ERROR: failed to fetch demo processing rows: {exc}", file=sys.stderr)
        return 1

    summary = summarize_run_health(
        rows,
        window_start_utc=window_start,
        window_end_utc=window_end,
        generated_at_utc=window_end,
    )

    if args.json:
        print(render_json(summary))
    else:
        print(render_markdown(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
