#!/usr/bin/env python3
"""Report and optionally clean duplicate fact_demo_processing_ops natural keys.

This script inspects duplicate `(hltv_match_id, dem_file_s3_key)` rows in
`fact_demo_processing_ops`, reports whether the natural-key unique index can be
created safely, and can optionally delete duplicate rows and create the index.

Default behavior is report-only. No rows are modified unless `--apply-delete`
is passed. The unique index is only created when `--create-index` is passed.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import psycopg2
from psycopg2.extras import RealDictCursor

# Add the pipeline/ directory (this script's parent's parent) to Python path
# so cs_data_pipeline is importable when this script is run directly
# (standard script bootstrap).
_script_dir = Path(__file__).resolve().parent.parent
if str(_script_dir) not in sys.path:
    sys.path.insert(0, str(_script_dir))

from cs_data_pipeline.config.local_bronze_writer_gate import (  # noqa: E402
    assert_local_bronze_writes_enabled,
)
from cs_data_pipeline.config.env_file import (  # noqa: E402
    MissingEnvFileError,
    load_required_env_file,
)


UNIQUE_INDEX_NAME = "uk_fact_demo_processing_ops_match_demo"
TABLE_NAME = "fact_demo_processing_ops"
DEFAULT_SCHEMA = "hltv_metadata_bronze"
VALID_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

LOGGER = logging.getLogger("fact_demo_processing_ops_natural_key_cleanup")


@dataclass
class Config:
    schema: str
    host: str
    port: int
    database: str
    user: str
    password: str

    @classmethod
    def from_env(cls, schema_override: Optional[str] = None) -> "Config":
        return cls(
            schema=schema_override or os.getenv("POSTGRES_SCHEMA", DEFAULT_SCHEMA),
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            database=os.getenv("POSTGRES_DATABASE", "cs_platform"),
            user=os.getenv("POSTGRES_USER", "cs_platform_owner"),
            password=os.getenv("POSTGRES_PASSWORD", ""),
        )


@dataclass
class DuplicateGroup:
    hltv_match_id: int
    dem_file_s3_key: str
    duplicate_count: int
    keep_row: Dict[str, Any]
    delete_rows: List[Dict[str, Any]]


@dataclass
class PreflightStatus:
    schema: str
    duplicate_groups: int
    excess_rows: int
    null_natural_key_rows: int
    index_exists: bool

    @property
    def can_create_index_safely(self) -> bool:
        return self.duplicate_groups == 0


def setup_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    LOGGER.setLevel(level)
    LOGGER.handlers.clear()

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(level)
    handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
    LOGGER.addHandler(handler)


def validate_identifier(identifier: str) -> str:
    if not VALID_IDENTIFIER.match(identifier):
        raise ValueError(
            f"Invalid SQL identifier '{identifier}'. Use letters, numbers, and underscores only."
        )
    return identifier


def qualified_table(schema: str) -> str:
    validated_schema = validate_identifier(schema)
    return f"{validated_schema}.{TABLE_NAME}"


def build_unique_index_sql(schema: str) -> str:
    validated_schema = validate_identifier(schema)
    return (
        f"CREATE UNIQUE INDEX IF NOT EXISTS {UNIQUE_INDEX_NAME}\n"
        f"ON {validated_schema}.{TABLE_NAME} (hltv_match_id, dem_file_s3_key);"
    )


class PostgresConnection:
    def __init__(self, config: Config):
        self.config = config
        self.conn = None

    def __enter__(self):
        self.conn = psycopg2.connect(
            host=self.config.host,
            port=self.config.port,
            database=self.config.database,
            user=self.config.user,
            password=self.config.password,
            cursor_factory=RealDictCursor,
        )
        return self.conn

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.conn:
            self.conn.close()


def _status_rank(status: Optional[str]) -> int:
    normalized = (status or "").strip().lower()
    if normalized == "success":
        return 0
    if normalized == "failed":
        return 1
    if normalized == "pending":
        return 2
    return 3


def _timestamp_score(value: Optional[datetime]) -> int:
    if value is None:
        return 0
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return int(value.timestamp() * 1_000_000)


def _best_timestamp(row: Dict[str, Any]) -> Optional[datetime]:
    timestamps = []
    for field_name in ("demo_parsed_at", "updated_at", "demo_processed_at", "created_at"):
        value = row.get(field_name)
        if isinstance(value, datetime):
            timestamps.append(value)
    if not timestamps:
        return None
    return max(timestamps, key=_timestamp_score)


def choose_keep_row(rows: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    if not rows:
        raise ValueError("rows must not be empty")

    def sort_key(row: Dict[str, Any]) -> Tuple[int, int, int, int]:
        best_ts = _timestamp_score(_best_timestamp(row))
        created_ts = _timestamp_score(row.get("created_at"))
        row_key = int(row.get("demo_processing_key") or -1)
        return (_status_rank(row.get("parser_status")), -best_ts, -created_ts, -row_key)

    return sorted(rows, key=sort_key)[0]


def summarize_duplicate_groups(rows: Sequence[Dict[str, Any]]) -> List[DuplicateGroup]:
    grouped: Dict[Tuple[int, str], List[Dict[str, Any]]] = {}
    for row in rows:
        key = (row["hltv_match_id"], row["dem_file_s3_key"])
        grouped.setdefault(key, []).append(row)

    summaries: List[DuplicateGroup] = []
    for (match_id, demo_key), group_rows in sorted(grouped.items()):
        keep_row = choose_keep_row(group_rows)
        keep_id = keep_row.get("demo_processing_key")
        delete_rows = [
            row
            for row in sorted(group_rows, key=lambda item: int(item.get("demo_processing_key") or -1))
            if row.get("demo_processing_key") != keep_id
        ]
        summaries.append(
            DuplicateGroup(
                hltv_match_id=match_id,
                dem_file_s3_key=demo_key,
                duplicate_count=len(group_rows),
                keep_row=keep_row,
                delete_rows=delete_rows,
            )
        )

    return summaries


def collect_delete_ids(groups: Sequence[DuplicateGroup]) -> List[int]:
    delete_ids: List[int] = []
    for group in groups:
        for row in group.delete_rows:
            key = row.get("demo_processing_key")
            if key is None:
                raise ValueError(
                    "Cannot apply cleanup because at least one duplicate row has no demo_processing_key."
                )
            delete_ids.append(int(key))
    return delete_ids


def build_remediation_sql(
    schema: str,
    delete_ids: Sequence[int],
    include_index_sql: bool,
) -> str:
    statements = ["BEGIN;"]
    table = qualified_table(schema)
    if delete_ids:
        formatted_ids = ", ".join(str(int(value)) for value in sorted(delete_ids))
        statements.append(
            f"DELETE FROM {table}\n"
            f"WHERE demo_processing_key IN ({formatted_ids});"
        )
    if include_index_sql:
        statements.append(build_unique_index_sql(schema))
    statements.append("COMMIT;")
    return "\n\n".join(statements)


def fetch_preflight_status(conn, schema: str) -> PreflightStatus:
    table = qualified_table(schema)
    index_regclass = f"{schema}.{UNIQUE_INDEX_NAME}"

    duplicate_query = f"""
        SELECT
            COUNT(*)::int AS duplicate_groups,
            COALESCE(SUM(group_count - 1), 0)::int AS excess_rows
        FROM (
            SELECT COUNT(*) AS group_count
            FROM {table}
            WHERE hltv_match_id IS NOT NULL
              AND dem_file_s3_key IS NOT NULL
            GROUP BY hltv_match_id, dem_file_s3_key
            HAVING COUNT(*) > 1
        ) duplicate_groups
    """
    null_query = f"""
        SELECT COUNT(*)::int AS null_natural_key_rows
        FROM {table}
        WHERE hltv_match_id IS NULL
           OR dem_file_s3_key IS NULL
    """
    index_query = "SELECT to_regclass(%s) AS index_name"

    with conn.cursor() as cur:
        cur.execute(duplicate_query)
        duplicate_row = cur.fetchone() or {}
        cur.execute(null_query)
        null_row = cur.fetchone() or {}
        cur.execute(index_query, (index_regclass,))
        index_row = cur.fetchone() or {}

    return PreflightStatus(
        schema=schema,
        duplicate_groups=int(duplicate_row.get("duplicate_groups") or 0),
        excess_rows=int(duplicate_row.get("excess_rows") or 0),
        null_natural_key_rows=int(null_row.get("null_natural_key_rows") or 0),
        index_exists=bool(index_row.get("index_name")),
    )


def fetch_duplicate_rows(conn, schema: str) -> List[Dict[str, Any]]:
    table = qualified_table(schema)
    query = f"""
        WITH duplicate_keys AS (
            SELECT
                hltv_match_id,
                dem_file_s3_key,
                COUNT(*)::int AS duplicate_count
            FROM {table}
            WHERE hltv_match_id IS NOT NULL
              AND dem_file_s3_key IS NOT NULL
            GROUP BY hltv_match_id, dem_file_s3_key
            HAVING COUNT(*) > 1
        )
        SELECT
            f.demo_processing_key,
            f.match_key,
            f.hltv_match_id,
            f.dem_file_s3_key,
            f.demo_archive_s3_path,
            f.demo_s3_path,
            f.map_name,
            f.map_number,
            f.processing_status,
            f.parser_status,
            f.demo_processed_at,
            f.demo_parsed_at,
            f.updated_at,
            f.created_at,
            f.demo_processing_error,
            f.demo_parse_error,
            f.parser_output_s3_path,
            d.duplicate_count
        FROM {table} f
        INNER JOIN duplicate_keys d
            ON f.hltv_match_id = d.hltv_match_id
           AND f.dem_file_s3_key = d.dem_file_s3_key
        ORDER BY
            f.hltv_match_id ASC,
            f.dem_file_s3_key ASC,
            f.demo_processing_key ASC
    """

    with conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall() or []

    return list(rows)


def delete_duplicate_rows(conn, schema: str, delete_ids: Sequence[int]) -> int:
    if not delete_ids:
        return 0

    assert_local_bronze_writes_enabled(TABLE_NAME)

    table = qualified_table(schema)
    query = f"""
        DELETE FROM {table}
        WHERE demo_processing_key = ANY(%s)
    """

    with conn.cursor() as cur:
        cur.execute(query, (list(delete_ids),))
        deleted_rows = cur.rowcount or 0
    conn.commit()
    return int(deleted_rows)


def create_unique_index(conn, schema: str) -> None:
    sql = build_unique_index_sql(schema)
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


def _format_datetime(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat(sep=" ", timespec="seconds")
    if value is None:
        return "-"
    return str(value)


def print_preflight(status: PreflightStatus) -> None:
    print("=" * 80)
    print("Preflight")
    print(f"Schema: {status.schema}")
    print(f"Duplicate groups blocking unique index: {status.duplicate_groups}")
    print(f"Excess duplicate rows: {status.excess_rows}")
    print(f"Rows with NULL natural-key fields: {status.null_natural_key_rows}")
    print(f"Unique index exists already: {'yes' if status.index_exists else 'no'}")
    print(
        "Unique index can be created safely now: "
        f"{'yes' if status.can_create_index_safely else 'no'}"
    )
    print("=" * 80)


def print_duplicate_report(groups: Sequence[DuplicateGroup]) -> None:
    if not groups:
        print("No blocking duplicate natural-key groups found.")
        return

    print()
    print(f"Duplicate natural-key groups: {len(groups)}")
    for index, group in enumerate(groups, start=1):
        print()
        print(
            f"[{index}] match_id={group.hltv_match_id} "
            f"dem_file_s3_key={group.dem_file_s3_key} "
            f"count={group.duplicate_count}"
        )
        print(
            f"  keep demo_processing_key={group.keep_row.get('demo_processing_key')} "
            f"parser_status={group.keep_row.get('parser_status')} "
            f"best_ts={_format_datetime(_best_timestamp(group.keep_row))}"
        )
        for row in [group.keep_row, *group.delete_rows]:
            marker = "KEEP" if row == group.keep_row else "DROP"
            print(
                "  "
                f"{marker} key={row.get('demo_processing_key')} "
                f"parser_status={row.get('parser_status')} "
                f"processing_status={row.get('processing_status')} "
                f"demo_parsed_at={_format_datetime(row.get('demo_parsed_at'))} "
                f"updated_at={_format_datetime(row.get('updated_at'))} "
                f"created_at={_format_datetime(row.get('created_at'))} "
                f"parser_output={row.get('parser_output_s3_path') or '-'}"
            )
            errors = []
            if row.get("demo_processing_error"):
                errors.append(f"demo_processing_error={row['demo_processing_error']}")
            if row.get("demo_parse_error"):
                errors.append(f"demo_parse_error={row['demo_parse_error']}")
            if errors:
                print(f"    {' | '.join(errors)}")


def maybe_write_sql_file(sql_text: str, output_path: Optional[str]) -> None:
    if not output_path:
        return
    path = Path(output_path)
    path.write_text(sql_text + "\n", encoding="utf-8")
    print()
    print(f"Wrote remediation SQL to {path}")


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Report and optionally clean duplicate "
            "fact_demo_processing_ops natural keys before creating unique index."
        )
    )
    parser.add_argument(
        "--config",
        help="Optional .env file to load before reading POSTGRES_* settings.",
    )
    parser.add_argument(
        "--schema",
        default=None,
        help=f"PostgreSQL schema (default: env POSTGRES_SCHEMA or {DEFAULT_SCHEMA})",
    )
    parser.add_argument(
        "--apply-delete",
        action="store_true",
        help="Delete duplicate rows chosen for removal. Default is report-only.",
    )
    parser.add_argument(
        "--create-index",
        action="store_true",
        help="Create the natural-key unique index after duplicates are resolved.",
    )
    parser.add_argument(
        "--output-sql",
        help="Optional file path for generated remediation SQL.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    setup_logging(args.verbose)

    if args.config:
        # This script is itself a gated writer
        # (assert_local_bronze_writes_enabled call below) -- its --config
        # loader must enforce the same denylist load_required_env_file
        # applies everywhere else, not a bare load_dotenv() that bypasses it.
        try:
            load_required_env_file(args.config, override=False)
        except MissingEnvFileError as exc:
            print(str(exc), file=sys.stderr)
            return 2

    try:
        config = Config.from_env(schema_override=args.schema)
        validate_identifier(config.schema)
    except Exception as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    LOGGER.info("Connecting to PostgreSQL %s:%s/%s", config.host, config.port, config.database)

    try:
        with PostgresConnection(config) as conn:
            preflight = fetch_preflight_status(conn, config.schema)
            print_preflight(preflight)

            duplicate_rows = fetch_duplicate_rows(conn, config.schema)
            groups = summarize_duplicate_groups(duplicate_rows)
            print_duplicate_report(groups)

            delete_ids = collect_delete_ids(groups) if groups else []
            remediation_sql = build_remediation_sql(
                config.schema,
                delete_ids=delete_ids,
                include_index_sql=True,
            )

            print()
            print("Suggested remediation SQL")
            print("-" * 80)
            print(remediation_sql)
            print("-" * 80)
            maybe_write_sql_file(remediation_sql, args.output_sql)

            if args.apply_delete:
                if not delete_ids:
                    print()
                    print("No duplicate rows selected for deletion.")
                else:
                    print()
                    print(f"Applying duplicate cleanup for {len(delete_ids)} row(s)...")
                    deleted = delete_duplicate_rows(conn, config.schema, delete_ids)
                    print(f"Deleted rows: {deleted}")
                    preflight = fetch_preflight_status(conn, config.schema)
                    print()
                    print_preflight(preflight)
                    if preflight.duplicate_groups != 0:
                        print("Duplicate cleanup did not fully resolve blocking groups.", file=sys.stderr)
                        return 1

            if args.create_index:
                final_preflight = fetch_preflight_status(conn, config.schema)
                if not final_preflight.can_create_index_safely:
                    print(
                        "Refusing to create unique index because duplicate natural-key groups still exist.",
                        file=sys.stderr,
                    )
                    return 1

                create_unique_index(conn, config.schema)
                print()
                print(f"Created or confirmed unique index: {config.schema}.{UNIQUE_INDEX_NAME}")

    except Exception as exc:
        LOGGER.exception("Script failed: %s", exc)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
