"""
PostgreSQL Helper Module using Airflow PostgresHook.

Provides utility functions for PostgreSQL operations in the HLTV metadata pipeline.
Uses Airflow's native PostgresHook for connection management.
"""

import logging
from typing import Optional, List, Dict, Any

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

logger = logging.getLogger(__name__)

# Default connection ID (can be overridden via environment variable)
DEFAULT_POSTGRES_CONN_ID = "platform_pg"


def get_postgres_hook(conn_id: str = DEFAULT_POSTGRES_CONN_ID) -> PostgresHook:
    """
    Get PostgresHook instance.

    Args:
        conn_id: Airflow connection ID for PostgreSQL

    Returns:
        PostgresHook: Configured hook instance
    """
    return PostgresHook(postgres_conn_id=conn_id)


def execute_batch_insert(
    hook: PostgresHook,
    table_name: str,
    columns: List[str],
    records: List[tuple],
    page_size: int = 100,
    on_conflict: Optional[str] = None,
) -> int:
    """
    Execute batch insert using execute_values for performance.

    Args:
        hook: PostgresHook instance
        table_name: Target table name (with schema, e.g., 'hltv_metadata_bronze.dim_teams')
        columns: List of column names
        records: List of tuples (one per row)
        page_size: Batch size for execute_values (default 100)
        on_conflict: Optional ON CONFLICT clause

    Returns:
        int: Number of rows affected

    Example:
        hook = get_postgres_hook()
        execute_batch_insert(
            hook,
            "hltv_metadata_bronze.dim_teams",
            ["hltv_team_id", "team_name", "created_at"],
            [(123, "FaZe", "2025-01-01"), (456, "Navi", "2025-01-01")],
            on_conflict="(hltv_team_id) DO UPDATE SET team_name = EXCLUDED.team_name"
        )
    """
    if not records:
        logger.warning(f"No records to insert into {table_name}")
        return 0

    columns_str = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))

    query = f"INSERT INTO {table_name} ({columns_str}) VALUES %s"

    if on_conflict:
        query += f" ON CONFLICT {on_conflict}"

    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        execute_values(
            cursor,
            query,
            records,
            template=f"({placeholders})",
            page_size=page_size,
        )
        affected_rows = cursor.rowcount
        conn.commit()

        logger.info(f"Batch inserted {affected_rows} rows into {table_name}")
        return affected_rows

    except Exception as e:
        conn.rollback()
        logger.error(f"Batch insert failed for {table_name}: {e}")
        raise

    finally:
        cursor.close()
        conn.close()


def execute_batch_insert_returning(
    hook: PostgresHook,
    table_name: str,
    columns: List[str],
    records: List[tuple],
    returning_columns: List[str],
    page_size: int = 100,
    on_conflict: Optional[str] = None,
) -> List[tuple]:
    """
    Execute batch insert with RETURNING clause.

    Args:
        hook: PostgresHook instance
        table_name: Target table name (with schema)
        columns: List of column names to insert
        records: List of tuples (one per row)
        returning_columns: List of columns to return
        page_size: Batch size (default 100)
        on_conflict: Optional ON CONFLICT clause

    Returns:
        List[tuple]: Returned rows

    Example:
        results = execute_batch_insert_returning(
            hook,
            "hltv_metadata_bronze.dim_teams",
            ["hltv_team_id", "team_name"],
            [(123, "FaZe"), (456, "Navi")],
            ["hltv_team_id", "team_key"],
            on_conflict="(hltv_team_id) DO UPDATE SET team_name = EXCLUDED.team_name"
        )
        # results = [(123, 1), (456, 2)]
    """
    if not records:
        logger.warning(f"No records to insert into {table_name}")
        return []

    columns_str = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    returning_str = ", ".join(returning_columns)

    query = f"INSERT INTO {table_name} ({columns_str}) VALUES %s"

    if on_conflict:
        query += f" ON CONFLICT {on_conflict}"

    query += f" RETURNING {returning_str}"

    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        execute_values(
            cursor,
            query,
            records,
            template=f"({placeholders})",
            page_size=page_size,
            fetch=True,  # Enable RETURNING
        )

        returned_rows = cursor.fetchall()
        conn.commit()

        logger.info(f"Batch inserted {len(returned_rows)} rows into {table_name} with RETURNING")
        return returned_rows

    except Exception as e:
        conn.rollback()
        logger.error(f"Batch insert with RETURNING failed for {table_name}: {e}")
        raise

    finally:
        cursor.close()
        conn.close()


def test_postgres_connection(conn_id: str = DEFAULT_POSTGRES_CONN_ID) -> bool:
    """
    Test PostgreSQL connection.

    Args:
        conn_id: Airflow connection ID

    Returns:
        bool: True if connection successful
    """
    try:
        hook = get_postgres_hook(conn_id)
        result = hook.get_first("SELECT 1 as test")

        if result and result[0] == 1:
            logger.info(f"PostgreSQL connection test SUCCESS (conn_id={conn_id})")
            return True
        else:
            logger.error("PostgreSQL connection test FAILED: unexpected result")
            return False

    except Exception as e:
        logger.error(f"PostgreSQL connection test FAILED: {e}")
        return False


def sync_serial_sequence(
    hook: PostgresHook,
    table_name: str,
    pk_column: str,
) -> None:
    """
    Ensure a SERIAL/BIGSERIAL sequence is aligned with existing table data.

    This prevents duplicate key failures when sequence value falls behind MAX(pk).
    """
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("SELECT pg_get_serial_sequence(%s, %s)", (table_name, pk_column))
        result = cursor.fetchone()
        sequence_name = result[0] if result else None

        if not sequence_name:
            logger.warning(
                "No serial sequence found for %s.%s; skipping sequence sync",
                table_name,
                pk_column,
            )
            return

        cursor.execute(f"SELECT COALESCE(MAX({pk_column}), 0) FROM {table_name}")
        max_pk = cursor.fetchone()[0] or 0

        # is_called=false means the very next nextval() returns this exact value.
        next_value = max_pk + 1
        cursor.execute("SELECT setval(%s, %s, false)", (sequence_name, next_value))
        conn.commit()

        logger.info(
            "Synchronized sequence %s for %s.%s to next value %s",
            sequence_name,
            table_name,
            pk_column,
            next_value,
        )

    except Exception as e:
        conn.rollback()
        logger.error(
            "Failed to synchronize sequence for %s.%s: %s",
            table_name,
            pk_column,
            e,
        )
        raise

    finally:
        cursor.close()
        conn.close()
