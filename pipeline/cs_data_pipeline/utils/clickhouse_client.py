"""ClickHouse client utility for HLTV data warehouse."""

import logging
from typing import Any, Dict, List, Optional

import clickhouse_connect
from clickhouse_connect.driver import Client
from dotenv import load_dotenv

from cs_data_pipeline.utils.config import resolve
from cs_data_pipeline.utils.retry import call_with_retry, is_retryable_read_query

load_dotenv()

logger = logging.getLogger(__name__)


def _clickhouse_transient_exceptions():
    """Resolve ClickHouse's transient (connection-level) exception type lazily.

    clickhouse_connect wraps transport/connection failures in
    ``clickhouse_connect.driver.exceptions.OperationalError`` (query/DB errors
    such as bad SQL raise ``DatabaseError`` instead and are intentionally NOT
    treated as transient). We import it at call time -- not at module top -- so
    this module still imports in environments where clickhouse_connect is
    stubbed without its ``.exceptions`` submodule (e.g. offline unit tests). If
    it cannot be resolved we return an empty tuple, which makes ``execute`` run
    exactly once (today's behavior) rather than guessing.
    """
    try:
        from clickhouse_connect.driver.exceptions import OperationalError

        return (OperationalError,)
    except Exception:  # pragma: no cover - defensive: submodule unavailable
        return ()


class ClickHouseClient:
    """Wrapper for ClickHouse operations."""

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
    ):
        """Initialize ClickHouse client.

        Args:
            host: ClickHouse host (default from CLICKHOUSE_HOST env var)
            port: ClickHouse port (default from CLICKHOUSE_PORT env var)
            username: Username (default from CLICKHOUSE_USER env var)
            password: Password (default from CLICKHOUSE_PASSWORD env var)
            database: Database name (default from CLICKHOUSE_DATABASE env var)
        """
        self.host = resolve(host, "CLICKHOUSE_HOST", "localhost")
        self.port = int(resolve(port, "CLICKHOUSE_PORT", "8123"))
        self.username = resolve(username, "CLICKHOUSE_USER", "default")
        self.password = resolve(password, "CLICKHOUSE_PASSWORD", "")
        self.database = resolve(database, "CLICKHOUSE_DATABASE", "hltv_analytics")

        self._client: Optional[Client] = None

    def connect(self) -> Client:
        """Establish connection to ClickHouse."""
        if self._client is None:
            logger.info(
                f"Connecting to ClickHouse at {self.host}:{self.port}, database={self.database}"
            )
            self._client = clickhouse_connect.get_client(
                host=self.host,
                port=self.port,
                username=self.username,
                password=self.password,
                database=self.database,
            )
        return self._client

    def close(self):
        """Close ClickHouse connection."""
        if self._client:
            self._client.close()
            self._client = None
            logger.info("ClickHouse connection closed")

    def execute(self, query: str, parameters: Optional[Dict[str, Any]] = None) -> Any:
        """Execute a query.

        Args:
            query: SQL query to execute
            parameters: Query parameters

        Returns:
            Query result
        """
        client = self.connect()
        try:
            logger.debug(f"Executing query: {query[:200]}...")
            # F7 3.4: ``execute`` runs ARBITRARY SQL, so we may only
            # retry when the query is positively recognized as a READ. Retrying a
            # write (INSERT/CREATE/ALTER/DROP/...) could double-write, so those
            # run exactly once -- identical to today's behavior. The guard errs
            # toward NOT retrying anything ambiguous.
            if is_retryable_read_query(query):
                result = call_with_retry(
                    lambda: client.query(query, parameters=parameters),
                    retry_on=_clickhouse_transient_exceptions(),
                    description="clickhouse read execute",
                )
            else:
                result = client.query(query, parameters=parameters)
            return result
        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            raise

    def insert(
        self,
        table: str,
        data: List[Dict[str, Any]],
        column_names: Optional[List[str]] = None,
    ) -> int:
        """Insert data into a table.

        Args:
            table: Table name
            data: List of dictionaries containing row data
            column_names: Optional list of column names (inferred from data if not provided)

        Returns:
            Number of rows inserted
        """
        if not data:
            logger.warning(f"No data to insert into {table}")
            return 0

        client = self.connect()

        # Infer column names from first row if not provided
        if column_names is None:
            column_names = list(data[0].keys())

        # Convert list of dicts to list of tuples
        rows = [[row.get(col) for col in column_names] for row in data]

        try:
            logger.info(f"Inserting {len(rows)} rows into {table}")
            client.insert(table, rows, column_names=column_names)
            logger.info(f"Successfully inserted {len(rows)} rows into {table}")
            return len(rows)
        except Exception as e:
            logger.error(f"Insert failed for table {table}: {e}")
            raise

    def query_df(self, query: str, parameters: Optional[Dict[str, Any]] = None):
        """Execute query and return result as pandas DataFrame.

        Args:
            query: SQL query
            parameters: Query parameters

        Returns:
            pandas DataFrame with query results
        """
        client = self.connect()
        try:
            result = client.query_df(query, parameters=parameters)
            return result
        except Exception as e:
            logger.error(f"Query failed: {e}")
            raise

    def query_dict(self, query: str, parameters: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Execute query and return results as list of dictionaries.

        Args:
            query: SQL query
            parameters: Query parameters

        Returns:
            List of dictionaries (one per row)
        """
        result = self.execute(query, parameters)
        if not result or not result.result_rows:
            return []

        # Convert to list of dicts
        columns = result.column_names
        return [dict(zip(columns, row)) for row in result.result_rows]

    def table_exists(self, table: str) -> bool:
        """Check if a table exists.

        Args:
            table: Table name

        Returns:
            True if table exists, False otherwise
        """
        query = f"""
            SELECT count() as cnt
            FROM system.tables
            WHERE database = '{self.database}'
              AND name = '{table}'
        """
        result = self.execute(query)
        return result.result_rows[0][0] > 0

    def __enter__(self):
        """Context manager entry."""
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
