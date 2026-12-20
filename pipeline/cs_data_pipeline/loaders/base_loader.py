"""Database client protocol shared by loader implementations and their test doubles.

Note: the concrete ``BaseLoader`` ABC and its databricks/hltv subclasses were
removed as dead code; live pipelines use the ``*_tasks_postgres``
task modules instead. ``DatabaseClient`` is kept because it is still the spec
target for test doubles (``mock_db_client_spec`` in
``pipeline/tests/fixtures/databricks_mock.py``).
"""

from typing import Protocol, List, Dict, Any, Optional


class DatabaseClient(Protocol):
    """Protocol for database clients (ClickHouse, Databricks).

    Any client implementing this protocol can be used with loaders.
    """

    def execute(self, query: str, parameters: Optional[Dict[str, Any]] = None) -> Any:
        """Execute a SQL query."""
        ...

    def query_dict(
        self, query: str, parameters: Optional[Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """Execute query and return results as list of dictionaries."""
        ...

    def insert(
        self,
        table: str,
        data: List[Dict[str, Any]],
        column_names: Optional[List[str]] = None,
    ) -> int:
        """Insert data into a table."""
        ...
