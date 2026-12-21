"""Schema management collaborator for identity resolution.

Owns the DDL surface: exposes :func:`schema_sql` and applies it via
:meth:`SchemaManager.ensure_schema`.
"""

from __future__ import annotations

from ._common import _CollaboratorBase, _close_if_needed, _cursor, _rollback
from ._sql import IDENTITY_WRITE_LOCK_SQL, schema_sql


class SchemaManager(_CollaboratorBase):
    """Create/refresh the ``identity_resolution`` schema, tables, and views."""

    @staticmethod
    def schema_sql() -> tuple[str, ...]:
        return schema_sql()

    def ensure_schema(self) -> None:
        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                cur.execute(IDENTITY_WRITE_LOCK_SQL)
                for statement in self.schema_sql():
                    cur.execute(statement)
            conn.commit()
        except Exception:
            _rollback(conn)
            raise
        finally:
            _close_if_needed(conn, should_close)
