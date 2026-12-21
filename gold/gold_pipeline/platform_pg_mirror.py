"""Read the platform database into a dbt Python model through ``cs_platform_common.platform_pg``.

The gold_v2 mirror models (``platform_pg_dim_*``, ``platform_pg_team_rank_asof``) copy reference tables of the
platform database into the dbt DuckDB file so that gold_v2 models and dbt tests, which run in
their own connections, can use them. They attach the database through ``platform_pg``: the five
``PLATFORM_PG_*`` variables are all required with no default, and a failed ``ATTACH`` raises
``PlatformPgConnectionError`` without DuckDB's message (which quotes the connection string,
password included). A hand-built DSN in a SQL pre_hook would put the password in dbt's debug log
and in the error text.

dbt runs the mirror models on parallel threads, each on its own cursor of one DuckDB instance, and an
attached database belongs to the instance. ``ATTACH IF NOT EXISTS`` checks the name and then creates the
database, so two threads attaching at once both pass the check and the second fails with a binder error.
``read_platform_pg`` therefore attaches under a process-wide lock: the first thread attaches, the others find
the database already attached, and the queries run outside the lock.
"""

from __future__ import annotations

import threading
from typing import Any

import pyarrow as pa
from cs_platform_common.platform_pg import PlatformPgSettings, attach_platform_pg

from gold_pipeline.delta_writer import relation_to_arrow

PLATFORM_PG_ALIAS = "platform_pg"

# One lock per process: the dbt threads are threads of one process (see the module docstring).
_ATTACH_LOCK = threading.Lock()


def read_platform_pg(con: Any, sql: str) -> pa.Table:
    """Attach the platform database READ_ONLY as ``platform_pg`` on dbt's connection and run ``sql``.

    Safe to call from several dbt threads at once: the attach is serialised, so it happens once per DuckDB
    instance and later callers reuse it. The connection is dbt's, so it is not closed on a failed ATTACH.
    ``enforce_tls=False``: the host is the Postgres container on the Docker network, outside the sslmode
    rule (``cs_platform_common.platform_pg``).

    Raises:
        PlatformPgSettingsError: a ``PLATFORM_PG_*`` variable is missing or blank (names it, never
            a value).
        PlatformPgConnectionError: the ATTACH failed (names the exception type and the non-secret
            target).
    """
    settings = PlatformPgSettings.from_environment(enforce_tls=False)
    with _ATTACH_LOCK:
        attach_platform_pg(
            con,
            settings,
            alias=PLATFORM_PG_ALIAS,
            read_only=True,
            if_not_exists=True,
            close_on_failure=False,
        )
    return relation_to_arrow(con.sql(sql))
