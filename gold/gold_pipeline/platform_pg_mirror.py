"""Read the platform database into a dbt Python model through ``cs_platform_common.platform_pg``.

The gold_v2 mirror models (``platform_pg_dim_*``, ``platform_pg_team_rank_asof``) copy reference tables of the
platform database into the dbt DuckDB file so that gold_v2 models and dbt tests, which run in
their own connections, can use them. They attach the database through ``platform_pg``: the five
``PLATFORM_PG_*`` variables are all required with no default, and a failed ``ATTACH`` raises
``PlatformPgConnectionError`` without DuckDB's message (which quotes the connection string,
password included). A hand-built DSN in a SQL pre_hook would put the password in dbt's debug log
and in the error text.
"""

from __future__ import annotations

from typing import Any

import pyarrow as pa
from cs_platform_common.platform_pg import PlatformPgSettings, attach_platform_pg

from gold_pipeline.delta_writer import relation_to_arrow

PLATFORM_PG_ALIAS = "platform_pg"


def read_platform_pg(con: Any, sql: str) -> pa.Table:
    """Attach the platform database READ_ONLY as ``platform_pg`` on dbt's connection and run ``sql``.

    The connection is dbt's, so it is not closed on a failed ATTACH. ``enforce_tls=False``: the
    host is the Postgres container on the Docker network, outside the sslmode rule (``cs_platform_common.platform_pg``).

    Raises:
        PlatformPgSettingsError: a ``PLATFORM_PG_*`` variable is missing or blank (names it, never
            a value).
        PlatformPgConnectionError: the ATTACH failed (names the exception type and the non-secret
            target).
    """
    settings = PlatformPgSettings.from_environment(enforce_tls=False)
    attach_platform_pg(
        con,
        settings,
        alias=PLATFORM_PG_ALIAS,
        read_only=True,
        if_not_exists=True,
        close_on_failure=False,
    )
    return relation_to_arrow(con.sql(sql))
