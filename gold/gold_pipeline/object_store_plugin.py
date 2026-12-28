"""dbt-duckdb plugin that gives a dbt run the lake's object store HTTP settings.

dbt opens its own DuckDB connection, so ``cs_platform_common.lake_access.connect`` is not on the
path. The profile lists this module; dbt-duckdb calls it once per database, after it has loaded
the profile's extensions and before it runs any statement of the project.
"""

from __future__ import annotations

from typing import Any

from cs_platform_common.lake_access import apply_httpfs_settings
from dbt.adapters.duckdb.plugins import BasePlugin


class Plugin(BasePlugin):
    def configure_connection(self, conn: Any) -> None:
        apply_httpfs_settings(conn)
