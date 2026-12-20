"""DuckDB data-access layer for the player_strength_rating pipeline.

Replaces the Trino SQLAlchemy backend (main.gold.* via Hive Metastore) with
DuckDB reading Delta tables directly from OVH Object Storage using httpfs + delta extensions,
and attaching the platform database (PostgreSQL, ``cs_platform``) for the as-of ranking join.

No Trino connection is made; this module runs entirely on the host.

Connection recipe
-----------------
1. INSTALL/LOAD: httpfs, delta, postgres
2. Create the shared OVH S3 secret
3. CREATE VIEWs aliasing each gold table to delta_scan('s3://...')
4. ATTACH the platform database (alias platform_pg) for fact_team_rankings
5. gold_rejected_maps (Trino VIRTUAL VIEW over silver) is satisfied via a thin
   read of the SSOT silver Delta table silver/dq_rejected_maps.

Dialect changes vs Trino SQL
------------------------------
- `asof` is a DuckDB reserved keyword -> renamed to `rank_asof`,
  `player_team_rank_asof_raw`, `opponent_team_rank_asof_raw` etc.
- Table references:
    main.gold.<table>           -> VIEW <table> (delta_scan s3://...)
    main.logs.gold_rejected_maps -> CTE reading silver/dq_rejected_maps (SSOT)
    platform_pg.hltv_metadata_bronze.* resolves through the ATTACH alias as written
- All Trino SQL expression syntax (CASE, CAST, COALESCE, GREATEST, ROW_NUMBER)
  is standard SQL and works unchanged in DuckDB.
- Trino `DATE 'YYYY-MM-DD'` literal syntax is compatible with DuckDB.
- CAST to DOUBLE / VARCHAR / INTEGER / BIGINT — identical in both engines.

rejected_maps SSOT
------------------
The silver.dq_rejected_maps Delta table (silver/dq_rejected_maps,
partitioned by match_date) is the single source of truth for map quarantine —
computed once by the silver layer (gold_layer Spec A)
and proven byte-equal to the canonical 15-leg re-derivation (397 maps,
2026-01-24..2026-05-06).  build_rejected_maps_cte() reads it directly instead
of re-deriving from the 11 source columns across 8 silver event tables.

Lake paths use the configured OVH bucket and the gold path registry when available.
"""
from __future__ import annotations

import os
import sys
import warnings  # used for deprecation warning when registry fallback is active
from dataclasses import dataclass, field

import duckdb
from cs_platform_common.lake_access import LakeSettings, connect as lake_connect, sql_string_literal
from cs_platform_common.platform_pg import PlatformPgSettings, attach_platform_pg
import pandas as pd


# ── Lake path registry (single source of truth) ───────────────────────────────
# Try to import the registry from the gold_layer repo.  The caller must set
# GOLD_LAYER_REPO to the gold_layer checkout root so Python can find
# gold_pipeline/lake_paths.py.
_GOLD_LAYER_REPO = os.getenv("GOLD_LAYER_REPO", "")
_registry_imported = False

if _GOLD_LAYER_REPO and _GOLD_LAYER_REPO not in sys.path:
    sys.path.insert(0, _GOLD_LAYER_REPO)

try:
    from gold_pipeline.lake_paths import LakePathRegistry as _LakePathRegistry  # type: ignore[import]
    _registry_imported = True
except ImportError:
    _LakePathRegistry = None  # type: ignore[assignment,misc]
    if _GOLD_LAYER_REPO:
        # GOLD_LAYER_REPO was set but the import still failed — likely a wrong path.
        warnings.warn(
            f"GOLD_LAYER_REPO={_GOLD_LAYER_REPO!r} is set but gold_pipeline.lake_paths "
            "could not be imported; falling back to built-in path stub.  "
            "Verify the path points to the gold_layer repo root.",
            stacklevel=2,
        )

# ── Lake paths ───────────────────────────────────────────────────────
GOLD_PREFIX = "warehouse/gold"

PLATFORM_PG_ALIAS = "platform_pg"

# ── Gold table names needed by the observation query ─────────────────────────
# Authoritative list: gold_pipeline.lake_paths._GOLD_TABLES.
# This tuple is the subset actually consumed by the rating pipeline.
GOLD_TABLES = (
    "gold_match_player_summary",
    "gold_player_round_stats",
    "gold_team_round_stats",
    "gold_trades",
    "gold_utility_impact",
    "gold_clutch_events",
    "gold_weapon_usage",
)


@dataclass
class DuckDBAccessConfig:
    lake_settings: LakeSettings | None = field(default=None, repr=False)
    gold_prefix: str = GOLD_PREFIX
    platform_pg: PlatformPgSettings | None = None  # None: read the PLATFORM_PG_* variables on first use, no defaults
    threads: int = 4
    memory_limit: str = "6GB"

    def _lake_settings(self) -> LakeSettings:
        if self.lake_settings is None:
            self.lake_settings = LakeSettings.from_environment()
        return self.lake_settings

    def platform_pg_settings(self) -> PlatformPgSettings:
        """Return the platform database settings, reading the ``PLATFORM_PG_*`` variables once when none were given.

        Raises:
            PlatformPgSettingsError: naming each missing or malformed variable.
        """
        if self.platform_pg is None:
            self.platform_pg = PlatformPgSettings.from_environment()
        return self.platform_pg

    def _registry(self):
        """Return a LakePathRegistry configured from this config's bucket/prefix.

        Uses the imported registry class when available; falls back to a simple
        in-process stub that behaves identically for path construction.
        """
        if _registry_imported and _LakePathRegistry is not None:
            return _LakePathRegistry(
                bucket=self._lake_settings().bucket,
                silver_prefix="silver",
                gold_prefix=self.gold_prefix,
            )
        # Fallback stub (avoids hard dependency on gold_layer repo being on path)
        return _RegistryStub(
            bucket=self._lake_settings().bucket,
            silver_prefix="silver",
            gold_prefix=self.gold_prefix,
        )


class _RegistryStub:
    """Minimal path-registry substitute used when gold_pipeline is not importable."""

    def __init__(self, *, bucket: str, silver_prefix: str, gold_prefix: str) -> None:
        self._bucket = bucket
        self._silver_prefix = silver_prefix
        self._gold_prefix = gold_prefix

    def silver_path(self, table_name: str) -> str:
        return f"s3://{self._bucket}/{self._silver_prefix}/{table_name}"

    def gold_path(self, table_name: str) -> str:
        return f"s3://{self._bucket}/{self._gold_prefix}/{table_name}"


def _gold_s3_path(config: DuckDBAccessConfig, table_name: str) -> str:
    """Return the DuckDB s3:// path for a gold table.

    Delegates to the registry so the path is always consistent with
    gold_pipeline/lake_paths.py — the single source of truth.
    """
    return config._registry().gold_path(table_name)


def connect(config: DuckDBAccessConfig | None = None) -> duckdb.DuckDBPyConnection:
    """Return a configured DuckDB connection with the OVH lake + platform database ready.

    After this call the connection has:
    - httpfs, delta, postgres extensions loaded
    - An OVH S3 secret (path-style, TLS)
    - VIEWs for every GOLD_TABLES entry aliasing delta_scan(s3://...)
    - platform_pg ATTACH for the platform database's ranking tables

    The rejected_maps CTE is NOT a view; callers embed it inline (see
    build_rejected_maps_cte() below).
    """
    cfg = config or DuckDBAccessConfig()
    platform_pg = cfg.platform_pg_settings()  # fail closed on a missing PLATFORM_PG_* variable before any network access
    con = lake_connect(
        cfg._lake_settings(), extensions=("delta", "postgres"),
        threads=cfg.threads, memory_limit=cfg.memory_limit,
    )

    for table_name in GOLD_TABLES:
        path = _gold_s3_path(cfg, table_name)
        con.execute(f"""
CREATE OR REPLACE VIEW {table_name} AS
SELECT * FROM delta_scan({sql_string_literal(path)})
""")

    # ── platform_pg ATTACH ─────────────────────────────────────────────────────────
    # attach_platform_pg fails with a PlatformPgConnectionError that omits DuckDB's message (it quotes the
    # DSN, password included) and closes the connection. TLS: sslmode=disable only for a
    # loopback PLATFORM_PG_HOST (the SSH forward), sslmode=require for any other host.
    attach_platform_pg(con, platform_pg, alias=PLATFORM_PG_ALIAS)

    return con


def build_rejected_maps_cte(
    window_start: str,
    window_end: str,
    *,
    config: DuckDBAccessConfig | None = None,
) -> str:
    """Return a SQL fragment (CTE body, no WITH keyword) for rejected_maps.

    Reads the SSOT silver Delta table silver/dq_rejected_maps (computed once by
    the silver layer, gold_layer Spec A) instead of re-deriving the set
    from the 11 source columns across 8 silver event tables.

    The returned CTE exposes the same contract as before:
      - CTE name: rejected_maps
      - Columns: DISTINCT (match_id BIGINT, map_partition BIGINT)
      - Scoped to the given window_start..window_end inclusive (match_date partition filter)
      - Includes maps with any non-null rejection reason.

    The silver path is resolved via the existing registry (cfg._registry().silver_path),
    consistent with all other silver path usage in this module.
    """
    cfg = config or DuckDBAccessConfig()
    silver_dq = cfg._registry().silver_path("dq_rejected_maps")

    return f"""
rejected_maps AS (
    -- Reads the SSOT silver/dq_rejected_maps Delta table (gold_layer Spec A).
    -- Proven byte-equal to the former 15-leg re-derivation (397 maps, 2026-01-24..2026-05-06).
    SELECT DISTINCT match_id, map_partition
    FROM delta_scan({sql_string_literal(silver_dq)})
    WHERE rejection_reason IS NOT NULL
      AND match_date BETWEEN DATE '{window_start}' AND DATE '{window_end}'
)"""


def fetch_metric_observations(
    con: duckdb.DuckDBPyConnection,
    observations_sql: str,
    *,
    window_start: str | None = None,
    window_end: str | None = None,
    config: DuckDBAccessConfig | None = None,
) -> pd.DataFrame:
    """Execute the metric-observation SQL and return a DataFrame.

    observations_sql is the text from player_strength_metric_observations.sql
    but stripped of its outer CREATE OR REPLACE VIEW wrapper so it can be used
    as a SELECT.

    The gold table names in the SQL (e.g. main.gold.gold_match_player_summary)
    must have already been aliased as VIEWs on `con` (done by connect()).
    The platform database ranking reference (platform_pg.hltv_metadata_bronze.*) is resolved via
    the ATTACH done in connect().

    DuckDB dialect changes already applied to the SQL file:
      - 'asof' CTE renamed to 'rank_asof' (reserved word in DuckDB)
      - main.gold.* -> bare table name (VIEW alias)
      - main.logs.gold_rejected_maps -> rejected_maps CTE (inline)

    If window_start/window_end are provided, prepend the rejected_maps CTE
    scoped to that window; otherwise it's a no-op empty CTE.
    """
    if window_start and window_end:
        rejected_maps_cte = build_rejected_maps_cte(window_start, window_end, config=config)
        # Inject rejected_maps CTE at the front of the WITH block
        # The observations_sql starts with: WITH rejected_maps AS ( ...
        # We replace the first CTE definition with our DuckDB version
        sql = _inject_rejected_maps_cte(observations_sql, rejected_maps_cte)
    else:
        sql = observations_sql

    # Strip outer CREATE OR REPLACE VIEW wrapper if present
    sql = _strip_view_wrapper(sql)

    return con.execute(sql).df()


def _strip_view_wrapper(sql: str) -> str:
    """Remove CREATE OR REPLACE VIEW ... AS prefix if present."""
    stripped = sql.strip()
    # Pattern: CREATE OR REPLACE VIEW <name> AS\nWITH ...
    import re
    m = re.match(
        r"^\s*CREATE\s+OR\s+REPLACE\s+VIEW\s+\S+\s+AS\s*\n",
        stripped,
        re.IGNORECASE,
    )
    if m:
        return stripped[m.end():]
    return stripped


def _inject_rejected_maps_cte(observations_sql: str, rejected_maps_cte: str) -> str:
    """Replace the first CTE (rejected_maps) in observations_sql with the DuckDB version.

    The observations SQL body starts with (after stripping the CREATE VIEW wrapper):
        WITH rejected_maps AS (
            SELECT DISTINCT rm.match_id, rm.map_partition
            FROM main.logs.gold_rejected_maps AS rm
        ),
        match_player_summary AS (
            ...

    Strategy: find the closing '),\\nmatch_player_summary' boundary and replace
    everything from 'WITH' up to (but not including) 'match_player_summary'.
    """
    stripped = _strip_view_wrapper(observations_sql)

    import re
    # The rejected_maps CTE ends with '),\n' immediately before match_player_summary.
    # Pattern: starts with 'WITH rejected_maps AS (' ... ends at '),\nmatch_player_summary'
    boundary_pattern = re.compile(
        r"(WITH\s+rejected_maps\s+AS\s*\(.*?\),\s*\n)(match_player_summary\s+AS\s*\()",
        re.IGNORECASE | re.DOTALL,
    )
    m = boundary_pattern.search(stripped)
    if not m:
        # fallback: try to find the boundary any way
        idx = stripped.find("match_player_summary AS (")
        if idx == -1:
            return stripped
        # Cut from start to just before match_player_summary
        return f"WITH\n{rejected_maps_cte},\n{stripped[idx:]}"

    # Replace the entire rejected_maps CTE (WITH ... ),\n) with our version
    rest_start = m.start(2)  # position of 'match_player_summary AS ('
    return f"WITH\n{rejected_maps_cte},\n{stripped[rest_start:]}"
