"""DuckDB loader for the player_second_half_kills_v1 training dataset.

Reads the gold + silver Delta tables from OVH Object Storage through a DuckDB connection
(lake settings come from the ``OVH_S3_*`` contract via ``cs_platform_common.lake_access``).
This module runs entirely on the host.

Connection recipe
-----------------
1. INSTALL/LOAD httpfs, delta, postgres
2. Create the shared OVH S3 secret
3. CREATE VIEWs aliasing each gold + silver table via delta_scan(s3://...)
4. Execute the training dataset SQL re-expressed for DuckDB dialect

Table and dialect mapping (the dataset SQL was ported from the retired Trino views)
-----------------------------------------------------------------------------------
- main.gold.<table>            -> VIEW <table> (delta_scan s3://...)
- main.silver.<table>          -> VIEW <table> (delta_scan s3://...)
- hltv_ml.v_player_second_half_kills_gold_base -> gold_base CTE (inlined)
- hltv_ml.player_second_half_kills_contact_history_rollups -> inlined as CTEs
- hltv_ml.v_player_second_half_kills_contact_features -> inlined as CTEs
- hltv_ml.v_player_second_half_kills_rolling_priors -> inlined as CTEs
- REGEXP_LIKE(expr, pat) -> regexp_matches(expr, pat)
- All other SQL (CASE, CAST, COALESCE, GREATEST, ROW_NUMBER, GROUPING SETS)
  is standard SQL and works unchanged in DuckDB.

Public interface
----------------
  - PlayerSecondHalfKillsDuckDBConfig (dataclass)
  - resolve_player_second_half_kills_duckdb_config()
  - load_player_second_half_kills_training_frame_duckdb()
  - expected_training_dataset_columns()
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

import duckdb
import pandas as pd

from cs_platform_common.lake_access import (LakeSettings, LakeEndpointUnreachableError,
    connect as lake_connect, scan_path, sql_string_literal)

from env_bootstrap import load_project_env
from feature_contract import load_top_level_select_output_columns

load_project_env()

TARGET_NAME = "player_second_half_kills_v1"
DEFAULT_DATASET_CONTRACT_VERSION = "player_second_half_kills_v1.0"
STABLE_SORT_COLUMNS = ["match_datetime", "match_id", "map_partition", "player_steam_id"]
SQL_CONTRACT_PATH = (
    Path(__file__).resolve().parent
    / "player_performance_features"
    / "player_second_half_kills_training_dataset.sql"
)

# ── Lake paths ───────────────────────────────────────────────────────
GOLD_PREFIX = "warehouse/gold"
SILVER_PREFIX = "silver"

# Gold tables required by the training dataset
GOLD_TABLES = (
    "gold_player_round_stats",
    "gold_team_round_stats",
    "gold_weapon_usage",
    "gold_utility_impact",
)

# Silver tables required for contact_history_rollups
SILVER_TABLES = (
    "kill_events",
    "damage_events",
)

ENV_PREFIX_DUCKDB = "MAP_MODEL_PLAYER_SECOND_HALF_KILLS_DUCKDB"
DEFAULT_MIN_ROW_COUNT = 1

# ── Bounded S3 reachability preflight ────────────────────────────────
# Delta scans need a TCP preflight; httpfs timeouts do not bound their retries.
DEFAULT_S3_PREFLIGHT_TIMEOUT_SECONDS = 5.0
DEFAULT_S3_PREFLIGHT_ENABLED = True


@dataclass
class PlayerSecondHalfKillsDuckDBConfig:
    lake_settings: LakeSettings | None = field(default=None, repr=False)
    gold_prefix: str = GOLD_PREFIX
    silver_prefix: str = SILVER_PREFIX
    threads: int = 4
    memory_limit: str = "6GB"
    min_row_count: int = DEFAULT_MIN_ROW_COUNT
    limit: int | None = None
    order_by: str = "stable"
    cache_path: str | None = None
    # Bounded fail-fast preflight against the lake endpoint; see comment above
    # DEFAULT_S3_PREFLIGHT_TIMEOUT_SECONDS for why this (not httpfs settings)
    # is what actually bounds an unreachable-endpoint hang.
    s3_preflight_timeout_seconds: float = field(default_factory=lambda: DEFAULT_S3_PREFLIGHT_TIMEOUT_SECONDS)
    s3_preflight_enabled: bool = field(default_factory=lambda: DEFAULT_S3_PREFLIGHT_ENABLED)


class DuckDBTrainingDataLoaderError(RuntimeError):
    """Typed loader error for the DuckDB path."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def expected_training_dataset_columns() -> list[str]:
    """Return the contract columns from the final SQL dataset definition."""

    return load_top_level_select_output_columns(
        SQL_CONTRACT_PATH,
        from_marker="FROM filtered_contract_rows",
    )


def _non_empty(value: Any) -> str | None:
    if value is None:
        return None
    stripped = str(value).strip()
    return stripped or None


def _validate_view_columns(actual_columns: Sequence[str], expected_columns: Sequence[str]) -> None:
    actual_set = set(actual_columns)
    missing = [col for col in expected_columns if col not in actual_set]
    if missing:
        raise DuckDBTrainingDataLoaderError(
            "schema_mismatch",
            "Training dataset is missing required player_second_half_kills_v1 columns: "
            f"{missing}",
        )


def _write_cache(df: pd.DataFrame, cache_path: str) -> Path:
    path = Path(cache_path).expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        df.to_parquet(path, index=False)
    elif suffix == ".csv":
        df.to_csv(path, index=False)
    elif suffix in {".pkl", ".pickle"}:
        df.to_pickle(path)
    else:
        raise ValueError(
            "Unsupported training cache extension. Use .parquet, .csv, .pkl, or .pickle."
        )
    return path.resolve()


def _sort_and_validate_training_frame(
    df: pd.DataFrame,
    *,
    expected_columns: Sequence[str],
    min_row_count: int,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    _validate_view_columns(df.columns.tolist(), expected_columns)
    if df.empty:
        raise DuckDBTrainingDataLoaderError(
            "empty_result",
            "Training dataset returned no usable player_second_half_kills_v1 rows.",
        )
    if len(df) < int(min_row_count):
        raise DuckDBTrainingDataLoaderError(
            "insufficient_rows",
            "Training dataset does not have enough usable "
            f"player_second_half_kills_v1 rows: observed={len(df)}, "
            f"required={min_row_count}.",
        )
    if "target_name" in df.columns and not (df["target_name"] == TARGET_NAME).all():
        raise DuckDBTrainingDataLoaderError(
            "target_mismatch",
            "Training dataset returned rows outside target_name=player_second_half_kills_v1.",
        )
    if "dataset_contract_version" in df.columns:
        versions = set(str(v) for v in df["dataset_contract_version"].dropna().unique())
        if versions != {DEFAULT_DATASET_CONTRACT_VERSION}:
            raise DuckDBTrainingDataLoaderError(
                "contract_version_mismatch",
                "Training dataset returned unexpected dataset_contract_version values: "
                f"{sorted(versions)}.",
            )

    out = df.copy()
    out["match_datetime"] = pd.to_datetime(out["match_datetime"], errors="coerce", utc=False)
    if out["match_datetime"].isna().any():
        raise DuckDBTrainingDataLoaderError(
            "invalid_match_datetime",
            "Training dataset includes rows with null or unparseable match_datetime.",
        )
    duplicate_grain_count = int(
        out.duplicated(subset=["match_id", "map_partition", "player_steam_id"], keep=False).sum()
    )
    if duplicate_grain_count:
        raise DuckDBTrainingDataLoaderError(
            "duplicate_final_grain",
            "Training dataset contains duplicate rows at match_id + map_partition + "
            f"player_steam_id grain: duplicate_row_count={duplicate_grain_count}.",
        )
    if "future_round_count" in out.columns:
        future_rounds = pd.to_numeric(out["future_round_count"], errors="coerce")
        future_round_profile = (
            out.assign(_future_round_count=future_rounds)
            .groupby(["match_id", "map_partition"], dropna=False)["_future_round_count"]
            .agg(["min", "max"])
        )
        unstable_map_count = int((future_round_profile["min"] != future_round_profile["max"]).sum())
        if unstable_map_count:
            raise DuckDBTrainingDataLoaderError(
                "unstable_map_future_round_count",
                "Training dataset returned map groups where map-level future_round_count "
                "disagrees across player rows: "
                f"unstable_map_count={unstable_map_count}.",
            )
    out = out.sort_values(STABLE_SORT_COLUMNS).reset_index(drop=True)
    return out, {
        "row_count": int(len(out)),
        "duplicate_final_grain_count": duplicate_grain_count,
        "required_column_count": int(len(expected_columns)),
        "required_columns_validated": True,
        "sort_key": list(STABLE_SORT_COLUMNS),
    }


def _connect(cfg: PlayerSecondHalfKillsDuckDBConfig) -> duckdb.DuckDBPyConnection:
    """Build the lake connection and register training views."""
    settings = cfg.lake_settings or LakeSettings.from_environment()
    try:
        con = lake_connect(
            settings, extensions=("delta",), threads=cfg.threads,
            memory_limit=cfg.memory_limit,
            preflight_timeout_seconds=(cfg.s3_preflight_timeout_seconds if cfg.s3_preflight_enabled else None),
        )
    except LakeEndpointUnreachableError as exc:
        raise DuckDBTrainingDataLoaderError("s3_endpoint_unreachable", str(exc)) from exc

    for table_name in GOLD_TABLES:
        path = scan_path(settings, f"{cfg.gold_prefix}/{table_name}")
        con.execute(f"""
CREATE OR REPLACE VIEW {table_name} AS
SELECT * FROM delta_scan({sql_string_literal(path)})
""")

    for table_name in SILVER_TABLES:
        path = scan_path(settings, f"{cfg.silver_prefix}/{table_name}")
        con.execute(f"""
CREATE OR REPLACE VIEW {table_name} AS
SELECT * FROM delta_scan({sql_string_literal(path)})
""")

    return con


def _build_training_dataset_sql(cfg: PlayerSecondHalfKillsDuckDBConfig) -> str:
    """Build the full training dataset SQL re-expressed for DuckDB dialect.

    Inlines the three Trino VIEWs and the contact_history_rollups materialized table:
    - v_player_second_half_kills_gold_base
    - player_second_half_kills_contact_history_rollups (materialized cache, inlined)
    - v_player_second_half_kills_contact_features
    - v_player_second_half_kills_rolling_priors
    - v_player_second_half_kills_training_dataset (final)

    Table reference changes:
    - main.gold.gold_player_round_stats -> gold_player_round_stats (VIEW)
    - main.gold.gold_team_round_stats   -> gold_team_round_stats   (VIEW)
    - main.gold.gold_weapon_usage       -> gold_weapon_usage       (VIEW)
    - main.gold.gold_utility_impact     -> gold_utility_impact     (VIEW)
    - main.silver.kill_events           -> kill_events             (VIEW)
    - main.silver.damage_events         -> damage_events           (VIEW)

    Dialect changes:
    - REGEXP_LIKE(expr, pat) -> regexp_matches(expr, pat)
    """
    limit_clause = "" if cfg.limit is None else f"\nLIMIT {int(cfg.limit)}"
    order_clause = (
        "\nORDER BY match_datetime, match_id, map_partition, player_steam_id"
        if cfg.order_by == "stable"
        else ""
    )

    return f"""
WITH

-- =============================================================================
-- INLINED: v_player_second_half_kills_gold_base
-- Source: gold_player_round_stats, gold_team_round_stats, gold_weapon_usage,
--         gold_utility_impact (all read as DuckDB VIEWs over delta_scan)
-- =============================================================================
_gb_player_rounds AS (
  SELECT
    match_id,
    map_partition,
    round_num,
    match_key,
    match_date,
    match_datetime,
    map_name AS raw_map_name,
    CASE
      WHEN LOWER(REGEXP_REPLACE(TRIM(COALESCE(map_name, '')), '^de_', '')) IN ('dust', 'dust2') THEN 'dust2'
      ELSE LOWER(REGEXP_REPLACE(TRIM(COALESCE(map_name, '')), '^de_', ''))
    END AS map_name,
    event_key,
    event_name,
    team1_key,
    team2_key,
    team1_name,
    team2_name,
    team1_hltv_id,
    team2_hltv_id,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_name,
    player_team_id,
    player_side,
    player_clan_name,
    kills,
    assists,
    deaths,
    damage_dealt,
    damage_taken,
    team_damage_dealt,
    team_damage_taken,
    flashes_thrown,
    enemy_flashes,
    enemy_flash_duration_seconds,
    grenade_damage,
    has_kill,
    has_assist,
    survived,
    got_traded,
    kast_round,
    opening_kill,
    opening_death,
    start_money,
    start_equipment_value
  FROM gold_player_round_stats
),
_gb_first_half_player_rounds AS (
  SELECT *
  FROM _gb_player_rounds
  WHERE round_num BETWEEN 1 AND 12
),
_gb_future_player_rounds AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    COUNT(DISTINCT round_num) AS player_future_round_count,
    SUM(COALESCE(kills, 0)) AS future_kills_r13_plus
  FROM _gb_player_rounds
  WHERE round_num >= 13
  GROUP BY match_id, map_partition, player_steam_id
),
_gb_future_map_rounds AS (
  SELECT
    match_id,
    map_partition,
    COUNT(DISTINCT round_num) AS future_round_count
  FROM _gb_player_rounds
  WHERE round_num >= 13
  GROUP BY match_id, map_partition
),
_gb_halftime_scores AS (
  SELECT
    match_id,
    map_partition,
    MAX(match_key) AS match_key,
    MAX(match_date) AS match_date,
    MAX(match_datetime) AS match_datetime,
    MAX(map_name) AS raw_map_name,
    MAX(ct_score) AS halftime_ct_score,
    MAX(t_score) AS halftime_t_score
  FROM gold_team_round_stats
  WHERE round_num = 12
  GROUP BY match_id, map_partition
),
_gb_first_half_side_counts AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    player_side AS first_half_side,
    COUNT(*) AS side_round_count,
    MIN(round_num) AS first_side_round
  FROM _gb_first_half_player_rounds
  WHERE player_side IN ('CT', 'T')
  GROUP BY match_id, map_partition, player_steam_id, player_side
),
_gb_first_half_modal_side AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    first_half_side,
    CASE
      WHEN first_half_side = 'CT' THEN 'T'
      WHEN first_half_side = 'T' THEN 'CT'
      ELSE NULL
    END AS second_half_side
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition, player_steam_id
        ORDER BY side_round_count DESC, first_side_round ASC, first_half_side ASC
      ) AS side_rank
    FROM _gb_first_half_side_counts
  ) ranked_sides
  WHERE side_rank = 1
),
_gb_first_half_player_features AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    MAX(match_key) AS match_key,
    MAX(match_date) AS match_date,
    MAX(match_datetime) AS match_datetime,
    MAX(raw_map_name) AS raw_map_name,
    MAX(map_name) AS map_name,
    MAX(event_key) AS event_key,
    MAX(event_name) AS event_name,
    MAX(team1_key) AS team1_key,
    MAX(team2_key) AS team2_key,
    MAX(team1_name) AS team1_name,
    MAX(team2_name) AS team2_name,
    MAX(team1_hltv_id) AS team1_hltv_id,
    MAX(team2_hltv_id) AS team2_hltv_id,
    MAX(player_hltv_id) AS player_hltv_id,
    MAX(player_canonical_name) AS player_canonical_name,
    MAX(player_name) AS player_name,
    MAX(player_team_id) AS player_team_id,
    MAX(player_clan_name) AS player_clan_name,
    COUNT(DISTINCT round_num) AS first_half_player_rounds,
    SUM(COALESCE(kills, 0)) AS first_half_kills,
    SUM(COALESCE(assists, 0)) AS first_half_assists,
    SUM(COALESCE(deaths, 0)) AS first_half_deaths,
    SUM(COALESCE(damage_dealt, 0)) AS first_half_damage_dealt,
    SUM(COALESCE(damage_taken, 0)) AS first_half_damage_taken,
    SUM(COALESCE(team_damage_dealt, 0)) AS first_half_team_damage_dealt,
    SUM(COALESCE(team_damage_taken, 0)) AS first_half_team_damage_taken,
    SUM(COALESCE(has_kill, 0)) AS first_half_rounds_with_kill,
    SUM(COALESCE(has_assist, 0)) AS first_half_rounds_with_assist,
    SUM(COALESCE(kast_round, 0)) AS first_half_kast_rounds,
    CAST(SUM(COALESCE(kast_round, 0)) AS DOUBLE) / 12.0 AS first_half_kast_rate,
    SUM(COALESCE(survived, 0)) AS first_half_survived_rounds,
    CAST(SUM(COALESCE(survived, 0)) AS DOUBLE) / 12.0 AS first_half_survival_rate,
    SUM(COALESCE(opening_kill, 0)) AS first_half_opening_kills,
    SUM(COALESCE(opening_death, 0)) AS first_half_opening_deaths,
    SUM(COALESCE(got_traded, 0)) AS first_half_trade_deaths,
    SUM(COALESCE(flashes_thrown, 0)) AS first_half_flashes_thrown,
    SUM(COALESCE(enemy_flashes, 0)) AS first_half_enemy_flashes,
    SUM(COALESCE(enemy_flash_duration_seconds, 0.0)) AS first_half_enemy_flash_duration_seconds,
    SUM(COALESCE(grenade_damage, 0)) AS first_half_grenade_damage
  FROM _gb_first_half_player_rounds
  GROUP BY match_id, map_partition, player_steam_id
),
_gb_first_half_economy AS (
  SELECT
    pr.match_id,
    pr.map_partition,
    pr.player_steam_id,
    COUNT(*) AS first_half_economy_source_rounds,
    SUM(CASE WHEN pr.start_money IS NOT NULL THEN 1 ELSE 0 END) AS first_half_start_money_observed_rounds,
    SUM(CASE WHEN pr.start_money IS NULL THEN 1 ELSE 0 END) AS first_half_start_money_null_rounds,
    SUM(CASE WHEN pr.start_equipment_value IS NOT NULL THEN 1 ELSE 0 END) AS first_half_start_equipment_value_observed_rounds,
    SUM(CASE WHEN pr.start_equipment_value IS NULL THEN 1 ELSE 0 END) AS first_half_start_equipment_value_null_rounds,
    CAST(SUM(CASE WHEN pr.start_money IS NOT NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0) AS first_half_start_money_available_rate,
    CAST(SUM(CASE WHEN pr.start_equipment_value IS NOT NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0) AS first_half_start_equipment_value_available_rate,
    SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) AS first_half_buy_type_observed_rounds,
    SUM(CASE WHEN tr.buy_type IS NULL THEN 1 ELSE 0 END) AS first_half_buy_type_null_rounds,
    CAST(SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0) AS first_half_buy_type_available_rate,
    CASE
      WHEN SUM(CASE WHEN pr.start_money IS NOT NULL THEN 1 ELSE 0 END) = COUNT(*)
       AND SUM(CASE WHEN pr.start_equipment_value IS NOT NULL THEN 1 ELSE 0 END) = COUNT(*)
       AND COUNT(*) = 12
      THEN 1
      ELSE 0
    END AS first_half_money_equipment_complete,
    CASE
      WHEN SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) = COUNT(*)
       AND COUNT(*) = 12
      THEN 1
      ELSE 0
    END AS first_half_buy_type_complete,
    AVG(CAST(pr.start_money AS DOUBLE)) AS first_half_avg_start_money,
    AVG(CAST(pr.start_equipment_value AS DOUBLE)) AS first_half_avg_start_equipment_value,
    CASE
      WHEN SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) = 0 THEN NULL
      ELSE SUM(CASE WHEN tr.buy_type = 'eco' THEN 1 ELSE 0 END)
    END AS first_half_eco_rounds,
    CASE
      WHEN SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) = 0 THEN NULL
      ELSE SUM(CASE WHEN tr.buy_type = 'force' THEN 1 ELSE 0 END)
    END AS first_half_force_rounds,
    CASE
      WHEN SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) = 0 THEN NULL
      ELSE SUM(CASE WHEN tr.buy_type = 'full' THEN 1 ELSE 0 END)
    END AS first_half_full_buy_rounds
  FROM _gb_first_half_player_rounds pr
  LEFT JOIN gold_team_round_stats tr
    ON pr.match_id = tr.match_id
   AND pr.map_partition = tr.map_partition
   AND pr.round_num = tr.round_num
   AND pr.player_team_id = tr.team_id
  GROUP BY pr.match_id, pr.map_partition, pr.player_steam_id
),
_gb_first_half_weapon_usage_source AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    weapon,
    LOWER(TRIM(weapon)) AS normalized_weapon_name,
    LOWER(TRIM(weapon_class_name)) AS normalized_weapon_class_name,
    COALESCE(shots_fired, 0) AS shots_fired,
    COALESCE(kills, 0) AS kills,
    COALESCE(headshot_kills, 0) AS headshot_kills,
    CASE
      WHEN LOWER(TRIM(weapon)) IN ('awp', 'ssg 08', 'scar-20', 'g3sg1')
        OR LOWER(TRIM(weapon_class_name)) = 'sniper rifle'
      THEN 1
      ELSE 0
    END AS is_sniper_weapon
  FROM gold_weapon_usage
  WHERE round_num BETWEEN 1 AND 12
),
_gb_first_half_weapon_usage AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    SUM(shots_fired) AS first_half_shots_fired,
    SUM(kills) AS first_half_weapon_kills,
    SUM(headshot_kills) AS first_half_headshot_kills,
    COUNT(DISTINCT weapon) AS first_half_distinct_weapons_used,
    SUM(CASE WHEN normalized_weapon_class_name = 'rifle' AND is_sniper_weapon = 0 THEN shots_fired ELSE 0 END) AS first_half_rifle_shots,
    SUM(CASE WHEN is_sniper_weapon = 1 THEN shots_fired ELSE 0 END) AS first_half_sniper_shots,
    SUM(CASE WHEN normalized_weapon_class_name = 'pistol' THEN shots_fired ELSE 0 END) AS first_half_pistol_shots
  FROM _gb_first_half_weapon_usage_source
  GROUP BY match_id, map_partition, player_steam_id
),
_gb_first_half_utility AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    SUM(COALESCE(flash_assists, 0)) AS first_half_flash_assists,
    SUM(COALESCE(grenades_thrown, 0)) AS first_half_grenades_thrown,
    SUM(COALESCE(flash_grenades_thrown, 0)) AS first_half_flash_grenades_thrown,
    SUM(COALESCE(he_grenades_thrown, 0)) AS first_half_he_grenades_thrown,
    SUM(COALESCE(molotovs_thrown, 0)) AS first_half_molotovs_thrown,
    SUM(COALESCE(incendiary_grenades_thrown, 0)) AS first_half_incendiary_grenades_thrown,
    SUM(COALESCE(smokes_thrown, 0)) AS first_half_smokes_thrown,
    SUM(COALESCE(total_utility_actions, 0)) AS first_half_total_utility_actions
  FROM gold_utility_impact
  WHERE round_num BETWEEN 1 AND 12
  GROUP BY match_id, map_partition, player_steam_id
),
_gb_eligible_rows AS (
  SELECT
    pf.*,
    hs.halftime_ct_score,
    hs.halftime_t_score,
    ms.first_half_side,
    ms.second_half_side,
    fmr.future_round_count,
    fl.player_future_round_count,
    fl.future_kills_r13_plus,
    COALESCE(ec.first_half_economy_source_rounds, 0) AS first_half_economy_source_rounds,
    COALESCE(ec.first_half_start_money_observed_rounds, 0) AS first_half_start_money_observed_rounds,
    COALESCE(ec.first_half_start_money_null_rounds, 0) AS first_half_start_money_null_rounds,
    COALESCE(ec.first_half_start_equipment_value_observed_rounds, 0) AS first_half_start_equipment_value_observed_rounds,
    COALESCE(ec.first_half_start_equipment_value_null_rounds, 0) AS first_half_start_equipment_value_null_rounds,
    COALESCE(ec.first_half_start_money_available_rate, 0.0) AS first_half_start_money_available_rate,
    COALESCE(ec.first_half_start_equipment_value_available_rate, 0.0) AS first_half_start_equipment_value_available_rate,
    COALESCE(ec.first_half_buy_type_observed_rounds, 0) AS first_half_buy_type_observed_rounds,
    COALESCE(ec.first_half_buy_type_null_rounds, 0) AS first_half_buy_type_null_rounds,
    COALESCE(ec.first_half_buy_type_available_rate, 0.0) AS first_half_buy_type_available_rate,
    COALESCE(ec.first_half_money_equipment_complete, 0) AS first_half_money_equipment_complete,
    COALESCE(ec.first_half_buy_type_complete, 0) AS first_half_buy_type_complete,
    ec.first_half_avg_start_money,
    ec.first_half_avg_start_equipment_value,
    ec.first_half_eco_rounds,
    ec.first_half_force_rounds,
    ec.first_half_full_buy_rounds,
    COALESCE(wu.first_half_shots_fired, 0) AS first_half_shots_fired,
    COALESCE(wu.first_half_weapon_kills, 0) AS first_half_weapon_kills,
    COALESCE(wu.first_half_headshot_kills, 0) AS first_half_headshot_kills,
    CASE
      WHEN COALESCE(wu.first_half_weapon_kills, 0) > 0
      THEN CAST(COALESCE(wu.first_half_headshot_kills, 0) AS DOUBLE) / CAST(wu.first_half_weapon_kills AS DOUBLE)
      ELSE 0.0
    END AS first_half_headshot_kill_rate,
    COALESCE(wu.first_half_distinct_weapons_used, 0) AS first_half_distinct_weapons_used,
    COALESCE(wu.first_half_rifle_shots, 0) AS first_half_rifle_shots,
    COALESCE(wu.first_half_sniper_shots, 0) AS first_half_sniper_shots,
    COALESCE(wu.first_half_pistol_shots, 0) AS first_half_pistol_shots,
    COALESCE(ut.first_half_flash_assists, 0) AS first_half_flash_assists,
    COALESCE(ut.first_half_grenades_thrown, 0) AS first_half_grenades_thrown,
    COALESCE(ut.first_half_flash_grenades_thrown, 0) AS first_half_flash_grenades_thrown,
    COALESCE(ut.first_half_he_grenades_thrown, 0) AS first_half_he_grenades_thrown,
    COALESCE(ut.first_half_molotovs_thrown, 0) AS first_half_molotovs_thrown,
    COALESCE(ut.first_half_incendiary_grenades_thrown, 0) AS first_half_incendiary_grenades_thrown,
    COALESCE(ut.first_half_smokes_thrown, 0) AS first_half_smokes_thrown,
    COALESCE(ut.first_half_total_utility_actions, 0) AS first_half_total_utility_actions
  FROM _gb_first_half_player_features pf
  INNER JOIN _gb_future_player_rounds fl
    ON pf.match_id = fl.match_id
   AND pf.map_partition = fl.map_partition
   AND pf.player_steam_id = fl.player_steam_id
  INNER JOIN _gb_future_map_rounds fmr
    ON pf.match_id = fmr.match_id
   AND pf.map_partition = fmr.map_partition
  INNER JOIN _gb_halftime_scores hs
    ON pf.match_id = hs.match_id
   AND pf.map_partition = hs.map_partition
  INNER JOIN _gb_first_half_modal_side ms
    ON pf.match_id = ms.match_id
   AND pf.map_partition = ms.map_partition
   AND pf.player_steam_id = ms.player_steam_id
  LEFT JOIN _gb_first_half_economy ec
    ON pf.match_id = ec.match_id
   AND pf.map_partition = ec.map_partition
   AND pf.player_steam_id = ec.player_steam_id
  LEFT JOIN _gb_first_half_weapon_usage wu
    ON pf.match_id = wu.match_id
   AND pf.map_partition = wu.map_partition
   AND pf.player_steam_id = wu.player_steam_id
  LEFT JOIN _gb_first_half_utility ut
    ON pf.match_id = ut.match_id
   AND pf.map_partition = ut.map_partition
   AND pf.player_steam_id = ut.player_steam_id
  WHERE pf.first_half_player_rounds = 12
    AND fmr.future_round_count > 0
    AND fl.player_future_round_count > 0
    AND hs.halftime_ct_score + hs.halftime_t_score = 12
    AND pf.map_name <> 'train'
),
-- Gold base final SELECT (the public view shape)
gold_base AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    match_key,
    match_date,
    match_datetime,
    event_key,
    event_name,
    raw_map_name,
    map_name,
    team1_key,
    team2_key,
    team1_name,
    team2_name,
    team1_hltv_id,
    team2_hltv_id,
    player_hltv_id,
    player_canonical_name,
    player_name,
    player_team_id,
    player_clan_name,
    12 AS prediction_cutoff_round,
    halftime_ct_score,
    halftime_t_score,
    halftime_ct_score - halftime_t_score AS halftime_score_diff_ct,
    first_half_side,
    second_half_side,
    first_half_player_rounds,
    future_round_count,
    player_future_round_count,
    future_kills_r13_plus,
    first_half_kills,
    first_half_assists,
    first_half_deaths,
    first_half_damage_dealt,
    first_half_damage_taken,
    first_half_team_damage_dealt,
    first_half_team_damage_taken,
    first_half_rounds_with_kill,
    first_half_rounds_with_assist,
    first_half_kast_rounds,
    first_half_kast_rate,
    first_half_survived_rounds,
    first_half_survival_rate,
    first_half_opening_kills,
    first_half_opening_deaths,
    first_half_trade_deaths,
    first_half_flashes_thrown,
    first_half_enemy_flashes,
    first_half_enemy_flash_duration_seconds,
    first_half_grenade_damage,
    first_half_economy_source_rounds,
    first_half_start_money_observed_rounds,
    first_half_start_money_null_rounds,
    first_half_start_equipment_value_observed_rounds,
    first_half_start_equipment_value_null_rounds,
    first_half_start_money_available_rate,
    first_half_start_equipment_value_available_rate,
    first_half_buy_type_observed_rounds,
    first_half_buy_type_null_rounds,
    first_half_buy_type_available_rate,
    first_half_money_equipment_complete,
    first_half_buy_type_complete,
    first_half_avg_start_money,
    first_half_avg_start_equipment_value,
    first_half_eco_rounds,
    first_half_force_rounds,
    first_half_full_buy_rounds,
    first_half_shots_fired,
    first_half_weapon_kills,
    first_half_headshot_kills,
    first_half_headshot_kill_rate,
    first_half_distinct_weapons_used,
    first_half_rifle_shots,
    first_half_sniper_shots,
    first_half_pistol_shots,
    first_half_flash_assists,
    first_half_grenades_thrown,
    first_half_flash_grenades_thrown,
    first_half_he_grenades_thrown,
    first_half_molotovs_thrown,
    first_half_incendiary_grenades_thrown,
    first_half_smokes_thrown,
    first_half_total_utility_actions
  FROM _gb_eligible_rows
),

-- =============================================================================
-- INLINED: player_second_half_kills_contact_history_rollups
-- (was a Trino-side materialized table from silver kill/damage events)
-- DuckDB dialect: REGEXP_LIKE -> regexp_matches
--
-- NOTE: This was a Trino-side materialized table. The DuckDB path recomputes it
-- from all silver kill_events + damage_events on every call. No date filter is
-- applied (historical-contact logic requires all prior history). On a
-- memory-constrained host (<=8 GB) this may OOM — monitor peak RAM on first
-- production run. Consider materializing to the platform database or OVH if query runtime or
-- memory is a concern.
-- =============================================================================
_chr_current_player_maps AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    MAX(prs.match_key) AS match_key,
    MAX(prs.match_date) AS match_date,
    MAX(prs.match_datetime) AS match_datetime,
    LOWER(TRIM(MAX(prs.map_name))) AS map_name,
    MAX(prs.team1_hltv_id) AS team1_hltv_id,
    MAX(prs.team2_hltv_id) AS team2_hltv_id,
    -- Tie-break is arbitrary; DuckDB and Trino may differ for flickering player_team_hltv_id rows
    -- (~2.8% of multi-map pairs, per silver_player_states_per_map_identity). Verify parity on first production run.
    MAX_BY(prs.player_team_hltv_id, prs.round_num) AS player_team_hltv_id,
    MAX_BY(UPPER(TRIM(prs.player_side)), prs.round_num) AS player_first_half_final_side,
    COUNT(DISTINCT prs.round_num) AS player_first_half_rounds_observed
  FROM gold_player_round_stats prs
  WHERE prs.round_num BETWEEN 1 AND 12
    AND prs.player_steam_id IS NOT NULL
    AND prs.match_datetime IS NOT NULL
    AND prs.map_name IS NOT NULL
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
_chr_current_context AS (
  SELECT
    c.*,
    CASE
      WHEN c.player_team_hltv_id = c.team1_hltv_id THEN c.team2_hltv_id
      WHEN c.player_team_hltv_id = c.team2_hltv_id THEN c.team1_hltv_id
      ELSE NULL
    END AS opponent_team_hltv_id,
    CASE
      WHEN c.player_first_half_final_side = 'T' THEN 'CT'
      WHEN c.player_first_half_final_side = 'CT' THEN 'T'
      ELSE NULL
    END AS player_second_half_side
  FROM _chr_current_player_maps c
),
_chr_event_contacts AS (
  SELECT
    ke.match_id,
    ke.map_partition,
    ke.round_num,
    ke.killer_steam_id AS player_steam_id,
    UPPER(TRIM(ke.killer_team)) AS player_side,
    NULLIF(LOWER(TRIM(ke.killer_last_place_name)), '') AS place_name,
    'attack' AS contact_role,
    1.0 AS event_weight,
    0.0 AS damage_weight
  FROM kill_events ke
  WHERE ke.killer_steam_id IS NOT NULL
    AND ke.killer_last_place_name IS NOT NULL
    AND COALESCE(ke.is_suicide, false) = false
    AND COALESCE(ke.is_team_kill, false) = false

  UNION ALL

  SELECT
    ke.match_id,
    ke.map_partition,
    ke.round_num,
    ke.victim_steam_id AS player_steam_id,
    UPPER(TRIM(ke.victim_team)) AS player_side,
    NULLIF(LOWER(TRIM(ke.victim_last_place_name)), '') AS place_name,
    'victim' AS contact_role,
    1.0 AS event_weight,
    0.0 AS damage_weight
  FROM kill_events ke
  WHERE ke.victim_steam_id IS NOT NULL
    AND ke.victim_last_place_name IS NOT NULL
    AND COALESCE(ke.is_suicide, false) = false
    AND COALESCE(ke.is_team_kill, false) = false

  UNION ALL

  SELECT
    de.match_id,
    de.map_partition,
    de.round_num,
    de.attacker_steam_id AS player_steam_id,
    UPPER(TRIM(de.attacker_team)) AS player_side,
    NULLIF(LOWER(TRIM(de.attacker_last_place_name)), '') AS place_name,
    'attack' AS contact_role,
    1.0 AS event_weight,
    CAST(GREATEST(COALESCE(de.health_damage, 0) + COALESCE(de.armor_damage, 0), 0) AS DOUBLE) AS damage_weight
  FROM damage_events de
  WHERE de.attacker_steam_id IS NOT NULL
    AND de.attacker_last_place_name IS NOT NULL
    AND COALESCE(de.is_self_damage, false) = false
    AND COALESCE(de.is_team_damage, false) = false

  UNION ALL

  SELECT
    de.match_id,
    de.map_partition,
    de.round_num,
    de.victim_steam_id AS player_steam_id,
    UPPER(TRIM(de.victim_team)) AS player_side,
    NULLIF(LOWER(TRIM(de.victim_last_place_name)), '') AS place_name,
    'victim' AS contact_role,
    1.0 AS event_weight,
    CAST(GREATEST(COALESCE(de.health_damage, 0) + COALESCE(de.armor_damage, 0), 0) AS DOUBLE) AS damage_weight
  FROM damage_events de
  WHERE de.victim_steam_id IS NOT NULL
    AND de.victim_last_place_name IS NOT NULL
    AND COALESCE(de.is_self_damage, false) = false
    AND COALESCE(de.is_team_damage, false) = false
),
_chr_historical_contacts AS (
  SELECT
    ec.match_id,
    ec.map_partition,
    MAX(trs.match_datetime) AS match_datetime,
    LOWER(TRIM(MAX(trs.map_name))) AS map_name,
    ec.player_steam_id,
    ec.player_side,
    trs.team_hltv_id,
    ec.place_name,
    CASE
      WHEN regexp_matches(ec.place_name, '(^|[^a-z0-9])(a site|site a|bombsite a|a bombsite|bombsitea)([^a-z0-9]|$)') THEN 'A'
      WHEN regexp_matches(ec.place_name, '(^|[^a-z0-9])(b site|site b|bombsite b|b bombsite|bombsiteb)([^a-z0-9]|$)') THEN 'B'
      ELSE NULL
    END AS contact_site,
    SUM(ec.event_weight) AS event_count,
    SUM(CASE WHEN ec.contact_role = 'attack' THEN ec.event_weight ELSE 0.0 END) AS attack_event_count,
    SUM(ec.damage_weight) AS damage_sum
  FROM _chr_event_contacts ec
  INNER JOIN gold_team_round_stats trs
    ON trs.match_id = ec.match_id
   AND trs.map_partition = ec.map_partition
   AND trs.round_num = ec.round_num
   AND UPPER(TRIM(trs.team_side)) = ec.player_side
  WHERE ec.place_name IS NOT NULL
    AND trs.match_datetime IS NOT NULL
    AND trs.map_name IS NOT NULL
    AND ec.player_side IN ('T', 'CT')
  GROUP BY
    ec.match_id,
    ec.map_partition,
    ec.player_steam_id,
    ec.player_side,
    trs.team_hltv_id,
    ec.place_name,
    CASE
      WHEN regexp_matches(ec.place_name, '(^|[^a-z0-9])(a site|site a|bombsite a|a bombsite|bombsitea)([^a-z0-9]|$)') THEN 'A'
      WHEN regexp_matches(ec.place_name, '(^|[^a-z0-9])(b site|site b|bombsite b|b bombsite|bombsiteb)([^a-z0-9]|$)') THEN 'B'
      ELSE NULL
    END
),
_chr_current_historical_contacts AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.match_id AS hist_match_id,
    hist.place_name,
    hist.contact_site,
    hist.event_count,
    hist.attack_event_count,
    hist.damage_sum,
    CASE
      WHEN hist.player_steam_id = c.player_steam_id
       AND hist.player_side = c.player_second_half_side
      THEN 1
      ELSE 0
    END AS is_player_contact,
    CASE
      WHEN hist.team_hltv_id = c.opponent_team_hltv_id
       AND hist.player_side = 'T'
      THEN 1
      ELSE 0
    END AS is_opponent_t_contact
  FROM _chr_current_context c
  INNER JOIN _chr_historical_contacts hist
    ON hist.map_name = c.map_name
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
   AND (
     (
       hist.player_steam_id = c.player_steam_id
       AND hist.player_side = c.player_second_half_side
     )
     OR (
       hist.team_hltv_id = c.opponent_team_hltv_id
       AND hist.player_side = 'T'
     )
   )
),
-- contact_history_rollups: the materialized table inlined as a GROUPING SETS aggregation
contact_history_rollups AS (
  SELECT
    chc.match_id,
    chc.map_partition,
    chc.player_steam_id,
    CASE
      WHEN GROUPING(chc.place_name) = 1 AND GROUPING(chc.contact_site) = 1 THEN 'match_depth'
      WHEN GROUPING(chc.place_name) = 0 THEN 'place'
      ELSE 'site'
    END AS rollup_type,
    CASE WHEN GROUPING(chc.place_name) = 0 THEN chc.place_name ELSE NULL END AS place_name,
    CASE WHEN GROUPING(chc.contact_site) = 0 THEN chc.contact_site ELSE NULL END AS contact_site,
    SUM(CASE WHEN chc.is_player_contact = 1 THEN chc.event_count ELSE 0.0 END) AS player_event_count,
    SUM(CASE WHEN chc.is_player_contact = 1 THEN chc.damage_sum ELSE 0.0 END) AS player_damage_sum,
    COUNT(DISTINCT CASE WHEN chc.is_player_contact = 1 THEN chc.hist_match_id ELSE NULL END) AS player_match_count,
    SUM(CASE WHEN chc.is_opponent_t_contact = 1 THEN chc.event_count ELSE 0.0 END) AS opponent_t_event_count,
    SUM(CASE WHEN chc.is_opponent_t_contact = 1 THEN chc.attack_event_count ELSE 0.0 END) AS opponent_t_attack_event_count,
    SUM(CASE WHEN chc.is_opponent_t_contact = 1 THEN chc.damage_sum ELSE 0.0 END) AS opponent_t_damage_sum,
    COUNT(DISTINCT CASE WHEN chc.is_opponent_t_contact = 1 THEN chc.hist_match_id ELSE NULL END) AS opponent_t_match_count
  FROM _chr_current_historical_contacts chc
  GROUP BY GROUPING SETS (
    (chc.match_id, chc.map_partition, chc.player_steam_id),
    (chc.match_id, chc.map_partition, chc.player_steam_id, chc.place_name),
    (chc.match_id, chc.map_partition, chc.player_steam_id, chc.contact_site)
  )
),

-- =============================================================================
-- INLINED: v_player_second_half_kills_contact_features
-- (reads from contact_history_rollups CTE above)
-- =============================================================================
_cf_current_player_maps AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    MAX(prs.match_key) AS match_key,
    MAX(prs.match_date) AS match_date,
    MAX(prs.match_datetime) AS match_datetime,
    LOWER(TRIM(MAX(prs.map_name))) AS map_name,
    MAX(prs.team1_hltv_id) AS team1_hltv_id,
    MAX(prs.team2_hltv_id) AS team2_hltv_id,
    -- Tie-break is arbitrary; DuckDB and Trino may differ for flickering player_team_hltv_id rows
    -- (~2.8% of multi-map pairs, per silver_player_states_per_map_identity). Verify parity on first production run.
    MAX_BY(prs.player_team_hltv_id, prs.round_num) AS player_team_hltv_id,
    MAX_BY(UPPER(TRIM(prs.player_side)), prs.round_num) AS player_first_half_final_side,
    COUNT(DISTINCT prs.round_num) AS player_first_half_rounds_observed
  FROM gold_player_round_stats prs
  WHERE prs.round_num BETWEEN 1 AND 12
    AND prs.player_steam_id IS NOT NULL
    AND prs.match_datetime IS NOT NULL
    AND prs.map_name IS NOT NULL
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
_cf_current_context AS (
  SELECT
    c.*,
    CASE
      WHEN c.player_team_hltv_id = c.team1_hltv_id THEN c.team2_hltv_id
      WHEN c.player_team_hltv_id = c.team2_hltv_id THEN c.team1_hltv_id
      ELSE NULL
    END AS opponent_team_hltv_id,
    CASE
      WHEN c.player_first_half_final_side = 'T' THEN 'CT'
      WHEN c.player_first_half_final_side = 'CT' THEN 'T'
      ELSE NULL
    END AS player_second_half_side
  FROM _cf_current_player_maps c
),
_cf_contact_rollups AS (
  SELECT
    chr.match_id,
    chr.map_partition,
    chr.player_steam_id,
    chr.rollup_type,
    chr.place_name,
    chr.contact_site,
    chr.player_event_count,
    chr.player_damage_sum,
    chr.player_match_count,
    chr.opponent_t_event_count,
    chr.opponent_t_attack_event_count,
    chr.opponent_t_damage_sum,
    chr.opponent_t_match_count
  FROM contact_history_rollups chr
),
_cf_combined_contact_match_depth AS (
  SELECT
    cr.match_id,
    cr.map_partition,
    cr.player_steam_id,
    MAX(cr.player_match_count) AS player_contact_prior_match_count,
    MAX(cr.opponent_t_match_count) AS opponent_t_contact_prior_match_count
  FROM _cf_contact_rollups cr
  WHERE cr.rollup_type = 'match_depth'
  GROUP BY cr.match_id, cr.map_partition, cr.player_steam_id
),
_cf_combined_place_distribution AS (
  SELECT
    cr.match_id,
    cr.map_partition,
    cr.player_steam_id,
    cr.place_name,
    cr.player_event_count AS player_place_event_count,
    cr.player_damage_sum AS player_place_damage_sum,
    cr.player_match_count AS player_place_match_count,
    cr.opponent_t_event_count AS opponent_t_place_event_count,
    cr.opponent_t_attack_event_count AS opponent_t_place_attack_event_count,
    cr.opponent_t_damage_sum AS opponent_t_place_damage_sum,
    cr.opponent_t_match_count AS opponent_t_place_match_count
  FROM _cf_contact_rollups cr
  WHERE cr.rollup_type = 'place'
    AND (cr.player_event_count > 0.0 OR cr.opponent_t_event_count > 0.0)
),
_cf_player_contact_totals AS (
  SELECT
    cpd.match_id,
    cpd.map_partition,
    cpd.player_steam_id,
    SUM(cpd.player_place_event_count) AS player_contact_prior_event_count,
    SUM(cpd.player_place_damage_sum) AS player_contact_prior_damage_sum,
    SUM(cpd.player_place_match_count) AS player_contact_prior_match_place_count,
    SUM(CASE WHEN cpd.player_place_event_count > 0.0 THEN 1 ELSE 0 END) AS player_contact_prior_place_count
  FROM _cf_combined_place_distribution cpd
  GROUP BY cpd.match_id, cpd.map_partition, cpd.player_steam_id
),
_cf_player_place_shares AS (
  SELECT
    cpd.match_id,
    cpd.map_partition,
    cpd.player_steam_id,
    cpd.place_name,
    cpd.player_place_event_count,
    cpd.player_place_damage_sum,
    cpd.player_place_match_count,
    cpd.player_place_event_count / NULLIF(pct.player_contact_prior_event_count, 0) AS player_place_event_share
  FROM _cf_combined_place_distribution cpd
  INNER JOIN _cf_player_contact_totals pct
    ON pct.match_id = cpd.match_id
   AND pct.map_partition = cpd.map_partition
   AND pct.player_steam_id = cpd.player_steam_id
  WHERE cpd.player_place_event_count > 0.0
),
_cf_opponent_t_contact_totals AS (
  SELECT
    cpd.match_id,
    cpd.map_partition,
    cpd.player_steam_id,
    SUM(cpd.opponent_t_place_event_count) AS opponent_t_contact_prior_event_count,
    SUM(cpd.opponent_t_place_attack_event_count) AS opponent_t_attack_prior_event_count,
    SUM(cpd.opponent_t_place_damage_sum) AS opponent_t_contact_prior_damage_sum,
    SUM(cpd.opponent_t_place_match_count) AS opponent_t_contact_prior_match_place_count,
    SUM(CASE WHEN cpd.opponent_t_place_event_count > 0.0 THEN 1 ELSE 0 END) AS opponent_t_contact_prior_place_count
  FROM _cf_combined_place_distribution cpd
  GROUP BY cpd.match_id, cpd.map_partition, cpd.player_steam_id
),
_cf_opponent_t_place_shares AS (
  SELECT
    cpd.match_id,
    cpd.map_partition,
    cpd.player_steam_id,
    cpd.place_name,
    cpd.opponent_t_place_event_count,
    cpd.opponent_t_place_attack_event_count,
    cpd.opponent_t_place_damage_sum,
    cpd.opponent_t_place_match_count,
    cpd.opponent_t_place_event_count / NULLIF(otct.opponent_t_contact_prior_event_count, 0) AS opponent_t_place_event_share,
    cpd.opponent_t_place_attack_event_count / NULLIF(otct.opponent_t_attack_prior_event_count, 0) AS opponent_t_place_attack_share
  FROM _cf_combined_place_distribution cpd
  INNER JOIN _cf_opponent_t_contact_totals otct
    ON otct.match_id = cpd.match_id
   AND otct.map_partition = cpd.map_partition
   AND otct.player_steam_id = cpd.player_steam_id
  WHERE cpd.opponent_t_place_event_count > 0.0
),
_cf_place_overlap AS (
  SELECT
    pps.match_id,
    pps.map_partition,
    pps.player_steam_id,
    SUM(LEAST(pps.player_place_event_share, COALESCE(ots.opponent_t_place_event_share, 0.0))) AS player_opponent_t_place_overlap_score,
    SUM(CASE WHEN ots.place_name IS NOT NULL THEN pps.player_place_event_count ELSE 0.0 END)
      / NULLIF(MAX(pct.player_contact_prior_event_count), 0) AS player_contact_places_covered_by_opponent_t_rate
  FROM _cf_player_place_shares pps
  INNER JOIN _cf_player_contact_totals pct
    ON pct.match_id = pps.match_id
   AND pct.map_partition = pps.map_partition
   AND pct.player_steam_id = pps.player_steam_id
  LEFT JOIN _cf_opponent_t_place_shares ots
    ON ots.match_id = pps.match_id
   AND ots.map_partition = pps.map_partition
   AND ots.player_steam_id = pps.player_steam_id
   AND ots.place_name = pps.place_name
  GROUP BY pps.match_id, pps.map_partition, pps.player_steam_id
),
_cf_opponent_place_coverage AS (
  SELECT
    ots.match_id,
    ots.map_partition,
    ots.player_steam_id,
    SUM(CASE WHEN pps.place_name IS NOT NULL THEN ots.opponent_t_place_event_count ELSE 0.0 END)
      / NULLIF(MAX(otct.opponent_t_contact_prior_event_count), 0) AS opponent_t_places_covered_by_player_rate
  FROM _cf_opponent_t_place_shares ots
  INNER JOIN _cf_opponent_t_contact_totals otct
    ON otct.match_id = ots.match_id
   AND otct.map_partition = ots.map_partition
   AND otct.player_steam_id = ots.player_steam_id
  LEFT JOIN _cf_player_place_shares pps
    ON pps.match_id = ots.match_id
   AND pps.map_partition = ots.map_partition
   AND pps.player_steam_id = ots.player_steam_id
   AND pps.place_name = ots.place_name
  GROUP BY ots.match_id, ots.map_partition, ots.player_steam_id
),
_cf_combined_site_distribution AS (
  SELECT
    cr.match_id,
    cr.map_partition,
    cr.player_steam_id,
    cr.contact_site,
    cr.player_event_count AS player_site_event_count,
    cr.opponent_t_event_count AS opponent_t_site_event_count,
    cr.opponent_t_attack_event_count AS opponent_t_site_attack_event_count
  FROM _cf_contact_rollups cr
  WHERE cr.rollup_type = 'site'
    AND cr.contact_site IS NOT NULL
    AND (cr.player_event_count > 0.0 OR cr.opponent_t_event_count > 0.0)
),
_cf_player_site_totals AS (
  SELECT
    csd.match_id,
    csd.map_partition,
    csd.player_steam_id,
    SUM(csd.player_site_event_count) AS player_site_prior_event_count
  FROM _cf_combined_site_distribution csd
  GROUP BY csd.match_id, csd.map_partition, csd.player_steam_id
),
_cf_player_site_shares AS (
  SELECT
    csd.match_id,
    csd.map_partition,
    csd.player_steam_id,
    csd.contact_site,
    csd.player_site_event_count / NULLIF(pst.player_site_prior_event_count, 0) AS player_site_event_share
  FROM _cf_combined_site_distribution csd
  INNER JOIN _cf_player_site_totals pst
    ON pst.match_id = csd.match_id
   AND pst.map_partition = csd.map_partition
   AND pst.player_steam_id = csd.player_steam_id
  WHERE csd.player_site_event_count > 0.0
),
_cf_opponent_t_site_totals AS (
  SELECT
    csd.match_id,
    csd.map_partition,
    csd.player_steam_id,
    SUM(csd.opponent_t_site_event_count) AS opponent_t_site_prior_event_count,
    SUM(csd.opponent_t_site_attack_event_count) AS opponent_t_site_attack_prior_event_count
  FROM _cf_combined_site_distribution csd
  GROUP BY csd.match_id, csd.map_partition, csd.player_steam_id
),
_cf_opponent_t_site_shares AS (
  SELECT
    csd.match_id,
    csd.map_partition,
    csd.player_steam_id,
    csd.contact_site,
    csd.opponent_t_site_event_count / NULLIF(ost.opponent_t_site_prior_event_count, 0) AS opponent_t_site_event_share,
    csd.opponent_t_site_attack_event_count / NULLIF(ost.opponent_t_site_attack_prior_event_count, 0) AS opponent_t_site_attack_share
  FROM _cf_combined_site_distribution csd
  INNER JOIN _cf_opponent_t_site_totals ost
    ON ost.match_id = csd.match_id
   AND ost.map_partition = csd.map_partition
   AND ost.player_steam_id = csd.player_steam_id
  WHERE csd.opponent_t_site_event_count > 0.0
),
_cf_site_overlap AS (
  SELECT
    pss.match_id,
    pss.map_partition,
    pss.player_steam_id,
    SUM(LEAST(pss.player_site_event_share, COALESCE(oss.opponent_t_site_event_share, 0.0))) AS player_opponent_t_site_overlap_score
  FROM _cf_player_site_shares pss
  LEFT JOIN _cf_opponent_t_site_shares oss
    ON oss.match_id = pss.match_id
   AND oss.map_partition = pss.map_partition
   AND oss.player_steam_id = pss.player_steam_id
   AND oss.contact_site = pss.contact_site
  GROUP BY pss.match_id, pss.map_partition, pss.player_steam_id
),
_cf_opponent_t_site_pivot AS (
  SELECT
    oss.match_id,
    oss.map_partition,
    oss.player_steam_id,
    MAX(CASE WHEN oss.contact_site = 'A' THEN oss.opponent_t_site_event_share ELSE 0.0 END) AS opponent_t_a_site_contact_share,
    MAX(CASE WHEN oss.contact_site = 'B' THEN oss.opponent_t_site_event_share ELSE 0.0 END) AS opponent_t_b_site_contact_share,
    MAX(CASE WHEN oss.contact_site = 'A' THEN oss.opponent_t_site_attack_share ELSE 0.0 END) AS opponent_t_a_site_attack_share,
    MAX(CASE WHEN oss.contact_site = 'B' THEN oss.opponent_t_site_attack_share ELSE 0.0 END) AS opponent_t_b_site_attack_share
  FROM _cf_opponent_t_site_shares oss
  GROUP BY oss.match_id, oss.map_partition, oss.player_steam_id
),
-- contact_features: final SELECT (the public view shape)
contact_features AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    CAST(COALESCE(pct.player_contact_prior_event_count, 0.0) AS DOUBLE) AS player_contact_prior_event_count,
    CAST(COALESCE(pct.player_contact_prior_damage_sum, 0.0) AS DOUBLE) AS player_contact_prior_damage_sum,
    CAST(COALESCE(ccmd.player_contact_prior_match_count, 0) AS BIGINT) AS player_contact_prior_match_count,
    CAST(COALESCE(pct.player_contact_prior_match_place_count, 0) AS BIGINT) AS player_contact_prior_match_place_count,
    CAST(COALESCE(pct.player_contact_prior_place_count, 0) AS BIGINT) AS player_contact_prior_place_count,
    CAST(COALESCE(otct.opponent_t_contact_prior_event_count, 0.0) AS DOUBLE) AS opponent_t_contact_prior_event_count,
    CAST(COALESCE(otct.opponent_t_attack_prior_event_count, 0.0) AS DOUBLE) AS opponent_t_attack_prior_event_count,
    CAST(COALESCE(otct.opponent_t_contact_prior_damage_sum, 0.0) AS DOUBLE) AS opponent_t_contact_prior_damage_sum,
    CAST(COALESCE(ccmd.opponent_t_contact_prior_match_count, 0) AS BIGINT) AS opponent_t_contact_prior_match_count,
    CAST(COALESCE(otct.opponent_t_contact_prior_match_place_count, 0) AS BIGINT) AS opponent_t_contact_prior_match_place_count,
    CAST(COALESCE(otct.opponent_t_contact_prior_place_count, 0) AS BIGINT) AS opponent_t_contact_prior_place_count,
    CAST(COALESCE(ost.opponent_t_site_prior_event_count, 0.0) AS DOUBLE) AS opponent_t_site_prior_event_count,
    CAST(COALESCE(ost.opponent_t_site_attack_prior_event_count, 0.0) AS DOUBLE) AS opponent_t_site_attack_prior_event_count,
    CAST(COALESCE(po.player_opponent_t_place_overlap_score, 0.0) AS DOUBLE) AS player_opponent_t_place_overlap_score,
    CAST(COALESCE(po.player_contact_places_covered_by_opponent_t_rate, 0.0) AS DOUBLE) AS player_contact_places_covered_by_opponent_t_rate,
    CAST(COALESCE(opc.opponent_t_places_covered_by_player_rate, 0.0) AS DOUBLE) AS opponent_t_places_covered_by_player_rate,
    CAST(COALESCE(so.player_opponent_t_site_overlap_score, 0.0) AS DOUBLE) AS player_opponent_t_site_overlap_score,
    CAST(COALESCE(osp.opponent_t_a_site_contact_share, 0.0) AS DOUBLE) AS opponent_t_a_site_contact_share,
    CAST(COALESCE(osp.opponent_t_b_site_contact_share, 0.0) AS DOUBLE) AS opponent_t_b_site_contact_share,
    CAST(COALESCE(osp.opponent_t_a_site_attack_share, 0.0) AS DOUBLE) AS opponent_t_a_site_attack_share,
    CAST(COALESCE(osp.opponent_t_b_site_attack_share, 0.0) AS DOUBLE) AS opponent_t_b_site_attack_share,
    CASE WHEN COALESCE(pct.player_contact_prior_event_count, 0.0) = 0.0 THEN 1 ELSE 0 END AS player_contact_history_missing,
    CASE WHEN COALESCE(otct.opponent_t_contact_prior_event_count, 0.0) = 0.0 THEN 1 ELSE 0 END AS opponent_t_contact_history_missing,
    CASE
      WHEN COALESCE(pct.player_contact_prior_event_count, 0.0) = 0.0
        OR COALESCE(otct.opponent_t_contact_prior_event_count, 0.0) = 0.0
      THEN 1
      ELSE 0
    END AS contact_overlap_fallback_used
  FROM _cf_current_context c
  LEFT JOIN _cf_player_contact_totals pct
    ON pct.match_id = c.match_id
   AND pct.map_partition = c.map_partition
   AND pct.player_steam_id = c.player_steam_id
  LEFT JOIN _cf_combined_contact_match_depth ccmd
    ON ccmd.match_id = c.match_id
   AND ccmd.map_partition = c.map_partition
   AND ccmd.player_steam_id = c.player_steam_id
  LEFT JOIN _cf_opponent_t_contact_totals otct
    ON otct.match_id = c.match_id
   AND otct.map_partition = c.map_partition
   AND otct.player_steam_id = c.player_steam_id
  LEFT JOIN _cf_opponent_t_site_totals ost
    ON ost.match_id = c.match_id
   AND ost.map_partition = c.map_partition
   AND ost.player_steam_id = c.player_steam_id
  LEFT JOIN _cf_place_overlap po
    ON po.match_id = c.match_id
   AND po.map_partition = c.map_partition
   AND po.player_steam_id = c.player_steam_id
  LEFT JOIN _cf_opponent_place_coverage opc
    ON opc.match_id = c.match_id
   AND opc.map_partition = c.map_partition
   AND opc.player_steam_id = c.player_steam_id
  LEFT JOIN _cf_site_overlap so
    ON so.match_id = c.match_id
   AND so.map_partition = c.map_partition
   AND so.player_steam_id = c.player_steam_id
  LEFT JOIN _cf_opponent_t_site_pivot osp
    ON osp.match_id = c.match_id
   AND osp.map_partition = c.map_partition
   AND osp.player_steam_id = c.player_steam_id
),

-- =============================================================================
-- INLINED: v_player_second_half_kills_rolling_priors
-- (reads gold_base CTE and gold_player_round_stats VIEW)
-- =============================================================================
_rp_player_map_team_context AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    -- Tie-break is arbitrary; DuckDB and Trino may differ for flickering player_team_hltv_id rows
    -- (~2.8% of multi-map pairs, per silver_player_states_per_map_identity). Verify parity on first production run.
    MAX_BY(prs.player_team_hltv_id, prs.round_num) AS player_team_hltv_id
  FROM gold_player_round_stats prs
  WHERE prs.round_num BETWEEN 1 AND 12
    AND prs.player_steam_id IS NOT NULL
    AND prs.player_team_hltv_id IS NOT NULL
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
_rp_current_context AS (
  SELECT
    gb.match_id,
    gb.map_partition,
    gb.player_steam_id,
    gb.match_key,
    gb.match_date,
    gb.match_datetime,
    gb.map_name,
    pmtc.player_team_hltv_id,
    gb.team1_hltv_id,
    gb.team2_hltv_id,
    gb.second_half_side,
    CASE
      WHEN pmtc.player_team_hltv_id = gb.team1_hltv_id THEN gb.team2_hltv_id
      WHEN pmtc.player_team_hltv_id = gb.team2_hltv_id THEN gb.team1_hltv_id
      ELSE NULL
    END AS opponent_team_hltv_id
  FROM gold_base gb
  INNER JOIN _rp_player_map_team_context pmtc
    ON pmtc.match_id = gb.match_id
   AND pmtc.map_partition = gb.map_partition
   AND pmtc.player_steam_id = gb.player_steam_id
  WHERE gb.match_datetime IS NOT NULL
    AND gb.player_steam_id IS NOT NULL
    AND pmtc.player_team_hltv_id IS NOT NULL
),
_rp_historical_player_deaths AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    SUM(COALESCE(prs.deaths, 0)) AS player_total_deaths
  FROM gold_player_round_stats prs
  WHERE prs.round_num >= 1
    AND prs.player_steam_id IS NOT NULL
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
_rp_historical_player_maps AS (
  SELECT
    gb.match_id,
    gb.map_partition,
    gb.player_steam_id,
    gb.match_datetime,
    gb.map_name,
    pmtc.player_team_hltv_id,
    gb.second_half_side,
    CAST(gb.first_half_player_rounds + gb.player_future_round_count AS BIGINT) AS player_total_rounds,
    CAST(COALESCE(gb.first_half_kills, 0) + COALESCE(gb.future_kills_r13_plus, 0) AS BIGINT) AS player_total_kills,
    CAST(COALESCE(hpd.player_total_deaths, 0) AS BIGINT) AS player_total_deaths
  FROM gold_base gb
  INNER JOIN _rp_player_map_team_context pmtc
    ON pmtc.match_id = gb.match_id
   AND pmtc.map_partition = gb.map_partition
   AND pmtc.player_steam_id = gb.player_steam_id
  LEFT JOIN _rp_historical_player_deaths hpd
    ON hpd.match_id = gb.match_id
   AND hpd.map_partition = gb.map_partition
   AND hpd.player_steam_id = gb.player_steam_id
  WHERE gb.match_datetime IS NOT NULL
    AND gb.player_steam_id IS NOT NULL
    AND pmtc.player_team_hltv_id IS NOT NULL
    AND gb.first_half_player_rounds + gb.player_future_round_count > 0
),
_rp_historical_team_maps AS (
  SELECT
    hist.match_id,
    hist.map_partition,
    hist.match_datetime,
    hist.map_name,
    hist.player_team_hltv_id AS team_hltv_id,
    MAX(hist.player_total_rounds) AS team_rounds,
    SUM(hist.player_total_kills) AS team_total_kills,
    SUM(hist.player_total_deaths) AS team_total_deaths
  FROM _rp_historical_player_maps hist
  GROUP BY
    hist.match_id,
    hist.map_partition,
    hist.match_datetime,
    hist.map_name,
    hist.player_team_hltv_id
),
_rp_current_to_player_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.player_total_kills,
    hist.player_total_rounds,
    ROW_NUMBER() OVER (
      PARTITION BY c.match_id, c.map_partition, c.player_steam_id
      ORDER BY hist.match_datetime DESC, hist.match_id DESC, hist.map_partition DESC
    ) AS history_rank
  FROM _rp_current_context c
  INNER JOIN _rp_historical_player_maps hist
    ON hist.player_steam_id = c.player_steam_id
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
),
_rp_player_recent_priors AS (
  SELECT
    cph.match_id,
    cph.map_partition,
    cph.player_steam_id,
    COUNT(*) AS player_recent_prior_match_count,
    CAST(SUM(CASE WHEN cph.history_rank <= 3 THEN cph.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cph.history_rank <= 3 THEN cph.player_total_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS player_recent_kills_per_round_prior_3,
    CAST(SUM(CASE WHEN cph.history_rank <= 5 THEN cph.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cph.history_rank <= 5 THEN cph.player_total_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS player_recent_kills_per_round_prior_5,
    CAST(SUM(CASE WHEN cph.history_rank <= 10 THEN cph.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cph.history_rank <= 10 THEN cph.player_total_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS player_recent_kills_per_round_prior_10
  FROM _rp_current_to_player_history cph
  GROUP BY cph.match_id, cph.map_partition, cph.player_steam_id
),
_rp_current_to_player_map_side_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.player_total_kills,
    hist.player_total_rounds
  FROM _rp_current_context c
  INNER JOIN _rp_historical_player_maps hist
    ON hist.player_steam_id = c.player_steam_id
   AND hist.map_name = c.map_name
   AND hist.second_half_side = c.second_half_side
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
),
_rp_player_map_side_priors AS (
  SELECT
    cpms.match_id,
    cpms.map_partition,
    cpms.player_steam_id,
    COUNT(*) AS player_map_side_prior_match_count,
    CAST(SUM(cpms.player_total_kills) AS DOUBLE)
      / NULLIF(CAST(SUM(cpms.player_total_rounds) AS DOUBLE), 0.0)
      AS player_map_side_kills_per_round_prior
  FROM _rp_current_to_player_map_side_history cpms
  GROUP BY cpms.match_id, cpms.map_partition, cpms.player_steam_id
),
_rp_current_to_player_team_share_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.player_total_kills,
    htm.team_total_kills,
    ROW_NUMBER() OVER (
      PARTITION BY c.match_id, c.map_partition, c.player_steam_id
      ORDER BY hist.match_datetime DESC, hist.match_id DESC, hist.map_partition DESC
    ) AS history_rank
  FROM _rp_current_context c
  INNER JOIN _rp_historical_player_maps hist
    ON hist.player_steam_id = c.player_steam_id
   AND hist.player_team_hltv_id = c.player_team_hltv_id
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
  INNER JOIN _rp_historical_team_maps htm
    ON htm.match_id = hist.match_id
   AND htm.map_partition = hist.map_partition
   AND htm.team_hltv_id = hist.player_team_hltv_id
  WHERE htm.team_total_kills > 0
),
_rp_player_team_share_priors AS (
  SELECT
    cptsh.match_id,
    cptsh.map_partition,
    cptsh.player_steam_id,
    COUNT(*) AS player_team_share_prior_match_count,
    CAST(SUM(CASE WHEN cptsh.history_rank <= 5 THEN cptsh.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cptsh.history_rank <= 5 THEN cptsh.team_total_kills ELSE 0 END) AS DOUBLE), 0.0)
      AS player_team_kill_share_prior_5,
    CAST(SUM(CASE WHEN cptsh.history_rank <= 10 THEN cptsh.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cptsh.history_rank <= 10 THEN cptsh.team_total_kills ELSE 0 END) AS DOUBLE), 0.0)
      AS player_team_kill_share_prior_10
  FROM _rp_current_to_player_team_share_history cptsh
  GROUP BY cptsh.match_id, cptsh.map_partition, cptsh.player_steam_id
),
_rp_current_to_team_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.team_total_kills,
    hist.team_rounds,
    ROW_NUMBER() OVER (
      PARTITION BY c.match_id, c.map_partition, c.player_steam_id
      ORDER BY hist.match_datetime DESC, hist.match_id DESC, hist.map_partition DESC
    ) AS history_rank
  FROM _rp_current_context c
  INNER JOIN _rp_historical_team_maps hist
    ON hist.team_hltv_id = c.player_team_hltv_id
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
  WHERE hist.team_rounds > 0
),
_rp_team_pace_priors AS (
  SELECT
    cth.match_id,
    cth.map_partition,
    cth.player_steam_id,
    COUNT(*) AS team_pace_prior_match_count,
    CAST(SUM(CASE WHEN cth.history_rank <= 10 THEN cth.team_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cth.history_rank <= 10 THEN cth.team_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS team_kills_per_round_prior_10,
    CAST(SUM(CASE WHEN cth.history_rank <= 10 THEN cth.team_rounds ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cth.history_rank <= 10 THEN 1 ELSE 0 END) AS DOUBLE), 0.0)
      AS team_rounds_per_map_prior_10
  FROM _rp_current_to_team_history cth
  GROUP BY cth.match_id, cth.map_partition, cth.player_steam_id
),
_rp_current_to_opponent_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.team_total_deaths,
    hist.team_total_kills,
    hist.team_rounds,
    ROW_NUMBER() OVER (
      PARTITION BY c.match_id, c.map_partition, c.player_steam_id
      ORDER BY hist.match_datetime DESC, hist.match_id DESC, hist.map_partition DESC
    ) AS history_rank
  FROM _rp_current_context c
  INNER JOIN _rp_historical_team_maps hist
    ON hist.team_hltv_id = c.opponent_team_hltv_id
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
  WHERE hist.team_rounds > 0
),
_rp_opponent_defense_priors AS (
  SELECT
    ctoh.match_id,
    ctoh.map_partition,
    ctoh.player_steam_id,
    COUNT(*) AS opponent_defense_prior_match_count,
    CAST(SUM(CASE WHEN ctoh.history_rank <= 10 THEN ctoh.team_total_deaths ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN ctoh.history_rank <= 10 THEN ctoh.team_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS opponent_deaths_allowed_per_round_prior_10,
    CAST(SUM(CASE WHEN ctoh.history_rank <= 10 THEN ctoh.team_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN ctoh.history_rank <= 10 THEN ctoh.team_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS opponent_kills_per_round_prior_10
  FROM _rp_current_to_opponent_history ctoh
  GROUP BY ctoh.match_id, ctoh.map_partition, ctoh.player_steam_id
),
-- rolling_priors: final SELECT (the public view shape)
rolling_priors AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    CAST(COALESCE(prp.player_recent_prior_match_count, 0) AS BIGINT) AS player_recent_prior_match_count,
    CAST(prp.player_recent_kills_per_round_prior_3 AS DOUBLE) AS player_recent_kills_per_round_prior_3,
    CAST(prp.player_recent_kills_per_round_prior_5 AS DOUBLE) AS player_recent_kills_per_round_prior_5,
    CAST(prp.player_recent_kills_per_round_prior_10 AS DOUBLE) AS player_recent_kills_per_round_prior_10,
    CAST(COALESCE(pmsp.player_map_side_prior_match_count, 0) AS BIGINT) AS player_map_side_prior_match_count,
    CAST(pmsp.player_map_side_kills_per_round_prior AS DOUBLE) AS player_map_side_kills_per_round_prior,
    CAST(COALESCE(ptsp.player_team_share_prior_match_count, 0) AS BIGINT) AS player_team_share_prior_match_count,
    CAST(ptsp.player_team_kill_share_prior_5 AS DOUBLE) AS player_team_kill_share_prior_5,
    CAST(ptsp.player_team_kill_share_prior_10 AS DOUBLE) AS player_team_kill_share_prior_10,
    CAST(COALESCE(tpp.team_pace_prior_match_count, 0) AS BIGINT) AS team_pace_prior_match_count,
    CAST(tpp.team_kills_per_round_prior_10 AS DOUBLE) AS team_kills_per_round_prior_10,
    CAST(tpp.team_rounds_per_map_prior_10 AS DOUBLE) AS team_rounds_per_map_prior_10,
    CAST(COALESCE(odp.opponent_defense_prior_match_count, 0) AS BIGINT) AS opponent_defense_prior_match_count,
    CAST(odp.opponent_deaths_allowed_per_round_prior_10 AS DOUBLE) AS opponent_deaths_allowed_per_round_prior_10,
    CAST(odp.opponent_kills_per_round_prior_10 AS DOUBLE) AS opponent_kills_per_round_prior_10,
    CASE WHEN COALESCE(prp.player_recent_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS player_recent_history_missing,
    CASE WHEN COALESCE(pmsp.player_map_side_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS player_map_side_history_missing,
    CASE WHEN COALESCE(ptsp.player_team_share_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS player_team_share_history_missing,
    CASE WHEN COALESCE(tpp.team_pace_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS team_pace_history_missing,
    CASE WHEN COALESCE(odp.opponent_defense_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS opponent_defense_history_missing,
    LEAST(
      CAST(COALESCE(prp.player_recent_prior_match_count, 0) AS BIGINT),
      CAST(COALESCE(tpp.team_pace_prior_match_count, 0) AS BIGINT),
      CAST(COALESCE(odp.opponent_defense_prior_match_count, 0) AS BIGINT)
    ) AS prior_history_min_match_count,
    CASE
      WHEN LEAST(
        COALESCE(prp.player_recent_prior_match_count, 0),
        COALESCE(tpp.team_pace_prior_match_count, 0),
        COALESCE(odp.opponent_defense_prior_match_count, 0)
      ) = 0 THEN 'none'
      WHEN LEAST(
        COALESCE(prp.player_recent_prior_match_count, 0),
        COALESCE(tpp.team_pace_prior_match_count, 0),
        COALESCE(odp.opponent_defense_prior_match_count, 0)
      ) < 3 THEN 'low'
      WHEN LEAST(
        COALESCE(prp.player_recent_prior_match_count, 0),
        COALESCE(tpp.team_pace_prior_match_count, 0),
        COALESCE(odp.opponent_defense_prior_match_count, 0)
      ) < 10 THEN 'medium'
      ELSE 'high'
    END AS prior_history_depth_bucket
  FROM _rp_current_context c
  LEFT JOIN _rp_player_recent_priors prp
    ON prp.match_id = c.match_id
   AND prp.map_partition = c.map_partition
   AND prp.player_steam_id = c.player_steam_id
  LEFT JOIN _rp_player_map_side_priors pmsp
    ON pmsp.match_id = c.match_id
   AND pmsp.map_partition = c.map_partition
   AND pmsp.player_steam_id = c.player_steam_id
  LEFT JOIN _rp_player_team_share_priors ptsp
    ON ptsp.match_id = c.match_id
   AND ptsp.map_partition = c.map_partition
   AND ptsp.player_steam_id = c.player_steam_id
  LEFT JOIN _rp_team_pace_priors tpp
    ON tpp.match_id = c.match_id
   AND tpp.map_partition = c.map_partition
   AND tpp.player_steam_id = c.player_steam_id
  LEFT JOIN _rp_opponent_defense_priors odp
    ON odp.match_id = c.match_id
   AND odp.map_partition = c.map_partition
   AND odp.player_steam_id = c.player_steam_id
),

-- =============================================================================
-- FINAL: re-expression of v_player_second_half_kills_training_dataset
-- =============================================================================
active_v1_map_pool(map_name) AS (
  VALUES
    ('ancient'),
    ('anubis'),
    ('dust2'),
    ('inferno'),
    ('mirage'),
    ('nuke'),
    ('overpass')
),
joined_features AS (
  SELECT
    gb.match_id,
    gb.map_partition,
    gb.player_steam_id,
    'player_second_half_kills_v1' AS target_name,
    'player_second_half_kills_v1.0' AS dataset_contract_version,
    gb.match_key,
    gb.match_date,
    gb.match_datetime,
    gb.event_key,
    gb.event_name,
    gb.raw_map_name,
    gb.map_name,
    gb.team1_key,
    gb.team2_key,
    gb.team1_name,
    gb.team2_name,
    gb.team1_hltv_id,
    gb.team2_hltv_id,
    gb.player_hltv_id,
    gb.player_canonical_name,
    gb.player_name,
    gb.player_team_id,
    gb.player_clan_name,
    gb.prediction_cutoff_round,
    'v1_active_7_excludes_train' AS active_map_pool_version,
    CASE WHEN gb.map_name IN (SELECT map_name FROM active_v1_map_pool) THEN 1 ELSE 0 END AS active_v1_map_pool_member,
    CASE WHEN cf.player_steam_id IS NULL THEN 0 ELSE 1 END AS contact_features_joined,
    CASE WHEN rp.player_steam_id IS NULL THEN 0 ELSE 1 END AS rolling_priors_joined,
    gb.halftime_ct_score,
    gb.halftime_t_score,
    gb.halftime_score_diff_ct,
    gb.first_half_side,
    gb.second_half_side,
    gb.first_half_player_rounds,
    gb.future_round_count,
    gb.player_future_round_count,
    gb.future_kills_r13_plus,
    gb.first_half_kills,
    gb.first_half_assists,
    gb.first_half_deaths,
    gb.first_half_damage_dealt,
    gb.first_half_damage_taken,
    gb.first_half_team_damage_dealt,
    gb.first_half_team_damage_taken,
    gb.first_half_rounds_with_kill,
    gb.first_half_rounds_with_assist,
    gb.first_half_kast_rounds,
    gb.first_half_kast_rate,
    gb.first_half_survived_rounds,
    gb.first_half_survival_rate,
    gb.first_half_opening_kills,
    gb.first_half_opening_deaths,
    gb.first_half_trade_deaths,
    gb.first_half_flashes_thrown,
    gb.first_half_enemy_flashes,
    gb.first_half_enemy_flash_duration_seconds,
    gb.first_half_grenade_damage,
    gb.first_half_economy_source_rounds,
    gb.first_half_start_money_observed_rounds,
    gb.first_half_start_money_null_rounds,
    gb.first_half_start_equipment_value_observed_rounds,
    gb.first_half_start_equipment_value_null_rounds,
    gb.first_half_start_money_available_rate,
    gb.first_half_start_equipment_value_available_rate,
    gb.first_half_buy_type_observed_rounds,
    gb.first_half_buy_type_null_rounds,
    gb.first_half_buy_type_available_rate,
    gb.first_half_money_equipment_complete,
    gb.first_half_buy_type_complete,
    gb.first_half_avg_start_money,
    gb.first_half_avg_start_equipment_value,
    gb.first_half_eco_rounds,
    gb.first_half_force_rounds,
    gb.first_half_full_buy_rounds,
    gb.first_half_shots_fired,
    gb.first_half_weapon_kills,
    gb.first_half_headshot_kills,
    gb.first_half_headshot_kill_rate,
    gb.first_half_distinct_weapons_used,
    gb.first_half_rifle_shots,
    gb.first_half_sniper_shots,
    gb.first_half_pistol_shots,
    gb.first_half_flash_assists,
    gb.first_half_grenades_thrown,
    gb.first_half_flash_grenades_thrown,
    gb.first_half_he_grenades_thrown,
    gb.first_half_molotovs_thrown,
    gb.first_half_incendiary_grenades_thrown,
    gb.first_half_smokes_thrown,
    gb.first_half_total_utility_actions,
    COALESCE(cf.player_contact_prior_event_count, 0.0) AS player_contact_prior_event_count,
    COALESCE(cf.player_contact_prior_damage_sum, 0.0) AS player_contact_prior_damage_sum,
    COALESCE(cf.player_contact_prior_match_count, 0) AS player_contact_prior_match_count,
    COALESCE(cf.player_contact_prior_match_place_count, 0) AS player_contact_prior_match_place_count,
    COALESCE(cf.player_contact_prior_place_count, 0) AS player_contact_prior_place_count,
    COALESCE(cf.opponent_t_contact_prior_event_count, 0.0) AS opponent_t_contact_prior_event_count,
    COALESCE(cf.opponent_t_attack_prior_event_count, 0.0) AS opponent_t_attack_prior_event_count,
    COALESCE(cf.opponent_t_contact_prior_damage_sum, 0.0) AS opponent_t_contact_prior_damage_sum,
    COALESCE(cf.opponent_t_contact_prior_match_count, 0) AS opponent_t_contact_prior_match_count,
    COALESCE(cf.opponent_t_contact_prior_match_place_count, 0) AS opponent_t_contact_prior_match_place_count,
    COALESCE(cf.opponent_t_contact_prior_place_count, 0) AS opponent_t_contact_prior_place_count,
    COALESCE(cf.opponent_t_site_prior_event_count, 0.0) AS opponent_t_site_prior_event_count,
    COALESCE(cf.opponent_t_site_attack_prior_event_count, 0.0) AS opponent_t_site_attack_prior_event_count,
    COALESCE(cf.player_opponent_t_place_overlap_score, 0.0) AS player_opponent_t_place_overlap_score,
    COALESCE(cf.player_contact_places_covered_by_opponent_t_rate, 0.0) AS player_contact_places_covered_by_opponent_t_rate,
    COALESCE(cf.opponent_t_places_covered_by_player_rate, 0.0) AS opponent_t_places_covered_by_player_rate,
    COALESCE(cf.player_opponent_t_site_overlap_score, 0.0) AS player_opponent_t_site_overlap_score,
    COALESCE(cf.opponent_t_a_site_contact_share, 0.0) AS opponent_t_a_site_contact_share,
    COALESCE(cf.opponent_t_b_site_contact_share, 0.0) AS opponent_t_b_site_contact_share,
    COALESCE(cf.opponent_t_a_site_attack_share, 0.0) AS opponent_t_a_site_attack_share,
    COALESCE(cf.opponent_t_b_site_attack_share, 0.0) AS opponent_t_b_site_attack_share,
    COALESCE(cf.player_contact_history_missing, 1) AS player_contact_history_missing,
    COALESCE(cf.opponent_t_contact_history_missing, 1) AS opponent_t_contact_history_missing,
    COALESCE(cf.contact_overlap_fallback_used, 1) AS contact_overlap_fallback_used,
    COALESCE(rp.player_recent_prior_match_count, 0) AS player_recent_prior_match_count,
    rp.player_recent_kills_per_round_prior_3,
    rp.player_recent_kills_per_round_prior_5,
    rp.player_recent_kills_per_round_prior_10,
    COALESCE(rp.player_map_side_prior_match_count, 0) AS player_map_side_prior_match_count,
    rp.player_map_side_kills_per_round_prior,
    COALESCE(rp.player_team_share_prior_match_count, 0) AS player_team_share_prior_match_count,
    rp.player_team_kill_share_prior_5,
    rp.player_team_kill_share_prior_10,
    COALESCE(rp.team_pace_prior_match_count, 0) AS team_pace_prior_match_count,
    rp.team_kills_per_round_prior_10,
    rp.team_rounds_per_map_prior_10,
    COALESCE(rp.opponent_defense_prior_match_count, 0) AS opponent_defense_prior_match_count,
    rp.opponent_deaths_allowed_per_round_prior_10,
    rp.opponent_kills_per_round_prior_10,
    COALESCE(rp.player_recent_history_missing, 1) AS player_recent_history_missing,
    COALESCE(rp.player_map_side_history_missing, 1) AS player_map_side_history_missing,
    COALESCE(rp.player_team_share_history_missing, 1) AS player_team_share_history_missing,
    COALESCE(rp.team_pace_history_missing, 1) AS team_pace_history_missing,
    COALESCE(rp.opponent_defense_history_missing, 1) AS opponent_defense_history_missing,
    COALESCE(rp.prior_history_min_match_count, 0) AS prior_history_min_match_count,
    COALESCE(rp.prior_history_depth_bucket, 'none') AS prior_history_depth_bucket,
    CASE
      WHEN LEAST(
        COALESCE(cf.player_contact_prior_match_count, 0),
        COALESCE(cf.opponent_t_contact_prior_match_count, 0)
      ) = 0 THEN 'none'
      WHEN LEAST(
        COALESCE(cf.player_contact_prior_match_count, 0),
        COALESCE(cf.opponent_t_contact_prior_match_count, 0)
      ) < 3 THEN 'low'
      WHEN LEAST(
        COALESCE(cf.player_contact_prior_match_count, 0),
        COALESCE(cf.opponent_t_contact_prior_match_count, 0)
      ) < 10 THEN 'medium'
      ELSE 'high'
    END AS contact_history_depth_bucket
  FROM gold_base gb
  LEFT JOIN contact_features cf
    ON gb.match_id = cf.match_id
   AND gb.map_partition = cf.map_partition
   AND gb.player_steam_id = cf.player_steam_id
  LEFT JOIN rolling_priors rp
    ON gb.match_id = rp.match_id
   AND gb.map_partition = rp.map_partition
   AND gb.player_steam_id = rp.player_steam_id
),
filtered_contract_rows AS (
  SELECT *
  FROM joined_features
  WHERE prediction_cutoff_round = 12
    AND first_half_player_rounds = 12
    AND future_round_count > 0
    AND player_future_round_count > 0
    AND halftime_ct_score + halftime_t_score = 12
    AND active_v1_map_pool_member = 1
)
SELECT
  match_id,
  map_partition,
  player_steam_id,
  target_name,
  dataset_contract_version,
  match_key,
  match_date,
  match_datetime,
  event_key,
  event_name,
  raw_map_name,
  map_name,
  team1_key,
  team2_key,
  team1_name,
  team2_name,
  team1_hltv_id,
  team2_hltv_id,
  player_hltv_id,
  player_canonical_name,
  player_name,
  player_team_id,
  player_clan_name,
  prediction_cutoff_round,
  active_map_pool_version,
  active_v1_map_pool_member,
  contact_features_joined,
  rolling_priors_joined,
  halftime_ct_score,
  halftime_t_score,
  halftime_score_diff_ct,
  first_half_side,
  second_half_side,
  first_half_player_rounds,
  future_round_count,
  player_future_round_count,
  future_kills_r13_plus,
  first_half_kills,
  first_half_assists,
  first_half_deaths,
  first_half_damage_dealt,
  first_half_damage_taken,
  first_half_team_damage_dealt,
  first_half_team_damage_taken,
  first_half_rounds_with_kill,
  first_half_rounds_with_assist,
  first_half_kast_rounds,
  first_half_kast_rate,
  first_half_survived_rounds,
  first_half_survival_rate,
  first_half_opening_kills,
  first_half_opening_deaths,
  first_half_trade_deaths,
  first_half_flashes_thrown,
  first_half_enemy_flashes,
  first_half_enemy_flash_duration_seconds,
  first_half_grenade_damage,
  first_half_economy_source_rounds,
  first_half_start_money_observed_rounds,
  first_half_start_money_null_rounds,
  first_half_start_equipment_value_observed_rounds,
  first_half_start_equipment_value_null_rounds,
  first_half_start_money_available_rate,
  first_half_start_equipment_value_available_rate,
  first_half_buy_type_observed_rounds,
  first_half_buy_type_null_rounds,
  first_half_buy_type_available_rate,
  first_half_money_equipment_complete,
  first_half_buy_type_complete,
  first_half_avg_start_money,
  first_half_avg_start_equipment_value,
  first_half_eco_rounds,
  first_half_force_rounds,
  first_half_full_buy_rounds,
  first_half_shots_fired,
  first_half_weapon_kills,
  first_half_headshot_kills,
  first_half_headshot_kill_rate,
  first_half_distinct_weapons_used,
  first_half_rifle_shots,
  first_half_sniper_shots,
  first_half_pistol_shots,
  first_half_flash_assists,
  first_half_grenades_thrown,
  first_half_flash_grenades_thrown,
  first_half_he_grenades_thrown,
  first_half_molotovs_thrown,
  first_half_incendiary_grenades_thrown,
  first_half_smokes_thrown,
  first_half_total_utility_actions,
  player_contact_prior_event_count,
  player_contact_prior_damage_sum,
  player_contact_prior_match_count,
  player_contact_prior_match_place_count,
  player_contact_prior_place_count,
  opponent_t_contact_prior_event_count,
  opponent_t_attack_prior_event_count,
  opponent_t_contact_prior_damage_sum,
  opponent_t_contact_prior_match_count,
  opponent_t_contact_prior_match_place_count,
  opponent_t_contact_prior_place_count,
  opponent_t_site_prior_event_count,
  opponent_t_site_attack_prior_event_count,
  player_opponent_t_place_overlap_score,
  player_contact_places_covered_by_opponent_t_rate,
  opponent_t_places_covered_by_player_rate,
  player_opponent_t_site_overlap_score,
  opponent_t_a_site_contact_share,
  opponent_t_b_site_contact_share,
  opponent_t_a_site_attack_share,
  opponent_t_b_site_attack_share,
  player_contact_history_missing,
  opponent_t_contact_history_missing,
  contact_overlap_fallback_used,
  player_recent_prior_match_count,
  player_recent_kills_per_round_prior_3,
  player_recent_kills_per_round_prior_5,
  player_recent_kills_per_round_prior_10,
  player_map_side_prior_match_count,
  player_map_side_kills_per_round_prior,
  player_team_share_prior_match_count,
  player_team_kill_share_prior_5,
  player_team_kill_share_prior_10,
  team_pace_prior_match_count,
  team_kills_per_round_prior_10,
  team_rounds_per_map_prior_10,
  opponent_defense_prior_match_count,
  opponent_deaths_allowed_per_round_prior_10,
  opponent_kills_per_round_prior_10,
  player_recent_history_missing,
  player_map_side_history_missing,
  player_team_share_history_missing,
  team_pace_history_missing,
  opponent_defense_history_missing,
  prior_history_min_match_count,
  prior_history_depth_bucket,
  contact_history_depth_bucket
FROM filtered_contract_rows
WHERE target_name = 'player_second_half_kills_v1'
  AND future_kills_r13_plus IS NOT NULL{order_clause}{limit_clause}
"""


def load_player_second_half_kills_training_frame_duckdb(
    cfg: PlayerSecondHalfKillsDuckDBConfig | None = None,
) -> pd.DataFrame:
    """Load and validate the player_second_half_kills_v1 training frame via DuckDB.

    Reads directly from the OVH gold and silver Delta tables.

    Args:
        cfg: Optional config; defaults are read from env vars and module defaults.

    Returns:
        Validated, sorted pd.DataFrame with exactly the contract columns.
    """
    resolved_cfg = cfg or PlayerSecondHalfKillsDuckDBConfig()
    expected_columns = expected_training_dataset_columns()

    try:
        con = _connect(resolved_cfg)
    except DuckDBTrainingDataLoaderError:
        # Already a typed, specific error (e.g. s3_endpoint_unreachable from the
        # bounded preflight check) -- propagate as-is instead of re-wrapping it
        # under the more generic duckdb_connect_failed code.
        raise
    except Exception as exc:
        raise DuckDBTrainingDataLoaderError(
            "duckdb_connect_failed",
            f"Failed to connect DuckDB or register lake delta views: {type(exc).__name__}: {exc}",
        ) from exc

    sql = _build_training_dataset_sql(resolved_cfg)

    try:
        df = con.execute(sql).df()
    except Exception as exc:
        raise DuckDBTrainingDataLoaderError(
            "duckdb_query_failed",
            f"DuckDB training dataset query failed: {type(exc).__name__}: {exc}",
        ) from exc
    finally:
        con.close()

    out, _validation = _sort_and_validate_training_frame(
        df,
        expected_columns=expected_columns,
        min_row_count=resolved_cfg.min_row_count,
    )

    if resolved_cfg.cache_path:
        _write_cache(out, resolved_cfg.cache_path)

    return out


def resolve_player_second_half_kills_duckdb_config(
    *,
    environ: Mapping[str, str] | None = None,
    overrides: Mapping[str, Any] | None = None,
) -> PlayerSecondHalfKillsDuckDBConfig:
    """Resolve DuckDB loader config with precedence: defaults < env < overrides."""
    env = os.environ if environ is None else environ

    def _env_val(key: str) -> str | None:
        return _non_empty(env.get(f"{ENV_PREFIX_DUCKDB}_{key}"))

    cfg_kwargs: dict[str, Any] = {}
    for field_name, env_key in [
        ("gold_prefix", "GOLD_PREFIX"),
        ("silver_prefix", "SILVER_PREFIX"),
        ("memory_limit", "MEMORY_LIMIT"),
        ("cache_path", "CACHE_PATH"),
        ("order_by", "ORDER_BY"),
    ]:
        val = _env_val(env_key)
        if val is not None:
            cfg_kwargs[field_name] = val

    for field_name, env_key in [
        ("threads", "THREADS"),
        ("min_row_count", "MIN_ROW_COUNT"),
    ]:
        val = _env_val(env_key)
        if val is not None:
            try:
                cfg_kwargs[field_name] = int(val)
            except (TypeError, ValueError):
                pass

    limit_val = _env_val("LIMIT")
    if limit_val is not None:
        try:
            cfg_kwargs["limit"] = int(limit_val)
        except (TypeError, ValueError):
            pass

    preflight_timeout_val = _env_val("S3_PREFLIGHT_TIMEOUT_SECONDS")
    if preflight_timeout_val is not None:
        try:
            cfg_kwargs["s3_preflight_timeout_seconds"] = float(preflight_timeout_val)
        except (TypeError, ValueError):
            pass

    preflight_enabled_val = _env_val("S3_PREFLIGHT_ENABLED")
    if preflight_enabled_val is not None:
        cfg_kwargs["s3_preflight_enabled"] = preflight_enabled_val.strip().lower() not in (
            "0",
            "false",
            "no",
            "off",
        )

    if overrides:
        cfg_kwargs.update({k: v for k, v in overrides.items() if v is not None})

    return PlayerSecondHalfKillsDuckDBConfig(**cfg_kwargs)
