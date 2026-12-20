-- =============================================================================
-- player_strength_views_platform_pg.sql
-- -----------------------------------------------------------------------------
-- Ported views for the platform database (PostgreSQL `cs_platform`, hltv_ml schema).
-- Source: player_strength_views.sql (Trino dialect)
--
-- Dialect changes vs Trino:
--   - TIMESTAMP WITH TIME ZONE -> TIMESTAMPTZ
--   - main.hltv_ml.player_strength_rating_history -> hltv_ml.player_strength_rating_history
--   - main.logs.gold_rejected_maps -> removed (ml_asof view reads from published table,
--     not from silver directly — rejected maps were applied at observation build time)
--   - date_diff('second', ...) -> EXTRACT(EPOCH FROM (...))  (PG date arithmetic)
--   - POW() -> POWER() (PG alias; POW works too but POWER is preferred)
--   - SQRT() is identical
--   - CAST(x AS DOUBLE) -> CAST(x AS DOUBLE PRECISION)
--   - main.gold.gold_match_player_summary -> platform_pg.gold_match_player_summary is NOT
--     available in PG; the ml_asof view reads from the published history table only.
--     The current_rows CTE in v_player_strength_ratings_ml_asof is therefore replaced
--     by a simpler approach that derives match context from the history table itself,
--     avoiding the need to query gold Delta from within a PG view.
--
-- Views created (all in hltv_ml schema):
--   v_player_strength_ratings_history   -- full history with overall rollup
--   v_player_strength_ratings_current   -- latest snapshot per player
--   v_player_strength_ratings_ml_asof   -- prior rating for each (match, player)
-- =============================================================================

-- v_player_strength_ratings_history
-- Identical logic to the Trino version; sources from the published table.
CREATE OR REPLACE VIEW hltv_ml.v_player_strength_ratings_history AS
WITH history_source AS (
    SELECT
        rating_version,
        config_hash,
        match_id,
        match_key,
        match_date,
        match_datetime,
        event_key,
        event_name,
        player_steam_id,
        player_hltv_id,
        player_canonical_name,
        player_identity_status,
        player_name,
        component,
        mu,
        sigma,
        dashboard_rating,
        dashboard_uncertainty,
        conservative_rating,
        history_depth,
        observation_count,
        days_since_update,
        is_provisional,
        last_update_match_datetime,
        source_map_count,
        source_snapshot_row_count
    FROM hltv_ml.player_strength_rating_history
    WHERE rating_version = 'player_strength_v1'
        AND config_hash = '550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e'
        AND player_steam_id IS NOT NULL
        AND match_datetime IS NOT NULL
),
history_rows AS (
SELECT
    rating_version,
    config_hash,
    match_id,
    match_key,
    match_date,
    match_datetime,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    component,
    CAST(mu AS DOUBLE PRECISION) AS mu,
    CAST(sigma AS DOUBLE PRECISION) AS sigma,
    CAST(dashboard_rating AS DOUBLE PRECISION) AS dashboard_rating,
    CAST(dashboard_uncertainty AS DOUBLE PRECISION) AS dashboard_uncertainty,
    CAST(conservative_rating AS DOUBLE PRECISION) AS conservative_rating,
    CAST(history_depth AS BIGINT) AS history_depth,
    CAST(observation_count AS DOUBLE PRECISION) AS observation_count,
    CAST(days_since_update AS DOUBLE PRECISION) AS days_since_update,
    CAST(is_provisional AS BOOLEAN) AS is_provisional,
    CAST(last_update_match_datetime AS TIMESTAMPTZ) AS last_update_match_datetime,
    CAST(source_map_count AS BIGINT) AS source_map_count,
    CAST(source_snapshot_row_count AS BIGINT) AS source_snapshot_row_count
FROM history_source
UNION ALL
SELECT
    rating_version,
    config_hash,
    match_id,
    match_key,
    match_date,
    match_datetime,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    -- Precision-weighted pre-scale z pooling + coverage-aware prior
    -- Design: mu unchanged (fixed configured weights; unbiased).
    --   A precision-weighted-COMPONENT mu variant was TESTED through the harness
    --   (experiments/eval/precision_mu_harness_comparison.py): it was SIGNIFICANTLY
    --   WORSE (retrodictive delta-AUC -0.0028, CI [-0.0057,-0.0001]; Spearman -0.0089),
    --   so fixed-weight mu is kept on evidence, not assertion.
    -- sigma: covariance-aware pooling using measured rho matrix (n=1089).
    -- Missing component: wide-sigma prior (16.666 = 2x initial_sigma) instead of
    --   point-fill at population mean (8.333). This gives low precision (high sigma)
    --   to missing components, correctly widening overall uncertainty.
    --   HEURISTIC: the 2x multiplier is a chosen conservative widening, NOT data-derived.
    -- Rho matrix (Pearson): combat-opening=0.632 (STRONG), combat-trading=0.442,
    --   combat-clutch=0.408, opening-trading=0.419, opening-clutch=0.141,
    --   trading-clutch=0.101; utility near-zero with all (|r|<0.06; combat-utility rho=0).
    'overall' AS component,
    CAST(
        SUM(CASE WHEN history_source.component = 'combat'  THEN 0.500000000000 * COALESCE(history_source.mu, 25.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'opening' THEN 0.200000000000 * COALESCE(history_source.mu, 25.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'trading' THEN 0.150000000000 * COALESCE(history_source.mu, 25.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'utility' THEN 0.050000000000 * COALESCE(history_source.mu, 25.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'clutch'  THEN 0.100000000000 * COALESCE(history_source.mu, 25.0) ELSE 0.0 END)
    AS DOUBLE PRECISION) AS mu,
    -- Covariance-aware sigma: var = w' * Sigma * w where Sigma_ij = rho_ij * sigma_i * sigma_j
    -- Missing component sigma fill: 16.666 (2x initial_sigma = wide/low-precision prior)
    CAST(SQRT(GREATEST(
      -- Diagonal terms: (w_i * sigma_i)^2
        POWER(0.500000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.sigma END), 16.666), 2)
      + POWER(0.200000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666), 2)
      + POWER(0.150000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666), 2)
      + POWER(0.050000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.sigma END), 16.666), 2)
      + POWER(0.100000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.sigma END), 16.666), 2)
      -- Cross-component covariance terms: 2 * w_i * w_j * rho_ij * sigma_i * sigma_j
      -- combat-opening: rho=0.632 (STRONG)
      + 2.0 * 0.500000000000 * 0.200000000000 * 0.632 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666)
      -- combat-trading: rho=0.442
      + 2.0 * 0.500000000000 * 0.150000000000 * 0.442 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666)
      -- combat-clutch: rho=0.408
      + 2.0 * 0.500000000000 * 0.100000000000 * 0.408 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.sigma END), 16.666)
      -- opening-trading: rho=0.419
      + 2.0 * 0.200000000000 * 0.150000000000 * 0.419 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666)
      -- opening-clutch: rho=0.141
      + 2.0 * 0.200000000000 * 0.100000000000 * 0.141 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.sigma END), 16.666)
      -- trading-clutch: rho=0.101
      + 2.0 * 0.150000000000 * 0.100000000000 * 0.101 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.sigma END), 16.666)
      -- utility cross-terms (all |rho|<0.06, included for completeness):
      -- combat-utility: rho=-0.000 (zero, included symbolically)
      -- opening-utility: rho=-0.037
      + 2.0 * 0.200000000000 * 0.050000000000 * (-0.037) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.sigma END), 16.666)
      -- trading-utility: rho=-0.052
      + 2.0 * 0.150000000000 * 0.050000000000 * (-0.052) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.sigma END), 16.666)
      -- clutch-utility: rho=-0.053
      + 2.0 * 0.100000000000 * 0.050000000000 * (-0.053) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.sigma END), 16.666) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.sigma END), 16.666)
    , 0.0)) AS DOUBLE PRECISION) AS sigma,
    CAST(
        SUM(CASE WHEN history_source.component = 'combat'  THEN 0.500000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'opening' THEN 0.200000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'trading' THEN 0.150000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'utility' THEN 0.050000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'clutch'  THEN 0.100000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
    AS DOUBLE PRECISION) AS dashboard_rating,
    -- dashboard_uncertainty = covariance-aware sigma in dashboard units (sigma * 20/8.333)
    -- Missing component dashboard_uncertainty fill: 40.0 (= 2x initial = wide prior)
    CAST(SQRT(GREATEST(
        POWER(0.500000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + POWER(0.200000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + POWER(0.150000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + POWER(0.050000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + POWER(0.100000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + 2.0 * 0.500000000000 * 0.200000000000 * 0.632 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.500000000000 * 0.150000000000 * 0.442 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.500000000000 * 0.100000000000 * 0.408 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.200000000000 * 0.150000000000 * 0.419 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.200000000000 * 0.100000000000 * 0.141 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.150000000000 * 0.100000000000 * 0.101 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.200000000000 * 0.050000000000 * (-0.037) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.150000000000 * 0.050000000000 * (-0.052) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.100000000000 * 0.050000000000 * (-0.053) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.0)
    , 0.0)) AS DOUBLE PRECISION) AS dashboard_uncertainty,
    CAST((
        SUM(CASE WHEN history_source.component = 'combat'  THEN 0.500000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'opening' THEN 0.200000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'trading' THEN 0.150000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'utility' THEN 0.050000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
      + SUM(CASE WHEN history_source.component = 'clutch'  THEN 0.100000000000 * COALESCE(history_source.dashboard_rating, 50.0) ELSE 0.0 END)
    ) - (1.0 * SQRT(GREATEST(
        POWER(0.500000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + POWER(0.200000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + POWER(0.150000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + POWER(0.050000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + POWER(0.100000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0), 2)
      + 2.0 * 0.500000000000 * 0.200000000000 * 0.632 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.500000000000 * 0.150000000000 * 0.442 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.500000000000 * 0.100000000000 * 0.408 * COALESCE(SUM(CASE WHEN history_source.component = 'combat'  THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.200000000000 * 0.150000000000 * 0.419 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.200000000000 * 0.100000000000 * 0.141 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.150000000000 * 0.100000000000 * 0.101 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.200000000000 * 0.050000000000 * (-0.037) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.150000000000 * 0.050000000000 * (-0.052) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.0)
      + 2.0 * 0.100000000000 * 0.050000000000 * (-0.053) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch'  THEN history_source.dashboard_uncertainty END), 40.0) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.0)
    , 0.0))) AS DOUBLE PRECISION) AS conservative_rating,
    CAST(MIN(history_depth) AS BIGINT) AS history_depth,
    CAST(MIN(observation_count) AS DOUBLE PRECISION) AS observation_count,
    CAST(MAX(days_since_update) AS DOUBLE PRECISION) AS days_since_update,
    CASE WHEN MAX(CASE WHEN is_provisional THEN 1 ELSE 0 END) = 1 THEN TRUE ELSE FALSE END AS is_provisional,
    CAST(MIN(last_update_match_datetime) AS TIMESTAMPTZ) AS last_update_match_datetime,
    CAST(MAX(source_map_count) AS BIGINT) AS source_map_count,
    CAST(MAX(source_snapshot_row_count) AS BIGINT) AS source_snapshot_row_count
FROM history_source
WHERE component IN ('combat', 'opening', 'trading', 'utility', 'clutch')
GROUP BY
    rating_version,
    config_hash,
    match_id,
    match_key,
    match_date,
    match_datetime,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name
)
SELECT
    rating_version,
    config_hash,
    match_id,
    match_key,
    match_date,
    match_datetime,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    component,
    mu,
    sigma,
    dashboard_rating,
    dashboard_uncertainty,
    conservative_rating,
    history_depth,
    observation_count,
    days_since_update,
    is_provisional,
    last_update_match_datetime,
    source_map_count,
    source_snapshot_row_count
FROM history_rows;


-- v_player_strength_ratings_current
-- Latest per-player snapshot across all components.
CREATE OR REPLACE VIEW hltv_ml.v_player_strength_ratings_current AS
WITH latest_snapshot_candidates AS (
    SELECT
        player_steam_id,
        match_id,
        match_key,
        match_date,
        match_datetime,
        ROW_NUMBER() OVER (
            PARTITION BY player_steam_id
            ORDER BY
                match_datetime DESC,
                COALESCE(match_key, CAST(match_id AS TEXT)) DESC,
                CAST(match_id AS TEXT) DESC
        ) AS snapshot_rank
    FROM (
        SELECT DISTINCT
            player_steam_id,
            match_id,
            match_key,
            match_date,
            match_datetime
        FROM hltv_ml.v_player_strength_ratings_history
        WHERE component = 'overall'
    ) AS snapshots
),
latest_rows AS (
    SELECT hist.*
    FROM hltv_ml.v_player_strength_ratings_history AS hist
    INNER JOIN latest_snapshot_candidates AS latest
        ON hist.player_steam_id = latest.player_steam_id
        AND hist.match_id = latest.match_id
        AND hist.match_datetime = latest.match_datetime
        AND COALESCE(hist.match_key, '') = COALESCE(latest.match_key, '')
    WHERE latest.snapshot_rank = 1
)
SELECT
    rating_version,
    config_hash,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    match_id AS latest_match_id,
    match_key AS latest_match_key,
    match_date AS latest_match_date,
    match_datetime AS latest_match_datetime,
    event_key AS latest_event_key,
    event_name AS latest_event_name,
    CAST(MAX(CASE WHEN component = 'overall' THEN dashboard_rating END) AS DOUBLE PRECISION) AS overall_rating,
    CAST(MAX(CASE WHEN component = 'overall' THEN dashboard_uncertainty END) AS DOUBLE PRECISION) AS overall_uncertainty,
    CAST(MAX(CASE WHEN component = 'overall' THEN conservative_rating END) AS DOUBLE PRECISION) AS overall_conservative_rating,
    CAST(MAX(CASE WHEN component = 'overall' THEN history_depth END) AS BIGINT) AS overall_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'overall' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS overall_is_provisional,
    CAST(MAX(CASE WHEN component = 'combat' THEN dashboard_rating END) AS DOUBLE PRECISION) AS combat_rating,
    CAST(MAX(CASE WHEN component = 'combat' THEN dashboard_uncertainty END) AS DOUBLE PRECISION) AS combat_uncertainty,
    CAST(MAX(CASE WHEN component = 'combat' THEN conservative_rating END) AS DOUBLE PRECISION) AS combat_conservative_rating,
    CAST(MAX(CASE WHEN component = 'combat' THEN history_depth END) AS BIGINT) AS combat_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'combat' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS combat_is_provisional,
    CAST(MAX(CASE WHEN component = 'opening' THEN dashboard_rating END) AS DOUBLE PRECISION) AS opening_rating,
    CAST(MAX(CASE WHEN component = 'opening' THEN dashboard_uncertainty END) AS DOUBLE PRECISION) AS opening_uncertainty,
    CAST(MAX(CASE WHEN component = 'opening' THEN conservative_rating END) AS DOUBLE PRECISION) AS opening_conservative_rating,
    CAST(MAX(CASE WHEN component = 'opening' THEN history_depth END) AS BIGINT) AS opening_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'opening' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS opening_is_provisional,
    CAST(MAX(CASE WHEN component = 'trading' THEN dashboard_rating END) AS DOUBLE PRECISION) AS trading_rating,
    CAST(MAX(CASE WHEN component = 'trading' THEN dashboard_uncertainty END) AS DOUBLE PRECISION) AS trading_uncertainty,
    CAST(MAX(CASE WHEN component = 'trading' THEN conservative_rating END) AS DOUBLE PRECISION) AS trading_conservative_rating,
    CAST(MAX(CASE WHEN component = 'trading' THEN history_depth END) AS BIGINT) AS trading_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'trading' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS trading_is_provisional,
    CAST(MAX(CASE WHEN component = 'utility' THEN dashboard_rating END) AS DOUBLE PRECISION) AS utility_rating,
    CAST(MAX(CASE WHEN component = 'utility' THEN dashboard_uncertainty END) AS DOUBLE PRECISION) AS utility_uncertainty,
    CAST(MAX(CASE WHEN component = 'utility' THEN conservative_rating END) AS DOUBLE PRECISION) AS utility_conservative_rating,
    CAST(MAX(CASE WHEN component = 'utility' THEN history_depth END) AS BIGINT) AS utility_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'utility' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS utility_is_provisional,
    CAST(MAX(CASE WHEN component = 'clutch' THEN dashboard_rating END) AS DOUBLE PRECISION) AS clutch_rating,
    CAST(MAX(CASE WHEN component = 'clutch' THEN dashboard_uncertainty END) AS DOUBLE PRECISION) AS clutch_uncertainty,
    CAST(MAX(CASE WHEN component = 'clutch' THEN conservative_rating END) AS DOUBLE PRECISION) AS clutch_conservative_rating,
    CAST(MAX(CASE WHEN component = 'clutch' THEN history_depth END) AS BIGINT) AS clutch_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'clutch' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS clutch_is_provisional,
    CAST(MAX(CASE WHEN component = 'sniping' THEN dashboard_rating END) AS DOUBLE PRECISION) AS sniping_rating,
    CAST(MAX(CASE WHEN component = 'sniping' THEN dashboard_uncertainty END) AS DOUBLE PRECISION) AS sniping_uncertainty,
    CAST(MAX(CASE WHEN component = 'sniping' THEN conservative_rating END) AS DOUBLE PRECISION) AS sniping_conservative_rating,
    CAST(MAX(CASE WHEN component = 'sniping' THEN history_depth END) AS BIGINT) AS sniping_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'sniping' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS sniping_is_provisional
FROM latest_rows
GROUP BY
    rating_version,
    config_hash,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    match_id,
    match_key,
    match_date,
    match_datetime,
    event_key,
    event_name;


-- v_player_strength_ratings_current_ranked
-- Leaderboard view: established (non-provisional) players only, ordered by
-- conservative_rating DESC.  This is the correct default display surface.
--
-- Design: thin wrapper over v_player_strength_ratings_current so the base view
-- stays unchanged and existing consumers that need provisional rows are unaffected.
-- overall_is_provisional = false guarantees 0 provisional rows in the output.
-- ORDER BY is baked into the view definition so callers get the correct rank
-- without needing to add their own ORDER BY; player_steam_id is a deterministic
-- tiebreaker so equal conservative_rating values get a stable order.
CREATE OR REPLACE VIEW hltv_ml.v_player_strength_ratings_current_ranked AS
SELECT *
FROM hltv_ml.v_player_strength_ratings_current
WHERE overall_is_provisional = false
ORDER BY overall_conservative_rating DESC NULLS LAST, player_steam_id;


-- v_player_strength_ratings_ml_asof
-- For each (match, player) row in the published history, provide the prior
-- rating snapshot (the most recent history snapshot strictly before this match).
-- This is the ML feature view: for training/inference, use prior_* columns as
-- features representing player strength entering a match.
--
-- NOTE: Unlike the Trino version which joined to main.gold.gold_match_player_summary
-- (Delta via Trino), this Postgres version is self-contained: it derives match context
-- directly from the published history table.  This is correct for the ML use case
-- because the history table has one row per (player, match, component), so the
-- distinct (match, player) set is the same as what would come from gold_match_player_summary
-- after rejected_map filtering.
CREATE OR REPLACE VIEW hltv_ml.v_player_strength_ratings_ml_asof AS
WITH all_match_players AS (
    -- Distinct (player, match) pairs from the published rating history
    -- These are all match-player observations that passed rejected_map filtering
    SELECT DISTINCT
        'player_strength_v1' AS rating_version,
        '550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e' AS config_hash,
        h.match_id,
        h.match_key,
        h.match_date,
        h.match_datetime,
        h.event_key,
        h.event_name,
        h.player_steam_id,
        h.player_hltv_id,
        h.player_canonical_name,
        h.player_identity_status,
        h.player_name
    FROM hltv_ml.player_strength_rating_history AS h
    WHERE h.rating_version = 'player_strength_v1'
        AND h.config_hash = '550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e'
        AND h.player_steam_id IS NOT NULL
        AND h.match_datetime IS NOT NULL
),
prior_snapshot_candidates AS (
    SELECT
        amp.match_id,
        amp.player_steam_id,
        amp.match_datetime,
        prior.match_id AS prior_match_id,
        prior.match_key AS prior_match_key,
        prior.match_date AS prior_match_date,
        prior.match_datetime AS prior_match_datetime,
        ROW_NUMBER() OVER (
            PARTITION BY amp.match_id, amp.player_steam_id
            ORDER BY
                prior.match_datetime DESC,
                COALESCE(prior.match_key, CAST(prior.match_id AS TEXT)) DESC,
                CAST(prior.match_id AS TEXT) DESC
        ) AS prior_snapshot_rank
    FROM all_match_players AS amp
    LEFT JOIN (
        SELECT DISTINCT
            player_steam_id,
            match_id,
            match_key,
            match_date,
            match_datetime
        FROM hltv_ml.v_player_strength_ratings_history
        WHERE component = 'overall'
    ) AS prior
        ON prior.player_steam_id = amp.player_steam_id
        AND prior.match_datetime < amp.match_datetime
        AND prior.match_id <> amp.match_id
),
latest_prior_snapshot AS (
    SELECT
        match_id,
        player_steam_id,
        prior_match_id,
        prior_match_key,
        prior_match_date,
        prior_match_datetime
    FROM prior_snapshot_candidates
    WHERE prior_snapshot_rank = 1
),
current_with_prior AS (
    SELECT
        amp.rating_version,
        amp.config_hash,
        amp.match_id,
        amp.match_key,
        amp.match_date,
        amp.match_datetime,
        amp.event_key,
        amp.event_name,
        amp.player_steam_id,
        amp.player_hltv_id,
        amp.player_canonical_name,
        amp.player_identity_status,
        amp.player_name,
        lps.prior_match_id,
        lps.prior_match_key,
        lps.prior_match_date,
        lps.prior_match_datetime,
        prior_hist.component,
        prior_hist.mu,
        prior_hist.sigma,
        prior_hist.history_depth,
        prior_hist.observation_count,
        prior_hist.last_update_match_datetime
    FROM all_match_players AS amp
    LEFT JOIN latest_prior_snapshot AS lps
        ON lps.match_id = amp.match_id
        AND lps.player_steam_id = amp.player_steam_id
    LEFT JOIN hltv_ml.v_player_strength_ratings_history AS prior_hist
        ON prior_hist.player_steam_id = amp.player_steam_id
        AND prior_hist.match_id = lps.prior_match_id
        AND prior_hist.match_datetime = lps.prior_match_datetime
        AND COALESCE(prior_hist.match_key, '') = COALESCE(lps.prior_match_key, '')
)
SELECT
    rating_version,
    config_hash,
    match_id,
    match_key,
    match_date,
    match_datetime,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    prior_match_id AS prior_rating_match_id,
    prior_match_key AS prior_rating_match_key,
    prior_match_date AS prior_rating_match_date,
    prior_match_datetime AS prior_rating_match_datetime,
    CAST(COALESCE(MAX(CASE WHEN component = 'overall' THEN mu END), 25.0) AS DOUBLE PRECISION) AS overall_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN component = 'overall' THEN sigma END), 8.333) AS DOUBLE PRECISION) AS overall_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN component = 'overall' THEN history_depth END), 0) AS BIGINT) AS overall_history_depth,
    CAST(
        CASE WHEN MAX(CASE WHEN component = 'overall' THEN last_update_match_datetime END) IS NULL
             THEN NULL
             ELSE EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'overall' THEN last_update_match_datetime END))) / 86400.0
        END AS DOUBLE PRECISION
    ) AS overall_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'overall' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS overall_rating_missing,
    CASE
        WHEN MAX(CASE WHEN component = 'overall' THEN last_update_match_datetime END) IS NULL THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'overall' THEN history_depth END), 0) < 15 THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'overall' THEN observation_count END), 0.0) < 200.0 THEN TRUE
        WHEN (EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'overall' THEN last_update_match_datetime END))) / 86400.0) > 45.0 THEN TRUE
        ELSE FALSE
    END AS overall_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN component = 'combat' THEN mu END), 25.0) AS DOUBLE PRECISION) AS combat_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN component = 'combat' THEN sigma END), 8.333) AS DOUBLE PRECISION) AS combat_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN component = 'combat' THEN history_depth END), 0) AS BIGINT) AS combat_history_depth,
    CAST(
        CASE WHEN MAX(CASE WHEN component = 'combat' THEN last_update_match_datetime END) IS NULL
             THEN NULL
             ELSE EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'combat' THEN last_update_match_datetime END))) / 86400.0
        END AS DOUBLE PRECISION
    ) AS combat_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'combat' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS combat_rating_missing,
    CASE
        WHEN MAX(CASE WHEN component = 'combat' THEN last_update_match_datetime END) IS NULL THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'combat' THEN history_depth END), 0) < 15 THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'combat' THEN observation_count END), 0.0) < 200.0 THEN TRUE
        WHEN (EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'combat' THEN last_update_match_datetime END))) / 86400.0) > 45.0 THEN TRUE
        ELSE FALSE
    END AS combat_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN component = 'opening' THEN mu END), 25.0) AS DOUBLE PRECISION) AS opening_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN component = 'opening' THEN sigma END), 8.333) AS DOUBLE PRECISION) AS opening_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN component = 'opening' THEN history_depth END), 0) AS BIGINT) AS opening_history_depth,
    CAST(
        CASE WHEN MAX(CASE WHEN component = 'opening' THEN last_update_match_datetime END) IS NULL
             THEN NULL
             ELSE EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'opening' THEN last_update_match_datetime END))) / 86400.0
        END AS DOUBLE PRECISION
    ) AS opening_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'opening' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS opening_rating_missing,
    CASE
        WHEN MAX(CASE WHEN component = 'opening' THEN last_update_match_datetime END) IS NULL THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'opening' THEN history_depth END), 0) < 15 THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'opening' THEN observation_count END), 0.0) < 200.0 THEN TRUE
        WHEN (EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'opening' THEN last_update_match_datetime END))) / 86400.0) > 45.0 THEN TRUE
        ELSE FALSE
    END AS opening_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN component = 'trading' THEN mu END), 25.0) AS DOUBLE PRECISION) AS trading_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN component = 'trading' THEN sigma END), 8.333) AS DOUBLE PRECISION) AS trading_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN component = 'trading' THEN history_depth END), 0) AS BIGINT) AS trading_history_depth,
    CAST(
        CASE WHEN MAX(CASE WHEN component = 'trading' THEN last_update_match_datetime END) IS NULL
             THEN NULL
             ELSE EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'trading' THEN last_update_match_datetime END))) / 86400.0
        END AS DOUBLE PRECISION
    ) AS trading_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'trading' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS trading_rating_missing,
    CASE
        WHEN MAX(CASE WHEN component = 'trading' THEN last_update_match_datetime END) IS NULL THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'trading' THEN history_depth END), 0) < 15 THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'trading' THEN observation_count END), 0.0) < 200.0 THEN TRUE
        WHEN (EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'trading' THEN last_update_match_datetime END))) / 86400.0) > 45.0 THEN TRUE
        ELSE FALSE
    END AS trading_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN component = 'utility' THEN mu END), 25.0) AS DOUBLE PRECISION) AS utility_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN component = 'utility' THEN sigma END), 8.333) AS DOUBLE PRECISION) AS utility_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN component = 'utility' THEN history_depth END), 0) AS BIGINT) AS utility_history_depth,
    CAST(
        CASE WHEN MAX(CASE WHEN component = 'utility' THEN last_update_match_datetime END) IS NULL
             THEN NULL
             ELSE EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'utility' THEN last_update_match_datetime END))) / 86400.0
        END AS DOUBLE PRECISION
    ) AS utility_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'utility' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS utility_rating_missing,
    CASE
        WHEN MAX(CASE WHEN component = 'utility' THEN last_update_match_datetime END) IS NULL THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'utility' THEN history_depth END), 0) < 15 THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'utility' THEN observation_count END), 0.0) < 200.0 THEN TRUE
        WHEN (EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'utility' THEN last_update_match_datetime END))) / 86400.0) > 45.0 THEN TRUE
        ELSE FALSE
    END AS utility_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN component = 'clutch' THEN mu END), 25.0) AS DOUBLE PRECISION) AS clutch_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN component = 'clutch' THEN sigma END), 8.333) AS DOUBLE PRECISION) AS clutch_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN component = 'clutch' THEN history_depth END), 0) AS BIGINT) AS clutch_history_depth,
    CAST(
        CASE WHEN MAX(CASE WHEN component = 'clutch' THEN last_update_match_datetime END) IS NULL
             THEN NULL
             ELSE EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'clutch' THEN last_update_match_datetime END))) / 86400.0
        END AS DOUBLE PRECISION
    ) AS clutch_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'clutch' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS clutch_rating_missing,
    CASE
        WHEN MAX(CASE WHEN component = 'clutch' THEN last_update_match_datetime END) IS NULL THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'clutch' THEN history_depth END), 0) < 15 THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'clutch' THEN observation_count END), 0.0) < 200.0 THEN TRUE
        WHEN (EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'clutch' THEN last_update_match_datetime END))) / 86400.0) > 45.0 THEN TRUE
        ELSE FALSE
    END AS clutch_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN component = 'sniping' THEN mu END), 25.0) AS DOUBLE PRECISION) AS sniping_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN component = 'sniping' THEN sigma END), 8.333) AS DOUBLE PRECISION) AS sniping_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN component = 'sniping' THEN history_depth END), 0) AS BIGINT) AS sniping_history_depth,
    CAST(
        CASE WHEN MAX(CASE WHEN component = 'sniping' THEN last_update_match_datetime END) IS NULL
             THEN NULL
             ELSE EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'sniping' THEN last_update_match_datetime END))) / 86400.0
        END AS DOUBLE PRECISION
    ) AS sniping_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'sniping' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS sniping_rating_missing,
    CASE
        WHEN MAX(CASE WHEN component = 'sniping' THEN last_update_match_datetime END) IS NULL THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'sniping' THEN history_depth END), 0) < 15 THEN TRUE
        WHEN COALESCE(MAX(CASE WHEN component = 'sniping' THEN observation_count END), 0.0) < 200.0 THEN TRUE
        WHEN (EXTRACT(EPOCH FROM (match_datetime - MAX(CASE WHEN component = 'sniping' THEN last_update_match_datetime END))) / 86400.0) > 45.0 THEN TRUE
        ELSE FALSE
    END AS sniping_is_provisional
FROM current_with_prior
GROUP BY
    rating_version,
    config_hash,
    match_id,
    match_key,
    match_date,
    match_datetime,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    prior_match_id,
    prior_match_key,
    prior_match_date,
    prior_match_datetime;
