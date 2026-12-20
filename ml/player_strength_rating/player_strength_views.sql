CREATE SCHEMA IF NOT EXISTS hltv_ml;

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
    FROM main.hltv_ml.player_strength_rating_history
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
    CAST(mu AS DOUBLE) AS mu,
    CAST(sigma AS DOUBLE) AS sigma,
    CAST(dashboard_rating AS DOUBLE) AS dashboard_rating,
    CAST(dashboard_uncertainty AS DOUBLE) AS dashboard_uncertainty,
    CAST(conservative_rating AS DOUBLE) AS conservative_rating,
    CAST(history_depth AS BIGINT) AS history_depth,
    CAST(observation_count AS DOUBLE) AS observation_count,
    CAST(days_since_update AS DOUBLE) AS days_since_update,
    CAST(is_provisional AS BOOLEAN) AS is_provisional,
    CAST(last_update_match_datetime AS TIMESTAMP WITH TIME ZONE) AS last_update_match_datetime,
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
    'overall' AS component,
    CAST(SUM(CASE WHEN history_source.component = 'combat' THEN 0.500000000000 * COALESCE(history_source.mu, 25.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'opening' THEN 0.200000000000 * COALESCE(history_source.mu, 25.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'trading' THEN 0.150000000000 * COALESCE(history_source.mu, 25.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'utility' THEN 0.050000000000 * COALESCE(history_source.mu, 25.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'clutch' THEN 0.100000000000 * COALESCE(history_source.mu, 25.000000000000) ELSE 0.0 END) AS DOUBLE) AS mu,
    CAST(SQRT(GREATEST(
      POW(0.500000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.sigma END), 16.666000000000), 2)
      + POW(0.200000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666000000000), 2)
      + POW(0.150000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666000000000), 2)
      + POW(0.050000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.sigma END), 16.666000000000), 2)
      + POW(0.100000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.sigma END), 16.666000000000), 2)
      + 0.126400000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666000000000)
      + 0.066300000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666000000000)
      + 0.040800000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.sigma END), 16.666000000000)
      + 0.025140000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666000000000)
      + -0.000740000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.sigma END), 16.666000000000)
      + 0.005640000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.sigma END), 16.666000000000)
      + -0.000780000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.sigma END), 16.666000000000)
      + 0.003030000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.sigma END), 16.666000000000)
      + -0.000530000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.sigma END), 16.666000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.sigma END), 16.666000000000)
      , 0.0)) AS DOUBLE) AS sigma,
    CAST(SUM(CASE WHEN history_source.component = 'combat' THEN 0.500000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'opening' THEN 0.200000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'trading' THEN 0.150000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'utility' THEN 0.050000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'clutch' THEN 0.100000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) AS DOUBLE) AS dashboard_rating,
    CAST(SQRT(GREATEST(
      POW(0.500000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + POW(0.200000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + POW(0.150000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + POW(0.050000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + POW(0.100000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + 0.126400000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.066300000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.040800000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.025140000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + -0.000740000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.005640000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + -0.000780000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.003030000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + -0.000530000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      , 0.0)) AS DOUBLE) AS dashboard_uncertainty,
    CAST((SUM(CASE WHEN history_source.component = 'combat' THEN 0.500000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'opening' THEN 0.200000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'trading' THEN 0.150000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'utility' THEN 0.050000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END) + SUM(CASE WHEN history_source.component = 'clutch' THEN 0.100000000000 * COALESCE(history_source.dashboard_rating, 50.000000000000) ELSE 0.0 END)) - (1.000000000000 * (SQRT(GREATEST(
      POW(0.500000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + POW(0.200000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + POW(0.150000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + POW(0.050000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + POW(0.100000000000 * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000), 2)
      + 0.126400000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.066300000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.040800000000 * COALESCE(SUM(CASE WHEN history_source.component = 'combat' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.025140000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + -0.000740000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.005640000000 * COALESCE(SUM(CASE WHEN history_source.component = 'opening' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + -0.000780000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + 0.003030000000 * COALESCE(SUM(CASE WHEN history_source.component = 'trading' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      + -0.000530000000 * COALESCE(SUM(CASE WHEN history_source.component = 'utility' THEN history_source.dashboard_uncertainty END), 40.000000000000) * COALESCE(SUM(CASE WHEN history_source.component = 'clutch' THEN history_source.dashboard_uncertainty END), 40.000000000000)
      , 0.0)))) AS DOUBLE) AS conservative_rating,
    CAST(MIN(history_depth) AS BIGINT) AS history_depth,
    CAST(MIN(observation_count) AS DOUBLE) AS observation_count,
    CAST(MAX(days_since_update) AS DOUBLE) AS days_since_update,
    CASE WHEN MAX(CASE WHEN is_provisional THEN 1 ELSE 0 END) = 1 THEN TRUE ELSE FALSE END AS is_provisional,
    CAST(MIN(last_update_match_datetime) AS TIMESTAMP WITH TIME ZONE) AS last_update_match_datetime,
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
                COALESCE(match_key, CAST(match_id AS VARCHAR)) DESC,
                CAST(match_id AS VARCHAR) DESC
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
    CAST(MAX(CASE WHEN component = 'overall' THEN dashboard_rating END) AS DOUBLE) AS overall_rating,
    CAST(MAX(CASE WHEN component = 'overall' THEN dashboard_uncertainty END) AS DOUBLE) AS overall_uncertainty,
    CAST(MAX(CASE WHEN component = 'overall' THEN conservative_rating END) AS DOUBLE) AS overall_conservative_rating,
    CAST(MAX(CASE WHEN component = 'overall' THEN history_depth END) AS BIGINT) AS overall_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'overall' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS overall_is_provisional,
    CAST(MAX(CASE WHEN component = 'combat' THEN dashboard_rating END) AS DOUBLE) AS combat_rating,
    CAST(MAX(CASE WHEN component = 'combat' THEN dashboard_uncertainty END) AS DOUBLE) AS combat_uncertainty,
    CAST(MAX(CASE WHEN component = 'combat' THEN conservative_rating END) AS DOUBLE) AS combat_conservative_rating,
    CAST(MAX(CASE WHEN component = 'combat' THEN history_depth END) AS BIGINT) AS combat_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'combat' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS combat_is_provisional,
    CAST(MAX(CASE WHEN component = 'opening' THEN dashboard_rating END) AS DOUBLE) AS opening_rating,
    CAST(MAX(CASE WHEN component = 'opening' THEN dashboard_uncertainty END) AS DOUBLE) AS opening_uncertainty,
    CAST(MAX(CASE WHEN component = 'opening' THEN conservative_rating END) AS DOUBLE) AS opening_conservative_rating,
    CAST(MAX(CASE WHEN component = 'opening' THEN history_depth END) AS BIGINT) AS opening_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'opening' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS opening_is_provisional,
    CAST(MAX(CASE WHEN component = 'trading' THEN dashboard_rating END) AS DOUBLE) AS trading_rating,
    CAST(MAX(CASE WHEN component = 'trading' THEN dashboard_uncertainty END) AS DOUBLE) AS trading_uncertainty,
    CAST(MAX(CASE WHEN component = 'trading' THEN conservative_rating END) AS DOUBLE) AS trading_conservative_rating,
    CAST(MAX(CASE WHEN component = 'trading' THEN history_depth END) AS BIGINT) AS trading_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'trading' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS trading_is_provisional,
    CAST(MAX(CASE WHEN component = 'utility' THEN dashboard_rating END) AS DOUBLE) AS utility_rating,
    CAST(MAX(CASE WHEN component = 'utility' THEN dashboard_uncertainty END) AS DOUBLE) AS utility_uncertainty,
    CAST(MAX(CASE WHEN component = 'utility' THEN conservative_rating END) AS DOUBLE) AS utility_conservative_rating,
    CAST(MAX(CASE WHEN component = 'utility' THEN history_depth END) AS BIGINT) AS utility_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'utility' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS utility_is_provisional,
    CAST(MAX(CASE WHEN component = 'clutch' THEN dashboard_rating END) AS DOUBLE) AS clutch_rating,
    CAST(MAX(CASE WHEN component = 'clutch' THEN dashboard_uncertainty END) AS DOUBLE) AS clutch_uncertainty,
    CAST(MAX(CASE WHEN component = 'clutch' THEN conservative_rating END) AS DOUBLE) AS clutch_conservative_rating,
    CAST(MAX(CASE WHEN component = 'clutch' THEN history_depth END) AS BIGINT) AS clutch_history_depth,
    CASE WHEN COALESCE(MAX(CASE WHEN component = 'clutch' AND is_provisional THEN 1 ELSE 0 END), 0) = 1 THEN TRUE ELSE FALSE END AS clutch_is_provisional,
    CAST(MAX(CASE WHEN component = 'sniping' THEN dashboard_rating END) AS DOUBLE) AS sniping_rating,
    CAST(MAX(CASE WHEN component = 'sniping' THEN dashboard_uncertainty END) AS DOUBLE) AS sniping_uncertainty,
    CAST(MAX(CASE WHEN component = 'sniping' THEN conservative_rating END) AS DOUBLE) AS sniping_conservative_rating,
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

CREATE OR REPLACE VIEW hltv_ml.v_player_strength_ratings_ml_asof AS
WITH rejected_maps AS (
    SELECT DISTINCT
        rm.match_id,
        rm.map_partition
    FROM main.logs.gold_rejected_maps AS rm
),
current_rows AS (
    SELECT
        'player_strength_v1' AS rating_version,
        '550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e' AS config_hash,
        mps.match_id,
        mps.map_partition,
        mps.match_key,
        mps.match_date,
        mps.match_datetime,
        mps.map_name,
        mps.event_key,
        mps.event_name,
        mps.player_steam_id,
        mps.player_hltv_id,
        mps.player_canonical_name,
        mps.player_identity_status,
        mps.player_name,
        mps.player_team_hltv_id,
        CASE
            WHEN mps.player_team_hltv_id = mps.team1_hltv_id THEN mps.team1_name
            WHEN mps.player_team_hltv_id = mps.team2_hltv_id THEN mps.team2_name
            ELSE CAST(NULL AS VARCHAR)
        END AS player_team_name,
        CASE
            WHEN mps.player_team_hltv_id = mps.team1_hltv_id THEN mps.team2_hltv_id
            WHEN mps.player_team_hltv_id = mps.team2_hltv_id THEN mps.team1_hltv_id
            ELSE CAST(NULL AS BIGINT)
        END AS opponent_team_hltv_id,
        CASE
            WHEN mps.player_team_hltv_id = mps.team1_hltv_id THEN mps.team2_name
            WHEN mps.player_team_hltv_id = mps.team2_hltv_id THEN mps.team1_name
            ELSE CAST(NULL AS VARCHAR)
        END AS opponent_team_name
    FROM main.gold.gold_match_player_summary AS mps
    WHERE mps.player_steam_id IS NOT NULL
        AND mps.match_datetime IS NOT NULL
        AND NOT EXISTS (
            SELECT 1
            FROM rejected_maps AS rm
            WHERE rm.match_id = mps.match_id
                AND rm.map_partition = mps.map_partition
        )
),
prior_snapshot_candidates AS (
    SELECT
        current_rows.match_id,
        current_rows.map_partition,
        current_rows.player_steam_id,
        prior_snapshots.match_id AS prior_match_id,
        prior_snapshots.match_key AS prior_match_key,
        prior_snapshots.match_date AS prior_match_date,
        prior_snapshots.match_datetime AS prior_match_datetime,
        ROW_NUMBER() OVER (
            PARTITION BY
                current_rows.match_id,
                current_rows.map_partition,
                current_rows.player_steam_id
            ORDER BY
                prior_snapshots.match_datetime DESC,
                COALESCE(prior_snapshots.match_key, CAST(prior_snapshots.match_id AS VARCHAR)) DESC,
                CAST(prior_snapshots.match_id AS VARCHAR) DESC
        ) AS prior_snapshot_rank
    FROM current_rows
    LEFT JOIN (
        SELECT DISTINCT
            player_steam_id,
            match_id,
            match_key,
            match_date,
            match_datetime
        FROM hltv_ml.v_player_strength_ratings_history
        WHERE component = 'overall'
    ) AS prior_snapshots
        ON prior_snapshots.player_steam_id = current_rows.player_steam_id
        AND prior_snapshots.match_datetime < current_rows.match_datetime
        AND prior_snapshots.match_id <> current_rows.match_id
),
latest_prior_snapshot AS (
    SELECT
        match_id,
        map_partition,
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
        current_rows.rating_version,
        current_rows.config_hash,
        current_rows.match_id,
        current_rows.map_partition,
        current_rows.match_key,
        current_rows.match_date,
        current_rows.match_datetime,
        current_rows.map_name,
        current_rows.event_key,
        current_rows.event_name,
        current_rows.player_steam_id,
        current_rows.player_hltv_id,
        current_rows.player_canonical_name,
        current_rows.player_identity_status,
        current_rows.player_name,
        current_rows.player_team_hltv_id,
        current_rows.player_team_name,
        current_rows.opponent_team_hltv_id,
        current_rows.opponent_team_name,
        latest_prior_snapshot.prior_match_id,
        latest_prior_snapshot.prior_match_key,
        latest_prior_snapshot.prior_match_date,
        latest_prior_snapshot.prior_match_datetime,
        prior.component,
        prior.mu,
        prior.sigma,
        prior.history_depth,
        prior.observation_count,
        prior.last_update_match_datetime
    FROM current_rows
    LEFT JOIN latest_prior_snapshot
        ON latest_prior_snapshot.match_id = current_rows.match_id
        AND latest_prior_snapshot.map_partition = current_rows.map_partition
        AND latest_prior_snapshot.player_steam_id = current_rows.player_steam_id
    LEFT JOIN hltv_ml.v_player_strength_ratings_history AS prior
        ON prior.player_steam_id = current_rows.player_steam_id
        AND prior.match_id = latest_prior_snapshot.prior_match_id
        AND prior.match_datetime = latest_prior_snapshot.prior_match_datetime
        AND COALESCE(prior.match_key, '') = COALESCE(latest_prior_snapshot.prior_match_key, '')
)
SELECT
    rating_version,
    config_hash,
    match_id,
    map_partition,
    match_key,
    match_date,
    match_datetime,
    map_name,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    player_team_hltv_id,
    player_team_name,
    opponent_team_hltv_id,
    opponent_team_name,
    prior_match_id AS prior_rating_match_id,
    prior_match_key AS prior_rating_match_key,
    prior_match_date AS prior_rating_match_date,
    prior_match_datetime AS prior_rating_match_datetime,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'overall' THEN prior.mu END), 25.000000000000) AS DOUBLE) AS overall_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'overall' THEN prior.sigma END), 8.333000000000) AS DOUBLE) AS overall_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'overall' THEN prior.history_depth END), 0) AS BIGINT) AS overall_history_depth,
    CAST(CASE WHEN MAX(CASE WHEN prior.component = 'overall' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'overall' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END AS DOUBLE) AS overall_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN prior.component = 'overall' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS overall_rating_missing,
    CASE WHEN MAX(CASE WHEN prior.component = 'overall' THEN prior.last_update_match_datetime END) IS NULL THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'overall' THEN prior.history_depth END), 0) < 15 THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'overall' THEN prior.observation_count END), 0.0) < 200.000000000000 THEN TRUE WHEN (CASE WHEN MAX(CASE WHEN prior.component = 'overall' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'overall' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END) > 45.000000000000 THEN TRUE ELSE FALSE END AS overall_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'combat' THEN prior.mu END), 25.000000000000) AS DOUBLE) AS combat_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'combat' THEN prior.sigma END), 8.333000000000) AS DOUBLE) AS combat_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'combat' THEN prior.history_depth END), 0) AS BIGINT) AS combat_history_depth,
    CAST(CASE WHEN MAX(CASE WHEN prior.component = 'combat' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'combat' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END AS DOUBLE) AS combat_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN prior.component = 'combat' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS combat_rating_missing,
    CASE WHEN MAX(CASE WHEN prior.component = 'combat' THEN prior.last_update_match_datetime END) IS NULL THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'combat' THEN prior.history_depth END), 0) < 15 THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'combat' THEN prior.observation_count END), 0.0) < 200.000000000000 THEN TRUE WHEN (CASE WHEN MAX(CASE WHEN prior.component = 'combat' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'combat' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END) > 45.000000000000 THEN TRUE ELSE FALSE END AS combat_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'opening' THEN prior.mu END), 25.000000000000) AS DOUBLE) AS opening_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'opening' THEN prior.sigma END), 8.333000000000) AS DOUBLE) AS opening_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'opening' THEN prior.history_depth END), 0) AS BIGINT) AS opening_history_depth,
    CAST(CASE WHEN MAX(CASE WHEN prior.component = 'opening' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'opening' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END AS DOUBLE) AS opening_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN prior.component = 'opening' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS opening_rating_missing,
    CASE WHEN MAX(CASE WHEN prior.component = 'opening' THEN prior.last_update_match_datetime END) IS NULL THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'opening' THEN prior.history_depth END), 0) < 15 THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'opening' THEN prior.observation_count END), 0.0) < 200.000000000000 THEN TRUE WHEN (CASE WHEN MAX(CASE WHEN prior.component = 'opening' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'opening' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END) > 45.000000000000 THEN TRUE ELSE FALSE END AS opening_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'trading' THEN prior.mu END), 25.000000000000) AS DOUBLE) AS trading_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'trading' THEN prior.sigma END), 8.333000000000) AS DOUBLE) AS trading_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'trading' THEN prior.history_depth END), 0) AS BIGINT) AS trading_history_depth,
    CAST(CASE WHEN MAX(CASE WHEN prior.component = 'trading' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'trading' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END AS DOUBLE) AS trading_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN prior.component = 'trading' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS trading_rating_missing,
    CASE WHEN MAX(CASE WHEN prior.component = 'trading' THEN prior.last_update_match_datetime END) IS NULL THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'trading' THEN prior.history_depth END), 0) < 15 THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'trading' THEN prior.observation_count END), 0.0) < 200.000000000000 THEN TRUE WHEN (CASE WHEN MAX(CASE WHEN prior.component = 'trading' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'trading' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END) > 45.000000000000 THEN TRUE ELSE FALSE END AS trading_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'utility' THEN prior.mu END), 25.000000000000) AS DOUBLE) AS utility_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'utility' THEN prior.sigma END), 8.333000000000) AS DOUBLE) AS utility_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'utility' THEN prior.history_depth END), 0) AS BIGINT) AS utility_history_depth,
    CAST(CASE WHEN MAX(CASE WHEN prior.component = 'utility' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'utility' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END AS DOUBLE) AS utility_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN prior.component = 'utility' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS utility_rating_missing,
    CASE WHEN MAX(CASE WHEN prior.component = 'utility' THEN prior.last_update_match_datetime END) IS NULL THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'utility' THEN prior.history_depth END), 0) < 15 THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'utility' THEN prior.observation_count END), 0.0) < 200.000000000000 THEN TRUE WHEN (CASE WHEN MAX(CASE WHEN prior.component = 'utility' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'utility' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END) > 45.000000000000 THEN TRUE ELSE FALSE END AS utility_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'clutch' THEN prior.mu END), 25.000000000000) AS DOUBLE) AS clutch_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'clutch' THEN prior.sigma END), 8.333000000000) AS DOUBLE) AS clutch_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'clutch' THEN prior.history_depth END), 0) AS BIGINT) AS clutch_history_depth,
    CAST(CASE WHEN MAX(CASE WHEN prior.component = 'clutch' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'clutch' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END AS DOUBLE) AS clutch_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN prior.component = 'clutch' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS clutch_rating_missing,
    CASE WHEN MAX(CASE WHEN prior.component = 'clutch' THEN prior.last_update_match_datetime END) IS NULL THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'clutch' THEN prior.history_depth END), 0) < 15 THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'clutch' THEN prior.observation_count END), 0.0) < 200.000000000000 THEN TRUE WHEN (CASE WHEN MAX(CASE WHEN prior.component = 'clutch' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'clutch' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END) > 45.000000000000 THEN TRUE ELSE FALSE END AS clutch_is_provisional,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'sniping' THEN prior.mu END), 25.000000000000) AS DOUBLE) AS sniping_prior_mu,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'sniping' THEN prior.sigma END), 8.333000000000) AS DOUBLE) AS sniping_prior_sigma,
    CAST(COALESCE(MAX(CASE WHEN prior.component = 'sniping' THEN prior.history_depth END), 0) AS BIGINT) AS sniping_history_depth,
    CAST(CASE WHEN MAX(CASE WHEN prior.component = 'sniping' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'sniping' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END AS DOUBLE) AS sniping_days_since_update,
    CASE WHEN COALESCE(MAX(CASE WHEN prior.component = 'sniping' THEN 1 ELSE 0 END), 0) = 1 THEN FALSE ELSE TRUE END AS sniping_rating_missing,
    CASE WHEN MAX(CASE WHEN prior.component = 'sniping' THEN prior.last_update_match_datetime END) IS NULL THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'sniping' THEN prior.history_depth END), 0) < 15 THEN TRUE WHEN COALESCE(MAX(CASE WHEN prior.component = 'sniping' THEN prior.observation_count END), 0.0) < 200.000000000000 THEN TRUE WHEN (CASE WHEN MAX(CASE WHEN prior.component = 'sniping' THEN prior.last_update_match_datetime END) IS NULL THEN CAST(NULL AS DOUBLE) ELSE CAST(date_diff('second', MAX(CASE WHEN prior.component = 'sniping' THEN prior.last_update_match_datetime END), prior.match_datetime) AS DOUBLE) / 86400.0 END) > 45.000000000000 THEN TRUE ELSE FALSE END AS sniping_is_provisional
FROM current_with_prior AS prior
GROUP BY
    rating_version,
    config_hash,
    match_id,
    map_partition,
    match_key,
    match_date,
    match_datetime,
    map_name,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    player_team_hltv_id,
    player_team_name,
    opponent_team_hltv_id,
    opponent_team_name,
    prior_match_id,
    prior_match_key,
    prior_match_date,
    prior_match_datetime;
