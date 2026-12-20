-- =============================================================================
-- Optional Gold Power BI Sniper Semantic Views
-- =============================================================================
-- Requires governed sniper feature objects in main.gold_ml. Deploy after the
-- core gold_powerbi_views.sql path when sniper features are available locally.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS main.gold_powerbi;

-- -----------------------------------------------------------------------------
-- Sniper player-map feature mart.
-- Grain: (match_id, map_partition, player_steam_id)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_player_map_features AS
SELECT
  CAST(mps.match_id AS varchar) AS match_id,
  CAST(mps.map_partition AS INT) AS map_partition,
  CAST(mps.match_key AS varchar) AS match_key,
  CAST(mps.match_date AS DATE) AS match_date,
  CAST(mps.match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(mps.map_name AS varchar) AS map_name,
  CAST(mps.event_key AS varchar) AS event_key,
  CAST(mps.event_name AS varchar) AS event_name,
  CAST(mps.player_steam_id AS varchar) AS player_steam_id,
  CAST(mps.player_name AS varchar) AS player_name,
  CAST(mps.player_team_id AS INT) AS player_team_id,
  CAST(NULL AS varchar) AS player_team,
  CAST(mps.player_clan_name AS varchar) AS clan_name,
  CAST(rf.recent_awp_kills_per_opportunity_prev_maps AS DOUBLE) AS recent_awp_kills_per_opportunity_prev_maps,
  CAST(rf.recent_awp_kills_per_map_prev_maps AS DOUBLE) AS recent_awp_kills_per_map_prev_maps,
  CAST(rf.awp_usage_rate_prev_maps AS DOUBLE) AS awp_usage_rate_prev_maps,
  CAST(rf.is_sniper_by_awp_usage_threshold AS INT) AS is_sniper_by_awp_usage_threshold,
  CAST(rf.maps_in_prev_window AS INT) AS recent_form_maps_in_prev_window,
  CAST(ms.effective_map_specific_awp_kpo_prev_maps AS DOUBLE) AS effective_map_specific_awp_kpo_prev_maps,
  CAST(ms.player_awp_kpo_same_map_prev_maps AS DOUBLE) AS player_awp_kpo_same_map_prev_maps,
  CAST(ms.global_awp_kpo_prev_maps AS DOUBLE) AS global_awp_kpo_prev_maps,
  CAST(ms.same_map_history_maps_count AS INT) AS same_map_history_maps_count,
  CAST(ms.same_map_awp_opportunity_prev_maps AS INT) AS same_map_awp_opportunity_prev_maps,
  CAST(rs.player_awp_opportunity_share_prev_maps AS DOUBLE) AS player_awp_opportunity_share_prev_maps,
  CAST(rs.player_awp_kill_share_prev_maps AS DOUBLE) AS player_awp_kill_share_prev_maps,
  CAST(rs.avg_player_awp_opportunity_share_prev_maps AS DOUBLE) AS avg_player_awp_opportunity_share_prev_maps,
  CAST(rs.avg_player_awp_kill_share_prev_maps AS DOUBLE) AS avg_player_awp_kill_share_prev_maps,
  CAST(te.avg_money_delta_prev_maps AS DOUBLE) AS avg_money_delta_prev_maps,
  CAST(te.avg_equipment_delta_prev_maps AS DOUBLE) AS avg_equipment_delta_prev_maps,
  CAST(te.own_full_buy_rate_prev_maps AS DOUBLE) AS own_full_buy_rate_prev_maps,
  CAST(te.enemy_full_buy_rate_prev_maps AS DOUBLE) AS enemy_full_buy_rate_prev_maps,
  CAST(te.econ_advantage_rate_prev_maps AS DOUBLE) AS econ_advantage_rate_prev_maps,
  CAST(CASE WHEN rf.player_steam_id IS NOT NULL THEN 1 ELSE 0 END AS INT) AS has_recent_form_features,
  CAST(CASE WHEN ms.player_steam_id IS NOT NULL THEN 1 ELSE 0 END AS INT) AS has_map_specific_features,
  CAST(CASE WHEN rs.player_steam_id IS NOT NULL THEN 1 ELSE 0 END AS INT) AS has_role_share_features,
  CAST(CASE WHEN te.player_steam_id IS NOT NULL THEN 1 ELSE 0 END AS INT) AS has_team_economy_features
FROM main.gold.gold_match_player_summary mps
LEFT JOIN main.gold_ml.gold_sniper_recent_form_l5_maps rf
  ON mps.match_id = rf.match_id
 AND mps.map_partition = rf.map_partition
 AND mps.player_steam_id = rf.player_steam_id
LEFT JOIN main.gold_ml.gold_sniper_map_specific_form_prev_maps ms
  ON mps.match_id = ms.match_id
 AND mps.map_partition = ms.map_partition
 AND mps.player_steam_id = ms.player_steam_id
LEFT JOIN main.gold_ml.gold_sniper_role_share_prev_maps rs
  ON mps.match_id = rs.match_id
 AND mps.map_partition = rs.map_partition
 AND mps.player_steam_id = rs.player_steam_id
LEFT JOIN main.gold_ml.gold_sniper_team_economy_prev_maps te
  ON mps.match_id = te.match_id
 AND mps.map_partition = te.map_partition
 AND mps.player_steam_id = te.player_steam_id;

-- -----------------------------------------------------------------------------
-- Sniper feature freshness monitor.
-- Grain: (feature_view)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_feature_freshness AS
SELECT
  CAST(t.feature_view AS varchar) AS feature_view,
  CAST(t.max_match_datetime AS TIMESTAMP) AS max_match_datetime,
  CAST(t.max_match_date AS DATE) AS max_match_date,
  CAST(t.row_count AS BIGINT) AS row_count
FROM (
  SELECT
    'gold_sniper_recent_form_l5_maps' AS feature_view,
    MAX(match_datetime) AS max_match_datetime,
    MAX(match_date) AS max_match_date,
    COUNT(*) AS row_count
  FROM main.gold_ml.gold_sniper_recent_form_l5_maps

  UNION ALL

  SELECT
    'gold_sniper_map_specific_form_prev_maps' AS feature_view,
    MAX(match_datetime) AS max_match_datetime,
    MAX(match_date) AS max_match_date,
    COUNT(*) AS row_count
  FROM main.gold_ml.gold_sniper_map_specific_form_prev_maps

  UNION ALL

  SELECT
    'gold_sniper_role_share_prev_maps' AS feature_view,
    MAX(match_datetime) AS max_match_datetime,
    MAX(match_date) AS max_match_date,
    COUNT(*) AS row_count
  FROM main.gold_ml.gold_sniper_role_share_prev_maps

  UNION ALL

  SELECT
    'gold_sniper_team_economy_prev_maps' AS feature_view,
    MAX(match_datetime) AS max_match_datetime,
    MAX(match_date) AS max_match_date,
    COUNT(*) AS row_count
  FROM main.gold_ml.gold_sniper_team_economy_prev_maps
) t;
