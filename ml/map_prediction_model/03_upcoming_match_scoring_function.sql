-- =============================================================================
-- 03_upcoming_match_scoring_function.sql
-- -----------------------------------------------------------------------------
-- Builds a scoring function for upcoming matches (no map picks/bans known yet).
-- Returns one row per candidate map with pre-match features.
--
-- Usage:
--   SELECT *
--   FROM hltv_ml.f_map1_scoring_features(
--       p_match_datetime => TIMESTAMP '2026-03-01 18:00:00',
--       p_best_of => 3,
--       p_match_format => 'Online',
--       p_team_x_hltv_id => 6665,
--       p_team_y_hltv_id => 4608
--   );
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE FUNCTION hltv_ml.f_map1_scoring_features(
  p_match_datetime TIMESTAMP,
  p_best_of INTEGER,
  p_match_format TEXT,
  p_team_x_hltv_id INTEGER,
  p_team_y_hltv_id INTEGER
)
RETURNS TABLE (
  match_datetime TIMESTAMP,
  best_of INTEGER,
  match_format TEXT,
  team_x_hltv_id INTEGER,
  team_y_hltv_id INTEGER,
  candidate_map TEXT,

  x_ban_rate_all NUMERIC,
  x_pick_rate_all NUMERIC,
  x_first_ban_rate_all NUMERIC,
  x_second_ban_rate_all NUMERIC,
  x_first_pick_rate_all NUMERIC,
  x_avg_ban_sequence_all NUMERIC,
  x_avg_pick_sequence_all NUMERIC,
  x_ban_rate_90d NUMERIC,
  x_pick_rate_90d NUMERIC,
  x_series_wr_when_map_played_all NUMERIC,
  x_series_wr_when_map_played_180d NUMERIC,
  x_win_rate_30d NUMERIC,
  x_win_rate_90d NUMERIC,
  x_days_since_last_match NUMERIC,

  y_ban_rate_all NUMERIC,
  y_pick_rate_all NUMERIC,
  y_first_ban_rate_all NUMERIC,
  y_second_ban_rate_all NUMERIC,
  y_first_pick_rate_all NUMERIC,
  y_avg_ban_sequence_all NUMERIC,
  y_avg_pick_sequence_all NUMERIC,
  y_ban_rate_90d NUMERIC,
  y_pick_rate_90d NUMERIC,
  y_series_wr_when_map_played_all NUMERIC,
  y_series_wr_when_map_played_180d NUMERIC,
  y_win_rate_30d NUMERIC,
  y_win_rate_90d NUMERIC,
  y_days_since_last_match NUMERIC,

  x_rank_asof INTEGER,
  y_rank_asof INTEGER,
  rank_diff_x_minus_y INTEGER,
  x_points_asof INTEGER,
  y_points_asof INTEGER,
  points_diff_x_minus_y INTEGER,

  h2h_match_count_all BIGINT,
  h2h_x_win_rate_all NUMERIC,
  h2h_candidate_map_count_all BIGINT,
  h2h_x_win_rate_candidate_map_all NUMERIC,

  x_pick_minus_y_ban_all NUMERIC,
  y_pick_minus_x_ban_all NUMERIC,
  x_avg_pick_sequence_minus_y_avg_pick_sequence NUMERIC,
  x_avg_ban_sequence_minus_y_avg_ban_sequence NUMERIC,
  x_series_wr_minus_y_series_wr_when_map_played_all NUMERIC,
  x_win_rate_30d_minus_y_win_rate_30d NUMERIC
)
LANGUAGE SQL
AS $$
WITH map_grid AS (
  SELECT map_name AS candidate_map
  FROM hltv_ml.v_map_prediction_map_universe
)
SELECT
  p_match_datetime AS match_datetime,
  p_best_of AS best_of,
  p_match_format AS match_format,
  p_team_x_hltv_id AS team_x_hltv_id,
  p_team_y_hltv_id AS team_y_hltv_id,
  g.candidate_map,

  (COALESCE(xv_all.ban_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0)) AS x_ban_rate_all,
  (COALESCE(xv_all.pick_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0)) AS x_pick_rate_all,
  (COALESCE(xv_all.first_ban_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0)) AS x_first_ban_rate_all,
  (COALESCE(xv_all.second_ban_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.ban_count_all, 0), 0)) AS x_second_ban_rate_all,
  (COALESCE(xv_all.first_pick_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.pick_count_all, 0), 0)) AS x_first_pick_rate_all,
  xv_all.avg_ban_sequence_all AS x_avg_ban_sequence_all,
  xv_all.avg_pick_sequence_all AS x_avg_pick_sequence_all,
  (COALESCE(xv_90.ban_count_90d, 0)::numeric / NULLIF(COALESCE(xv_90.veto_matches_90d, 0), 0)) AS x_ban_rate_90d,
  (COALESCE(xv_90.pick_count_90d, 0)::numeric / NULLIF(COALESCE(xv_90.veto_matches_90d, 0), 0)) AS x_pick_rate_90d,
  xm_all.series_win_rate_when_map_played_all AS x_series_wr_when_map_played_all,
  xm_180.series_win_rate_when_map_played_180d AS x_series_wr_when_map_played_180d,
  xf.win_rate_30d AS x_win_rate_30d,
  xf.win_rate_90d AS x_win_rate_90d,
  EXTRACT(EPOCH FROM (p_match_datetime - xf.last_match_datetime)) / 86400.0 AS x_days_since_last_match,

  (COALESCE(yv_all.ban_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0)) AS y_ban_rate_all,
  (COALESCE(yv_all.pick_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0)) AS y_pick_rate_all,
  (COALESCE(yv_all.first_ban_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0)) AS y_first_ban_rate_all,
  (COALESCE(yv_all.second_ban_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.ban_count_all, 0), 0)) AS y_second_ban_rate_all,
  (COALESCE(yv_all.first_pick_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.pick_count_all, 0), 0)) AS y_first_pick_rate_all,
  yv_all.avg_ban_sequence_all AS y_avg_ban_sequence_all,
  yv_all.avg_pick_sequence_all AS y_avg_pick_sequence_all,
  (COALESCE(yv_90.ban_count_90d, 0)::numeric / NULLIF(COALESCE(yv_90.veto_matches_90d, 0), 0)) AS y_ban_rate_90d,
  (COALESCE(yv_90.pick_count_90d, 0)::numeric / NULLIF(COALESCE(yv_90.veto_matches_90d, 0), 0)) AS y_pick_rate_90d,
  ym_all.series_win_rate_when_map_played_all AS y_series_wr_when_map_played_all,
  ym_180.series_win_rate_when_map_played_180d AS y_series_wr_when_map_played_180d,
  yf.win_rate_30d AS y_win_rate_30d,
  yf.win_rate_90d AS y_win_rate_90d,
  EXTRACT(EPOCH FROM (p_match_datetime - yf.last_match_datetime)) / 86400.0 AS y_days_since_last_match,

  xr.hltv_world_rank AS x_rank_asof,
  yr.hltv_world_rank AS y_rank_asof,
  (xr.hltv_world_rank - yr.hltv_world_rank) AS rank_diff_x_minus_y,
  xr.hltv_points AS x_points_asof,
  yr.hltv_points AS y_points_asof,
  (xr.hltv_points - yr.hltv_points) AS points_diff_x_minus_y,

  COALESCE(h2h.match_count_all, 0) AS h2h_match_count_all,
  h2h.x_win_rate_all AS h2h_x_win_rate_all,
  COALESCE(h2h_map.map_count_all, 0) AS h2h_candidate_map_count_all,
  h2h_map.x_win_rate_map_all AS h2h_x_win_rate_candidate_map_all,

  ((COALESCE(xv_all.pick_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0))
   - (COALESCE(yv_all.ban_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0))) AS x_pick_minus_y_ban_all,

  ((COALESCE(yv_all.pick_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0))
   - (COALESCE(xv_all.ban_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0))) AS y_pick_minus_x_ban_all,

  (xv_all.avg_pick_sequence_all - yv_all.avg_pick_sequence_all) AS x_avg_pick_sequence_minus_y_avg_pick_sequence,
  (xv_all.avg_ban_sequence_all - yv_all.avg_ban_sequence_all) AS x_avg_ban_sequence_minus_y_avg_ban_sequence,
  (xm_all.series_win_rate_when_map_played_all - ym_all.series_win_rate_when_map_played_all) AS x_series_wr_minus_y_series_wr_when_map_played_all,
  (xf.win_rate_30d - yf.win_rate_30d) AS x_win_rate_30d_minus_y_win_rate_30d
FROM map_grid g
LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_all,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_all,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_all,
    SUM(ve.is_first_ban) AS first_ban_count_all,
    SUM(ve.is_second_ban) AS second_ban_count_all,
    SUM(ve.is_first_pick) AS first_pick_count_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'ban') AS avg_ban_sequence_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'pick') AS avg_pick_sequence_all
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = p_team_x_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < p_match_datetime
) xv_all ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_90d,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_90d,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_90d
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = p_team_x_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < p_match_datetime
    AND ve.match_datetime >= p_match_datetime - INTERVAL '90 days'
) xv_90 ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_played_matches_all,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_all
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = p_team_x_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < p_match_datetime
) xm_all ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_played_matches_180d,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_180d
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = p_team_x_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < p_match_datetime
    AND tmr.match_datetime >= p_match_datetime - INTERVAL '180 days'
) xm_180 ON TRUE
LEFT JOIN LATERAL (
  SELECT
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= p_match_datetime - INTERVAL '30 days'
    ) AS win_rate_30d,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS win_rate_90d,
    MAX(tmr.match_datetime) AS last_match_datetime
  FROM hltv_ml.v_map_prediction_team_match_results tmr
  WHERE tmr.team_hltv_id = p_team_x_hltv_id
    AND tmr.match_datetime < p_match_datetime
) xf ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_all,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_all,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_all,
    SUM(ve.is_first_ban) AS first_ban_count_all,
    SUM(ve.is_second_ban) AS second_ban_count_all,
    SUM(ve.is_first_pick) AS first_pick_count_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'ban') AS avg_ban_sequence_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'pick') AS avg_pick_sequence_all
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = p_team_y_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < p_match_datetime
) yv_all ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_90d,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_90d,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_90d
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = p_team_y_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < p_match_datetime
    AND ve.match_datetime >= p_match_datetime - INTERVAL '90 days'
) yv_90 ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_played_matches_all,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_all
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = p_team_y_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < p_match_datetime
) ym_all ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_played_matches_180d,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_180d
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = p_team_y_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < p_match_datetime
    AND tmr.match_datetime >= p_match_datetime - INTERVAL '180 days'
) ym_180 ON TRUE
LEFT JOIN LATERAL (
  SELECT
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= p_match_datetime - INTERVAL '30 days'
    ) AS win_rate_30d,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS win_rate_90d,
    MAX(tmr.match_datetime) AS last_match_datetime
  FROM hltv_ml.v_map_prediction_team_match_results tmr
  WHERE tmr.team_hltv_id = p_team_y_hltv_id
    AND tmr.match_datetime < p_match_datetime
) yf ON TRUE
LEFT JOIN LATERAL (
  SELECT hltv_world_rank, hltv_points
  FROM hltv_metadata_bronze.fact_team_rankings r
  WHERE r.hltv_team_id = p_team_x_hltv_id
    AND r.snapshot_date <= p_match_datetime::date
  ORDER BY r.snapshot_date DESC
  LIMIT 1
) xr ON TRUE
LEFT JOIN LATERAL (
  SELECT hltv_world_rank, hltv_points
  FROM hltv_metadata_bronze.fact_team_rankings r
  WHERE r.hltv_team_id = p_team_y_hltv_id
    AND r.snapshot_date <= p_match_datetime::date
  ORDER BY r.snapshot_date DESC
  LIMIT 1
) yr ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS match_count_all,
    AVG(tmr.won_flag::numeric) FILTER (WHERE tmr.won_flag IS NOT NULL) AS x_win_rate_all
  FROM hltv_ml.v_map_prediction_team_match_results tmr
  WHERE tmr.team_hltv_id = p_team_x_hltv_id
    AND tmr.opponent_hltv_id = p_team_y_hltv_id
    AND tmr.match_datetime < p_match_datetime
) h2h ON TRUE
LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_count_all,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS x_win_rate_map_all
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = p_team_x_hltv_id
    AND tmr.opponent_hltv_id = p_team_y_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < p_match_datetime
) h2h_map ON TRUE;
$$;

-- Ordered scoring features for map-order matrix models.
-- Grain: one row per (order_slot, candidate_map) for supported Bo1/Bo3/Bo5.
CREATE OR REPLACE FUNCTION hltv_ml.f_map_order_scoring_features(
  p_match_datetime TIMESTAMP,
  p_best_of INTEGER,
  p_match_format TEXT,
  p_team_x_hltv_id INTEGER,
  p_team_y_hltv_id INTEGER,
  p_starting_team_hltv_id INTEGER DEFAULT NULL
)
RETURNS TABLE (
  order_slot INTEGER,
  slot_count INTEGER,
  starting_team_hltv_id INTEGER,
  starting_team_side TEXT,

  match_datetime TIMESTAMP,
  best_of INTEGER,
  match_format TEXT,
  team_x_hltv_id INTEGER,
  team_y_hltv_id INTEGER,
  candidate_map TEXT,

  x_ban_rate_all NUMERIC,
  x_pick_rate_all NUMERIC,
  x_first_ban_rate_all NUMERIC,
  x_second_ban_rate_all NUMERIC,
  x_first_pick_rate_all NUMERIC,
  x_avg_ban_sequence_all NUMERIC,
  x_avg_pick_sequence_all NUMERIC,
  x_ban_rate_90d NUMERIC,
  x_pick_rate_90d NUMERIC,
  x_series_wr_when_map_played_all NUMERIC,
  x_series_wr_when_map_played_180d NUMERIC,
  x_win_rate_30d NUMERIC,
  x_win_rate_90d NUMERIC,
  x_days_since_last_match NUMERIC,

  y_ban_rate_all NUMERIC,
  y_pick_rate_all NUMERIC,
  y_first_ban_rate_all NUMERIC,
  y_second_ban_rate_all NUMERIC,
  y_first_pick_rate_all NUMERIC,
  y_avg_ban_sequence_all NUMERIC,
  y_avg_pick_sequence_all NUMERIC,
  y_ban_rate_90d NUMERIC,
  y_pick_rate_90d NUMERIC,
  y_series_wr_when_map_played_all NUMERIC,
  y_series_wr_when_map_played_180d NUMERIC,
  y_win_rate_30d NUMERIC,
  y_win_rate_90d NUMERIC,
  y_days_since_last_match NUMERIC,

  x_rank_asof INTEGER,
  y_rank_asof INTEGER,
  rank_diff_x_minus_y INTEGER,
  x_points_asof INTEGER,
  y_points_asof INTEGER,
  points_diff_x_minus_y INTEGER,

  h2h_match_count_all BIGINT,
  h2h_x_win_rate_all NUMERIC,
  h2h_candidate_map_count_all BIGINT,
  h2h_x_win_rate_candidate_map_all NUMERIC,

  x_pick_minus_y_ban_all NUMERIC,
  y_pick_minus_x_ban_all NUMERIC,
  x_avg_pick_sequence_minus_y_avg_pick_sequence NUMERIC,
  x_avg_ban_sequence_minus_y_avg_ban_sequence NUMERIC,
  x_series_wr_minus_y_series_wr_when_map_played_all NUMERIC,
  x_win_rate_30d_minus_y_win_rate_30d NUMERIC
)
LANGUAGE SQL
AS $$
WITH base AS (
  SELECT *
  FROM hltv_ml.f_map1_scoring_features(
    p_match_datetime => p_match_datetime,
    p_best_of => p_best_of,
    p_match_format => p_match_format,
    p_team_x_hltv_id => p_team_x_hltv_id,
    p_team_y_hltv_id => p_team_y_hltv_id
  )
),
slot_config AS (
  SELECT
    CASE
      WHEN p_best_of IN (1, 3, 5) THEN p_best_of
      ELSE NULL
    END AS slot_count
),
slot_grid AS (
  SELECT
    gs AS order_slot,
    sc.slot_count
  FROM slot_config sc
  CROSS JOIN LATERAL generate_series(1, sc.slot_count) AS gs
)
SELECT
  sg.order_slot,
  sg.slot_count,
  CASE
    WHEN p_starting_team_hltv_id = p_team_x_hltv_id THEN p_team_x_hltv_id
    WHEN p_starting_team_hltv_id = p_team_y_hltv_id THEN p_team_y_hltv_id
    ELSE NULL
  END AS starting_team_hltv_id,
  CASE
    WHEN p_starting_team_hltv_id = p_team_x_hltv_id THEN 'team_x'
    WHEN p_starting_team_hltv_id = p_team_y_hltv_id THEN 'team_y'
    ELSE NULL
  END AS starting_team_side,
  b.*
FROM base b
JOIN slot_grid sg
  ON TRUE;
$$;

-- =============================================================================
-- V2 Scoring Functions for Team-Pick Models
-- =============================================================================

-- Shared pre-aggregated v2 matchup features for low-latency inference.
-- Grain: one row per (team_role, candidate_map) for the requested matchup.
-- This consolidates historical scans once per request instead of repeated
-- per-row lateral rescans inside each public scoring function.
CREATE OR REPLACE FUNCTION hltv_ml.f_v2_team_matchup_feature_frame(
  p_match_datetime TIMESTAMP,
  p_best_of INTEGER,
  p_match_format TEXT,
  p_team_x_hltv_id INTEGER,
  p_team_y_hltv_id INTEGER
)
RETURNS TABLE (
  team_role TEXT,
  match_datetime TIMESTAMP,
  best_of INTEGER,
  match_format TEXT,
  team_hltv_id INTEGER,
  opponent_hltv_id INTEGER,
  candidate_map TEXT,

  team_ban_rate_all NUMERIC,
  team_pick_rate_all NUMERIC,
  team_first_ban_rate_all NUMERIC,
  team_second_ban_rate_all NUMERIC,
  team_first_pick_rate_all NUMERIC,
  team_avg_ban_sequence_all NUMERIC,
  team_avg_pick_sequence_all NUMERIC,
  team_ban_rate_90d NUMERIC,
  team_pick_rate_90d NUMERIC,
  team_series_wr_when_map_played_all NUMERIC,
  team_series_wr_when_map_played_180d NUMERIC,
  team_win_rate_30d NUMERIC,
  team_win_rate_90d NUMERIC,
  team_days_since_last_match NUMERIC,
  team_opportunity_count_all BIGINT,
  team_opportunity_count_90d BIGINT,
  team_leftover_rate_all NUMERIC,
  team_leftover_rate_90d NUMERIC,
  team_ban_rate_all_smoothed NUMERIC,
  team_pick_rate_all_smoothed NUMERIC,
  team_leftover_rate_all_smoothed NUMERIC,
  team_ban_rate_90d_smoothed NUMERIC,
  team_pick_rate_90d_smoothed NUMERIC,
  team_leftover_rate_90d_smoothed NUMERIC,

  opponent_ban_rate_all NUMERIC,
  opponent_pick_rate_all NUMERIC,
  opponent_first_ban_rate_all NUMERIC,
  opponent_second_ban_rate_all NUMERIC,
  opponent_first_pick_rate_all NUMERIC,
  opponent_avg_ban_sequence_all NUMERIC,
  opponent_avg_pick_sequence_all NUMERIC,
  opponent_ban_rate_90d NUMERIC,
  opponent_pick_rate_90d NUMERIC,
  opponent_series_wr_when_map_played_all NUMERIC,
  opponent_series_wr_when_map_played_180d NUMERIC,
  opponent_win_rate_30d NUMERIC,
  opponent_win_rate_90d NUMERIC,
  opponent_days_since_last_match NUMERIC,
  opponent_opportunity_count_all BIGINT,
  opponent_opportunity_count_90d BIGINT,
  opponent_leftover_rate_all NUMERIC,
  opponent_leftover_rate_90d NUMERIC,
  opponent_ban_rate_all_smoothed NUMERIC,
  opponent_pick_rate_all_smoothed NUMERIC,
  opponent_leftover_rate_all_smoothed NUMERIC,
  opponent_ban_rate_90d_smoothed NUMERIC,
  opponent_pick_rate_90d_smoothed NUMERIC,
  opponent_leftover_rate_90d_smoothed NUMERIC,

  team_rank_asof INTEGER,
  opponent_rank_asof INTEGER,
  rank_diff_team_minus_opponent INTEGER,
  team_points_asof INTEGER,
  opponent_points_asof INTEGER,
  points_diff_team_minus_opponent INTEGER,
  global_team_ban_rate_best_of_all NUMERIC,
  global_team_pick_rate_best_of_all NUMERIC,
  global_leftover_rate_best_of_all NUMERIC,

  h2h_match_count_all BIGINT,
  h2h_team_win_rate_all NUMERIC,
  h2h_candidate_map_count_all BIGINT,
  h2h_team_win_rate_candidate_map_all NUMERIC,

  team_pick_minus_opponent_ban_all NUMERIC,
  opponent_pick_minus_team_ban_all NUMERIC,
  team_avg_pick_sequence_minus_opponent_avg_pick_sequence NUMERIC,
  team_avg_ban_sequence_minus_opponent_avg_ban_sequence NUMERIC,
  team_series_wr_minus_opponent_series_wr_when_map_played_all NUMERIC,
  team_win_rate_30d_minus_opponent_win_rate_30d NUMERIC,
  team_pick_minus_opponent_ban_all_smoothed NUMERIC,
  team_pick_minus_opponent_ban_90d_smoothed NUMERIC,
  team_ban_minus_opponent_pick_all_smoothed NUMERIC,
  team_ban_minus_opponent_pick_90d_smoothed NUMERIC,
  team_keep_rate_all_smoothed NUMERIC,
  opponent_keep_rate_all_smoothed NUMERIC,
  team_keep_minus_opponent_keep_all_smoothed NUMERIC,
  team_keep_times_opponent_keep_all_smoothed NUMERIC
)
LANGUAGE SQL
AS $$
WITH map_grid AS (
  SELECT map_name AS candidate_map
  FROM hltv_ml.v_map_prediction_v2_active_map_pool
),
team_grid AS (
  SELECT
    p_team_x_hltv_id AS team_hltv_id,
    p_team_y_hltv_id AS opponent_hltv_id,
    'team_x' AS team_role
  UNION ALL
  SELECT
    p_team_y_hltv_id AS team_hltv_id,
    p_team_x_hltv_id AS opponent_hltv_id,
    'team_y' AS team_role
),
request_rows AS (
  SELECT
    tg.team_role,
    p_match_datetime AS match_datetime,
    p_best_of AS best_of,
    p_match_format AS match_format,
    tg.team_hltv_id,
    tg.opponent_hltv_id,
    g.candidate_map
  FROM team_grid tg
  CROSS JOIN map_grid g
),
relevant_teams AS (
  SELECT p_team_x_hltv_id AS team_hltv_id
  UNION
  SELECT p_team_y_hltv_id AS team_hltv_id
),
prior_cfg AS (
  SELECT 5.0::numeric AS prior_strength
),
veto_history AS (
  SELECT
    ve.team_hltv_id,
    ve.map_name AS candidate_map,
    COUNT(DISTINCT ve.match_key) AS veto_matches_all,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_all,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_all,
    SUM(ve.is_first_ban) AS first_ban_count_all,
    SUM(ve.is_second_ban) AS second_ban_count_all,
    SUM(ve.is_first_pick) AS first_pick_count_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'ban') AS avg_ban_sequence_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'pick') AS avg_pick_sequence_all,
    COUNT(DISTINCT ve.match_key) FILTER (
      WHERE ve.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS veto_matches_90d,
    SUM(CASE
      WHEN ve.match_datetime >= p_match_datetime - INTERVAL '90 days'
       AND ve.veto_action = 'ban'
      THEN 1 ELSE 0 END) AS ban_count_90d,
    SUM(CASE
      WHEN ve.match_datetime >= p_match_datetime - INTERVAL '90 days'
       AND ve.veto_action = 'pick'
      THEN 1 ELSE 0 END) AS pick_count_90d
  -- Scan the indexed MV instead of the dynamic view so the 2-team
  -- filter pushes down (parity-identical to v_map_prediction_team_veto_events).
  FROM hltv_ml.mv_map_prediction_team_veto_events ve
  JOIN relevant_teams rt
    ON rt.team_hltv_id = ve.team_hltv_id
  JOIN map_grid g
    ON g.candidate_map = ve.map_name
  WHERE ve.match_datetime < p_match_datetime
  GROUP BY ve.team_hltv_id, ve.map_name
),
team_map_history AS (
  SELECT
    tmr.team_hltv_id,
    tmr.map_name AS candidate_map,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_all,
    AVG(tmr.map_win_flag::numeric) FILTER (
      WHERE tmr.map_win_flag IS NOT NULL
        AND tmr.match_datetime >= p_match_datetime - INTERVAL '180 days'
    ) AS series_win_rate_when_map_played_180d
  -- Scan the indexed MV instead of the dynamic view (parity-identical
  -- to v_map_prediction_team_map_results).
  FROM hltv_ml.mv_map_prediction_team_map_results tmr
  JOIN relevant_teams rt
    ON rt.team_hltv_id = tmr.team_hltv_id
  JOIN map_grid g
    ON g.candidate_map = tmr.map_name
  WHERE tmr.match_datetime < p_match_datetime
  GROUP BY tmr.team_hltv_id, tmr.map_name
),
team_form_history AS (
  SELECT
    tmr.team_hltv_id,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= p_match_datetime - INTERVAL '30 days'
    ) AS win_rate_30d,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS win_rate_90d,
    MAX(tmr.match_datetime) AS last_match_datetime
  -- Scan the indexed MV instead of the dynamic view (parity-identical
  -- to v_map_prediction_team_match_results).
  FROM hltv_ml.mv_map_prediction_team_match_results tmr
  JOIN relevant_teams rt
    ON rt.team_hltv_id = tmr.team_hltv_id
  WHERE tmr.match_datetime < p_match_datetime
  GROUP BY tmr.team_hltv_id
),
ranked_rankings AS (
  SELECT
    r.hltv_team_id AS team_hltv_id,
    r.hltv_world_rank,
    r.hltv_points,
    ROW_NUMBER() OVER (
      PARTITION BY r.hltv_team_id
      ORDER BY r.snapshot_date DESC
    ) AS rn
  FROM hltv_metadata_bronze.fact_team_rankings r
  JOIN relevant_teams rt
    ON rt.team_hltv_id = r.hltv_team_id
  WHERE r.snapshot_date <= p_match_datetime::date
),
team_rankings AS (
  SELECT
    rr.team_hltv_id,
    rr.hltv_world_rank,
    rr.hltv_points
  FROM ranked_rankings rr
  WHERE rr.rn = 1
),
h2h_match_history AS (
  SELECT
    tmr.team_hltv_id,
    tmr.opponent_hltv_id,
    COUNT(*) AS match_count_all,
    AVG(tmr.won_flag::numeric) FILTER (WHERE tmr.won_flag IS NOT NULL) AS team_win_rate_all
  -- Scan the indexed MV instead of the dynamic view (parity-identical
  -- to v_map_prediction_team_match_results).
  FROM hltv_ml.mv_map_prediction_team_match_results tmr
  JOIN team_grid tg
    ON tg.team_hltv_id = tmr.team_hltv_id
   AND tg.opponent_hltv_id = tmr.opponent_hltv_id
  WHERE tmr.match_datetime < p_match_datetime
  GROUP BY tmr.team_hltv_id, tmr.opponent_hltv_id
),
h2h_map_history AS (
  SELECT
    tmr.team_hltv_id,
    tmr.opponent_hltv_id,
    tmr.map_name AS candidate_map,
    COUNT(*) AS map_count_all,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS team_win_rate_map_all
  -- Scan the indexed MV instead of the dynamic view (parity-identical
  -- to v_map_prediction_team_map_results).
  FROM hltv_ml.mv_map_prediction_team_map_results tmr
  JOIN team_grid tg
    ON tg.team_hltv_id = tmr.team_hltv_id
   AND tg.opponent_hltv_id = tmr.opponent_hltv_id
  JOIN map_grid g
    ON g.candidate_map = tmr.map_name
  WHERE tmr.match_datetime < p_match_datetime
  GROUP BY tmr.team_hltv_id, tmr.opponent_hltv_id, tmr.map_name
),
opportunity_history AS (
  SELECT
    hist.team_hltv_id,
    hist.candidate_map,
    COUNT(*) AS opportunity_count_all,
    SUM(hist.team_ban_flag) AS ban_count_all,
    SUM(hist.team_pick_flag) AS pick_count_all,
    SUM(hist.is_leftover_map) AS leftover_count_all,
    AVG(hist.is_leftover_map::numeric) AS leftover_rate_all,
    COUNT(*) FILTER (
      WHERE hist.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS opportunity_count_90d,
    SUM(hist.team_ban_flag) FILTER (
      WHERE hist.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS ban_count_90d,
    SUM(hist.team_pick_flag) FILTER (
      WHERE hist.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS pick_count_90d,
    SUM(hist.is_leftover_map) FILTER (
      WHERE hist.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS leftover_count_90d,
    AVG(hist.is_leftover_map::numeric) FILTER (
      WHERE hist.match_datetime >= p_match_datetime - INTERVAL '90 days'
    ) AS leftover_rate_90d
  FROM hltv_ml.mv_map_prediction_v2_team_map_opportunities hist
  JOIN relevant_teams rt
    ON rt.team_hltv_id = hist.team_hltv_id
  JOIN map_grid g
    ON g.candidate_map = hist.candidate_map
  WHERE hist.match_datetime < p_match_datetime
  GROUP BY hist.team_hltv_id, hist.candidate_map
),
-- ---------------------------------------------------------------------------
-- SOURCE OF TRUTH (change D1): the DEPLOYED form of this `global_priors` CTE is
-- in migrations/20260709_v2_global_priors_asof_running.sql. That migration
-- CREATE OR REPLACEs this whole function (deploy_local_postgres.ps1 STEP 6c) with
-- a BIT-IDENTICAL as-of running-window lookup into
-- hltv_ml.mv_map_prediction_v2_global_priors_running (verified max abs diff = 0),
-- replacing this O(history)-per-call re-aggregation. The migration -- not this
-- file -- is authoritative for the deployed `global_priors`.
--
-- This numbered bootstrap file intentionally keeps the correlated re-aggregation
-- form and is NOT edited to the as-of form: the running-window MV is created only
-- by that migration (STEP 6c), which runs AFTER the numbered sql/ files (STEP 3).
-- Because f_v2_team_matchup_feature_frame is LANGUAGE SQL and check_function_bodies
-- is on by default, referencing mv_map_prediction_v2_global_priors_running here
-- would forward-reference a not-yet-created relation and fail the STEP-3 bootstrap.
-- If the correlated form below ever changes, mirror the change in the migration.
-- ---------------------------------------------------------------------------
global_priors AS (
  SELECT
    hist.candidate_map,
    AVG(hist.team_ban_flag::numeric) AS global_team_ban_rate_best_of_all,
    AVG(hist.team_pick_flag::numeric) AS global_team_pick_rate_best_of_all,
    AVG(hist.is_leftover_map::numeric) AS global_leftover_rate_best_of_all
  FROM hltv_ml.mv_map_prediction_v2_team_map_opportunities hist
  JOIN map_grid g
    ON g.candidate_map = hist.candidate_map
  WHERE hist.best_of = p_best_of
    AND hist.match_datetime < p_match_datetime
  GROUP BY hist.candidate_map
)
SELECT
  rr.team_role,
  rr.match_datetime,
  rr.best_of,
  rr.match_format,
  rr.team_hltv_id,
  rr.opponent_hltv_id,
  rr.candidate_map,

  (COALESCE(tv.ban_count_all, 0)::numeric / NULLIF(COALESCE(tv.veto_matches_all, 0), 0)) AS team_ban_rate_all,
  (COALESCE(tv.pick_count_all, 0)::numeric / NULLIF(COALESCE(tv.veto_matches_all, 0), 0)) AS team_pick_rate_all,
  (COALESCE(tv.first_ban_count_all, 0)::numeric / NULLIF(COALESCE(tv.veto_matches_all, 0), 0)) AS team_first_ban_rate_all,
  (COALESCE(tv.second_ban_count_all, 0)::numeric / NULLIF(COALESCE(tv.ban_count_all, 0), 0)) AS team_second_ban_rate_all,
  (COALESCE(tv.first_pick_count_all, 0)::numeric / NULLIF(COALESCE(tv.pick_count_all, 0), 0)) AS team_first_pick_rate_all,
  tv.avg_ban_sequence_all AS team_avg_ban_sequence_all,
  tv.avg_pick_sequence_all AS team_avg_pick_sequence_all,
  (COALESCE(tv.ban_count_90d, 0)::numeric / NULLIF(COALESCE(tv.veto_matches_90d, 0), 0)) AS team_ban_rate_90d,
  (COALESCE(tv.pick_count_90d, 0)::numeric / NULLIF(COALESCE(tv.veto_matches_90d, 0), 0)) AS team_pick_rate_90d,
  tm.series_win_rate_when_map_played_all AS team_series_wr_when_map_played_all,
  tm.series_win_rate_when_map_played_180d AS team_series_wr_when_map_played_180d,
  tf.win_rate_30d AS team_win_rate_30d,
  tf.win_rate_90d AS team_win_rate_90d,
  EXTRACT(EPOCH FROM (p_match_datetime - tf.last_match_datetime)) / 86400.0 AS team_days_since_last_match,
  COALESCE(th.opportunity_count_all, 0) AS team_opportunity_count_all,
  COALESCE(th.opportunity_count_90d, 0) AS team_opportunity_count_90d,
  th.leftover_rate_all AS team_leftover_rate_all,
  th.leftover_rate_90d AS team_leftover_rate_90d,
  (COALESCE(th.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
    / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0) AS team_ban_rate_all_smoothed,
  (COALESCE(th.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
    / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0) AS team_pick_rate_all_smoothed,
  (COALESCE(th.leftover_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_leftover_rate_best_of_all, 0))
    / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0) AS team_leftover_rate_all_smoothed,
  (COALESCE(th.ban_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
    / NULLIF(COALESCE(th.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0) AS team_ban_rate_90d_smoothed,
  (COALESCE(th.pick_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
    / NULLIF(COALESCE(th.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0) AS team_pick_rate_90d_smoothed,
  (COALESCE(th.leftover_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_leftover_rate_best_of_all, 0))
    / NULLIF(COALESCE(th.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0) AS team_leftover_rate_90d_smoothed,

  (COALESCE(ov.ban_count_all, 0)::numeric / NULLIF(COALESCE(ov.veto_matches_all, 0), 0)) AS opponent_ban_rate_all,
  (COALESCE(ov.pick_count_all, 0)::numeric / NULLIF(COALESCE(ov.veto_matches_all, 0), 0)) AS opponent_pick_rate_all,
  (COALESCE(ov.first_ban_count_all, 0)::numeric / NULLIF(COALESCE(ov.veto_matches_all, 0), 0)) AS opponent_first_ban_rate_all,
  (COALESCE(ov.second_ban_count_all, 0)::numeric / NULLIF(COALESCE(ov.ban_count_all, 0), 0)) AS opponent_second_ban_rate_all,
  (COALESCE(ov.first_pick_count_all, 0)::numeric / NULLIF(COALESCE(ov.pick_count_all, 0), 0)) AS opponent_first_pick_rate_all,
  ov.avg_ban_sequence_all AS opponent_avg_ban_sequence_all,
  ov.avg_pick_sequence_all AS opponent_avg_pick_sequence_all,
  (COALESCE(ov.ban_count_90d, 0)::numeric / NULLIF(COALESCE(ov.veto_matches_90d, 0), 0)) AS opponent_ban_rate_90d,
  (COALESCE(ov.pick_count_90d, 0)::numeric / NULLIF(COALESCE(ov.veto_matches_90d, 0), 0)) AS opponent_pick_rate_90d,
  om.series_win_rate_when_map_played_all AS opponent_series_wr_when_map_played_all,
  om.series_win_rate_when_map_played_180d AS opponent_series_wr_when_map_played_180d,
  ofm.win_rate_30d AS opponent_win_rate_30d,
  ofm.win_rate_90d AS opponent_win_rate_90d,
  EXTRACT(EPOCH FROM (p_match_datetime - ofm.last_match_datetime)) / 86400.0 AS opponent_days_since_last_match,
  COALESCE(oh.opportunity_count_all, 0) AS opponent_opportunity_count_all,
  COALESCE(oh.opportunity_count_90d, 0) AS opponent_opportunity_count_90d,
  oh.leftover_rate_all AS opponent_leftover_rate_all,
  oh.leftover_rate_90d AS opponent_leftover_rate_90d,
  (COALESCE(oh.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
    / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0) AS opponent_ban_rate_all_smoothed,
  (COALESCE(oh.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
    / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0) AS opponent_pick_rate_all_smoothed,
  (COALESCE(oh.leftover_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_leftover_rate_best_of_all, 0))
    / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0) AS opponent_leftover_rate_all_smoothed,
  (COALESCE(oh.ban_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
    / NULLIF(COALESCE(oh.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0) AS opponent_ban_rate_90d_smoothed,
  (COALESCE(oh.pick_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
    / NULLIF(COALESCE(oh.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0) AS opponent_pick_rate_90d_smoothed,
  (COALESCE(oh.leftover_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_leftover_rate_best_of_all, 0))
    / NULLIF(COALESCE(oh.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0) AS opponent_leftover_rate_90d_smoothed,

  tr.hltv_world_rank AS team_rank_asof,
  orr.hltv_world_rank AS opponent_rank_asof,
  (tr.hltv_world_rank - orr.hltv_world_rank) AS rank_diff_team_minus_opponent,
  tr.hltv_points AS team_points_asof,
  orr.hltv_points AS opponent_points_asof,
  (tr.hltv_points - orr.hltv_points) AS points_diff_team_minus_opponent,
  gp.global_team_ban_rate_best_of_all,
  gp.global_team_pick_rate_best_of_all,
  gp.global_leftover_rate_best_of_all,

  COALESCE(h2h.match_count_all, 0) AS h2h_match_count_all,
  h2h.team_win_rate_all AS h2h_team_win_rate_all,
  COALESCE(h2h_map.map_count_all, 0) AS h2h_candidate_map_count_all,
  h2h_map.team_win_rate_map_all AS h2h_team_win_rate_candidate_map_all,

  ((COALESCE(tv.pick_count_all, 0)::numeric / NULLIF(COALESCE(tv.veto_matches_all, 0), 0))
   - (COALESCE(ov.ban_count_all, 0)::numeric / NULLIF(COALESCE(ov.veto_matches_all, 0), 0))) AS team_pick_minus_opponent_ban_all,
  ((COALESCE(ov.pick_count_all, 0)::numeric / NULLIF(COALESCE(ov.veto_matches_all, 0), 0))
   - (COALESCE(tv.ban_count_all, 0)::numeric / NULLIF(COALESCE(tv.veto_matches_all, 0), 0))) AS opponent_pick_minus_team_ban_all,
  (tv.avg_pick_sequence_all - ov.avg_pick_sequence_all) AS team_avg_pick_sequence_minus_opponent_avg_pick_sequence,
  (tv.avg_ban_sequence_all - ov.avg_ban_sequence_all) AS team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  (tm.series_win_rate_when_map_played_all - om.series_win_rate_when_map_played_all) AS team_series_wr_minus_opponent_series_wr_when_map_played_all,
  (tf.win_rate_30d - ofm.win_rate_30d) AS team_win_rate_30d_minus_opponent_win_rate_30d,
  ((COALESCE(th.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
      / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
    - ((COALESCE(oh.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
      / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0)) AS team_pick_minus_opponent_ban_all_smoothed,
  ((COALESCE(th.pick_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
      / NULLIF(COALESCE(th.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0))
    - ((COALESCE(oh.ban_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
      / NULLIF(COALESCE(oh.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0)) AS team_pick_minus_opponent_ban_90d_smoothed,
  ((COALESCE(th.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
      / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
    - ((COALESCE(oh.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
      / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0)) AS team_ban_minus_opponent_pick_all_smoothed,
  ((COALESCE(th.ban_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
      / NULLIF(COALESCE(th.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0))
    - ((COALESCE(oh.pick_count_90d, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
      / NULLIF(COALESCE(oh.opportunity_count_90d, 0)::numeric + pc.prior_strength, 0)) AS team_ban_minus_opponent_pick_90d_smoothed,
  GREATEST(
    0::numeric,
    1::numeric
      - ((COALESCE(th.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
          / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
      - ((COALESCE(th.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
          / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
  ) AS team_keep_rate_all_smoothed,
  GREATEST(
    0::numeric,
    1::numeric
      - ((COALESCE(oh.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
          / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
      - ((COALESCE(oh.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
          / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
  ) AS opponent_keep_rate_all_smoothed,
  GREATEST(
    0::numeric,
    1::numeric
      - ((COALESCE(th.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
          / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
      - ((COALESCE(th.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
          / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
  ) - GREATEST(
    0::numeric,
    1::numeric
      - ((COALESCE(oh.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
          / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
      - ((COALESCE(oh.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
          / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
  ) AS team_keep_minus_opponent_keep_all_smoothed,
  GREATEST(
    0::numeric,
    1::numeric
      - ((COALESCE(th.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
          / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
      - ((COALESCE(th.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
          / NULLIF(COALESCE(th.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
  ) * GREATEST(
    0::numeric,
    1::numeric
      - ((COALESCE(oh.ban_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_ban_rate_best_of_all, 0))
          / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
      - ((COALESCE(oh.pick_count_all, 0)::numeric + pc.prior_strength * COALESCE(gp.global_team_pick_rate_best_of_all, 0))
          / NULLIF(COALESCE(oh.opportunity_count_all, 0)::numeric + pc.prior_strength, 0))
  ) AS team_keep_times_opponent_keep_all_smoothed
FROM request_rows rr
CROSS JOIN prior_cfg pc
LEFT JOIN veto_history tv
  ON tv.team_hltv_id = rr.team_hltv_id
 AND tv.candidate_map = rr.candidate_map
LEFT JOIN veto_history ov
  ON ov.team_hltv_id = rr.opponent_hltv_id
 AND ov.candidate_map = rr.candidate_map
LEFT JOIN team_map_history tm
  ON tm.team_hltv_id = rr.team_hltv_id
 AND tm.candidate_map = rr.candidate_map
LEFT JOIN team_map_history om
  ON om.team_hltv_id = rr.opponent_hltv_id
 AND om.candidate_map = rr.candidate_map
LEFT JOIN team_form_history tf
  ON tf.team_hltv_id = rr.team_hltv_id
LEFT JOIN team_form_history ofm
  ON ofm.team_hltv_id = rr.opponent_hltv_id
LEFT JOIN team_rankings tr
  ON tr.team_hltv_id = rr.team_hltv_id
LEFT JOIN team_rankings orr
  ON orr.team_hltv_id = rr.opponent_hltv_id
LEFT JOIN h2h_match_history h2h
  ON h2h.team_hltv_id = rr.team_hltv_id
 AND h2h.opponent_hltv_id = rr.opponent_hltv_id
LEFT JOIN h2h_map_history h2h_map
  ON h2h_map.team_hltv_id = rr.team_hltv_id
 AND h2h_map.opponent_hltv_id = rr.opponent_hltv_id
 AND h2h_map.candidate_map = rr.candidate_map
LEFT JOIN opportunity_history th
  ON th.team_hltv_id = rr.team_hltv_id
 AND th.candidate_map = rr.candidate_map
LEFT JOIN opportunity_history oh
  ON oh.team_hltv_id = rr.opponent_hltv_id
 AND oh.candidate_map = rr.candidate_map
LEFT JOIN global_priors gp
  ON gp.candidate_map = rr.candidate_map
ORDER BY rr.team_role, rr.candidate_map;
$$;

-- V2 Unordered Team-Pick Scoring Features
-- Grain: one row per (team_role, candidate_map) for active v2 map pool.
-- Pre-veto scoring without starter conditioning.
-- Usage:
--   SELECT *
--   FROM hltv_ml.f_team_pick_unordered_v2_scoring_features(
--       p_match_datetime => TIMESTAMP '2026-03-01 18:00:00',
--       p_best_of => 3,
--       p_match_format => 'Online',
--       p_team_x_hltv_id => 6665,
--       p_team_y_hltv_id => 4608
--   );
CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_unordered_v2_scoring_features(
  p_match_datetime TIMESTAMP,
  p_best_of INTEGER,
  p_match_format TEXT,
  p_team_x_hltv_id INTEGER,
  p_team_y_hltv_id INTEGER
)
RETURNS TABLE (
  team_role TEXT,
  match_datetime TIMESTAMP,
  best_of INTEGER,
  match_format TEXT,
  team_hltv_id INTEGER,
  opponent_hltv_id INTEGER,
  candidate_map TEXT,

  team_ban_rate_all NUMERIC,
  team_pick_rate_all NUMERIC,
  team_first_ban_rate_all NUMERIC,
  team_second_ban_rate_all NUMERIC,
  team_first_pick_rate_all NUMERIC,
  team_avg_ban_sequence_all NUMERIC,
  team_avg_pick_sequence_all NUMERIC,
  team_ban_rate_90d NUMERIC,
  team_pick_rate_90d NUMERIC,
  team_series_wr_when_map_played_all NUMERIC,
  team_series_wr_when_map_played_180d NUMERIC,
  team_win_rate_30d NUMERIC,
  team_win_rate_90d NUMERIC,
  team_days_since_last_match NUMERIC,
  team_opportunity_count_all BIGINT,
  team_opportunity_count_90d BIGINT,
  team_leftover_rate_all NUMERIC,
  team_leftover_rate_90d NUMERIC,
  team_ban_rate_all_smoothed NUMERIC,
  team_pick_rate_all_smoothed NUMERIC,
  team_leftover_rate_all_smoothed NUMERIC,
  team_ban_rate_90d_smoothed NUMERIC,
  team_pick_rate_90d_smoothed NUMERIC,
  team_leftover_rate_90d_smoothed NUMERIC,

  opponent_ban_rate_all NUMERIC,
  opponent_pick_rate_all NUMERIC,
  opponent_first_ban_rate_all NUMERIC,
  opponent_second_ban_rate_all NUMERIC,
  opponent_first_pick_rate_all NUMERIC,
  opponent_avg_ban_sequence_all NUMERIC,
  opponent_avg_pick_sequence_all NUMERIC,
  opponent_ban_rate_90d NUMERIC,
  opponent_pick_rate_90d NUMERIC,
  opponent_series_wr_when_map_played_all NUMERIC,
  opponent_series_wr_when_map_played_180d NUMERIC,
  opponent_win_rate_30d NUMERIC,
  opponent_win_rate_90d NUMERIC,
  opponent_days_since_last_match NUMERIC,
  opponent_opportunity_count_all BIGINT,
  opponent_opportunity_count_90d BIGINT,
  opponent_leftover_rate_all NUMERIC,
  opponent_leftover_rate_90d NUMERIC,
  opponent_ban_rate_all_smoothed NUMERIC,
  opponent_pick_rate_all_smoothed NUMERIC,
  opponent_leftover_rate_all_smoothed NUMERIC,
  opponent_ban_rate_90d_smoothed NUMERIC,
  opponent_pick_rate_90d_smoothed NUMERIC,
  opponent_leftover_rate_90d_smoothed NUMERIC,

  team_rank_asof INTEGER,
  opponent_rank_asof INTEGER,
  rank_diff_team_minus_opponent INTEGER,
  team_points_asof INTEGER,
  opponent_points_asof INTEGER,
  points_diff_team_minus_opponent INTEGER,
  global_team_ban_rate_best_of_all NUMERIC,
  global_team_pick_rate_best_of_all NUMERIC,
  global_leftover_rate_best_of_all NUMERIC,

  h2h_match_count_all BIGINT,
  h2h_team_win_rate_all NUMERIC,
  h2h_candidate_map_count_all BIGINT,
  h2h_team_win_rate_candidate_map_all NUMERIC,

  team_pick_minus_opponent_ban_all NUMERIC,
  opponent_pick_minus_team_ban_all NUMERIC,
  team_avg_pick_sequence_minus_opponent_avg_pick_sequence NUMERIC,
  team_avg_ban_sequence_minus_opponent_avg_ban_sequence NUMERIC,
  team_series_wr_minus_opponent_series_wr_when_map_played_all NUMERIC,
  team_win_rate_30d_minus_opponent_win_rate_30d NUMERIC,
  team_pick_minus_opponent_ban_all_smoothed NUMERIC,
  team_pick_minus_opponent_ban_90d_smoothed NUMERIC,
  team_ban_minus_opponent_pick_all_smoothed NUMERIC,
  team_ban_minus_opponent_pick_90d_smoothed NUMERIC,
  team_keep_rate_all_smoothed NUMERIC,
  opponent_keep_rate_all_smoothed NUMERIC,
  team_keep_minus_opponent_keep_all_smoothed NUMERIC,
  team_keep_times_opponent_keep_all_smoothed NUMERIC
)
LANGUAGE SQL
AS $$
WITH map_grid AS (
  SELECT map_name AS candidate_map
  FROM hltv_ml.v_map_prediction_v2_active_map_pool
),
team_grid AS (
  SELECT
    p_team_x_hltv_id AS team_hltv_id,
    p_team_y_hltv_id AS opponent_hltv_id,
    'team_x' AS team_role
  UNION ALL
  SELECT
    p_team_y_hltv_id AS team_hltv_id,
    p_team_x_hltv_id AS opponent_hltv_id,
    'team_y' AS team_role
),
-- Leakage safety remains enforced inside the shared helper via:
-- AND ve.match_datetime < p_match_datetime
-- AND tmr.match_datetime < p_match_datetime
base AS (
  SELECT *
  FROM hltv_ml.f_v2_team_matchup_feature_frame(
    p_match_datetime => p_match_datetime,
    p_best_of => p_best_of,
    p_match_format => p_match_format,
    p_team_x_hltv_id => p_team_x_hltv_id,
    p_team_y_hltv_id => p_team_y_hltv_id
  )
)
SELECT b.*
FROM team_grid tg
JOIN map_grid g
  ON TRUE
JOIN base b
  ON b.team_role = tg.team_role
 AND b.team_hltv_id = tg.team_hltv_id
 AND b.opponent_hltv_id = tg.opponent_hltv_id
 AND b.candidate_map = g.candidate_map
ORDER BY tg.team_role, g.candidate_map;
$$;

-- V2 Ordered Team-Pick Scoring Features (Starter-Conditioned)
-- Grain: one row per (team_role, candidate_map) for active v2 map pool.
-- Pre-veto scoring with starter conditioning (starting_team_hltv_id, starting_team_side).
-- Usage:
--   SELECT *
--   FROM hltv_ml.f_team_pick_ordered_v2_scoring_features(
--       p_match_datetime => TIMESTAMP '2026-03-01 18:00:00',
--       p_best_of => 3,
--       p_match_format => 'Online',
--       p_team_x_hltv_id => 6665,
--       p_team_y_hltv_id => 4608,
--       p_starting_team_hltv_id => 6665
--   );
CREATE OR REPLACE FUNCTION hltv_ml.f_team_pick_ordered_v2_scoring_features(
  p_match_datetime TIMESTAMP,
  p_best_of INTEGER,
  p_match_format TEXT,
  p_team_x_hltv_id INTEGER,
  p_team_y_hltv_id INTEGER,
  p_starting_team_hltv_id INTEGER
)
RETURNS TABLE (
  team_role TEXT,
  starting_team_hltv_id INTEGER,
  starting_team_side TEXT,
  match_datetime TIMESTAMP,
  best_of INTEGER,
  match_format TEXT,
  team_hltv_id INTEGER,
  opponent_hltv_id INTEGER,
  candidate_map TEXT,

  team_ban_rate_all NUMERIC,
  team_pick_rate_all NUMERIC,
  team_first_ban_rate_all NUMERIC,
  team_second_ban_rate_all NUMERIC,
  team_first_pick_rate_all NUMERIC,
  team_avg_ban_sequence_all NUMERIC,
  team_avg_pick_sequence_all NUMERIC,
  team_ban_rate_90d NUMERIC,
  team_pick_rate_90d NUMERIC,
  team_series_wr_when_map_played_all NUMERIC,
  team_series_wr_when_map_played_180d NUMERIC,
  team_win_rate_30d NUMERIC,
  team_win_rate_90d NUMERIC,
  team_days_since_last_match NUMERIC,
  team_opportunity_count_all BIGINT,
  team_opportunity_count_90d BIGINT,
  team_leftover_rate_all NUMERIC,
  team_leftover_rate_90d NUMERIC,
  team_ban_rate_all_smoothed NUMERIC,
  team_pick_rate_all_smoothed NUMERIC,
  team_leftover_rate_all_smoothed NUMERIC,
  team_ban_rate_90d_smoothed NUMERIC,
  team_pick_rate_90d_smoothed NUMERIC,
  team_leftover_rate_90d_smoothed NUMERIC,

  opponent_ban_rate_all NUMERIC,
  opponent_pick_rate_all NUMERIC,
  opponent_first_ban_rate_all NUMERIC,
  opponent_second_ban_rate_all NUMERIC,
  opponent_first_pick_rate_all NUMERIC,
  opponent_avg_ban_sequence_all NUMERIC,
  opponent_avg_pick_sequence_all NUMERIC,
  opponent_ban_rate_90d NUMERIC,
  opponent_pick_rate_90d NUMERIC,
  opponent_series_wr_when_map_played_all NUMERIC,
  opponent_series_wr_when_map_played_180d NUMERIC,
  opponent_win_rate_30d NUMERIC,
  opponent_win_rate_90d NUMERIC,
  opponent_days_since_last_match NUMERIC,
  opponent_opportunity_count_all BIGINT,
  opponent_opportunity_count_90d BIGINT,
  opponent_leftover_rate_all NUMERIC,
  opponent_leftover_rate_90d NUMERIC,
  opponent_ban_rate_all_smoothed NUMERIC,
  opponent_pick_rate_all_smoothed NUMERIC,
  opponent_leftover_rate_all_smoothed NUMERIC,
  opponent_ban_rate_90d_smoothed NUMERIC,
  opponent_pick_rate_90d_smoothed NUMERIC,
  opponent_leftover_rate_90d_smoothed NUMERIC,

  team_rank_asof INTEGER,
  opponent_rank_asof INTEGER,
  rank_diff_team_minus_opponent INTEGER,
  team_points_asof INTEGER,
  opponent_points_asof INTEGER,
  points_diff_team_minus_opponent INTEGER,
  global_team_ban_rate_best_of_all NUMERIC,
  global_team_pick_rate_best_of_all NUMERIC,
  global_leftover_rate_best_of_all NUMERIC,

  h2h_match_count_all BIGINT,
  h2h_team_win_rate_all NUMERIC,
  h2h_candidate_map_count_all BIGINT,
  h2h_team_win_rate_candidate_map_all NUMERIC,

  team_pick_minus_opponent_ban_all NUMERIC,
  opponent_pick_minus_team_ban_all NUMERIC,
  team_avg_pick_sequence_minus_opponent_avg_pick_sequence NUMERIC,
  team_avg_ban_sequence_minus_opponent_avg_ban_sequence NUMERIC,
  team_series_wr_minus_opponent_series_wr_when_map_played_all NUMERIC,
  team_win_rate_30d_minus_opponent_win_rate_30d NUMERIC,
  team_pick_minus_opponent_ban_all_smoothed NUMERIC,
  team_pick_minus_opponent_ban_90d_smoothed NUMERIC,
  team_ban_minus_opponent_pick_all_smoothed NUMERIC,
  team_ban_minus_opponent_pick_90d_smoothed NUMERIC,
  team_keep_rate_all_smoothed NUMERIC,
  opponent_keep_rate_all_smoothed NUMERIC,
  team_keep_minus_opponent_keep_all_smoothed NUMERIC,
  team_keep_times_opponent_keep_all_smoothed NUMERIC
)
LANGUAGE SQL
AS $$
WITH map_grid AS (
  SELECT map_name AS candidate_map
  FROM hltv_ml.v_map_prediction_v2_active_map_pool
),
starter_context AS (
  SELECT
    CASE
      WHEN p_starting_team_hltv_id = p_team_x_hltv_id THEN p_team_x_hltv_id
      WHEN p_starting_team_hltv_id = p_team_y_hltv_id THEN p_team_y_hltv_id
      ELSE NULL
    END AS starting_team_hltv_id,
    CASE
      WHEN p_starting_team_hltv_id = p_team_x_hltv_id THEN 'team_x'
      WHEN p_starting_team_hltv_id = p_team_y_hltv_id THEN 'team_y'
      ELSE NULL
    END AS starting_team_side
),
team_grid AS (
  SELECT
    p_team_x_hltv_id AS team_hltv_id,
    p_team_y_hltv_id AS opponent_hltv_id,
    'team_x' AS team_role
  UNION ALL
  SELECT
    p_team_y_hltv_id AS team_hltv_id,
    p_team_x_hltv_id AS opponent_hltv_id,
    'team_y' AS team_role
),
-- Leakage safety remains enforced inside the shared helper via:
-- AND ve.match_datetime < p_match_datetime
-- AND tmr.match_datetime < p_match_datetime
base AS (
  SELECT *
  FROM hltv_ml.f_v2_team_matchup_feature_frame(
    p_match_datetime => p_match_datetime,
    p_best_of => p_best_of,
    p_match_format => p_match_format,
    p_team_x_hltv_id => p_team_x_hltv_id,
    p_team_y_hltv_id => p_team_y_hltv_id
  )
)
SELECT
  b.team_role,
  sc.starting_team_hltv_id,
  sc.starting_team_side,
  b.match_datetime,
  b.best_of,
  b.match_format,
  b.team_hltv_id,
  b.opponent_hltv_id,
  b.candidate_map,
  b.team_ban_rate_all,
  b.team_pick_rate_all,
  b.team_first_ban_rate_all,
  b.team_second_ban_rate_all,
  b.team_first_pick_rate_all,
  b.team_avg_ban_sequence_all,
  b.team_avg_pick_sequence_all,
  b.team_ban_rate_90d,
  b.team_pick_rate_90d,
  b.team_series_wr_when_map_played_all,
  b.team_series_wr_when_map_played_180d,
  b.team_win_rate_30d,
  b.team_win_rate_90d,
  b.team_days_since_last_match,
  b.team_opportunity_count_all,
  b.team_opportunity_count_90d,
  b.team_leftover_rate_all,
  b.team_leftover_rate_90d,
  b.team_ban_rate_all_smoothed,
  b.team_pick_rate_all_smoothed,
  b.team_leftover_rate_all_smoothed,
  b.team_ban_rate_90d_smoothed,
  b.team_pick_rate_90d_smoothed,
  b.team_leftover_rate_90d_smoothed,
  b.opponent_ban_rate_all,
  b.opponent_pick_rate_all,
  b.opponent_first_ban_rate_all,
  b.opponent_second_ban_rate_all,
  b.opponent_first_pick_rate_all,
  b.opponent_avg_ban_sequence_all,
  b.opponent_avg_pick_sequence_all,
  b.opponent_ban_rate_90d,
  b.opponent_pick_rate_90d,
  b.opponent_series_wr_when_map_played_all,
  b.opponent_series_wr_when_map_played_180d,
  b.opponent_win_rate_30d,
  b.opponent_win_rate_90d,
  b.opponent_days_since_last_match,
  b.opponent_opportunity_count_all,
  b.opponent_opportunity_count_90d,
  b.opponent_leftover_rate_all,
  b.opponent_leftover_rate_90d,
  b.opponent_ban_rate_all_smoothed,
  b.opponent_pick_rate_all_smoothed,
  b.opponent_leftover_rate_all_smoothed,
  b.opponent_ban_rate_90d_smoothed,
  b.opponent_pick_rate_90d_smoothed,
  b.opponent_leftover_rate_90d_smoothed,
  b.team_rank_asof,
  b.opponent_rank_asof,
  b.rank_diff_team_minus_opponent,
  b.team_points_asof,
  b.opponent_points_asof,
  b.points_diff_team_minus_opponent,
  b.global_team_ban_rate_best_of_all,
  b.global_team_pick_rate_best_of_all,
  b.global_leftover_rate_best_of_all,
  b.h2h_match_count_all,
  b.h2h_team_win_rate_all,
  b.h2h_candidate_map_count_all,
  b.h2h_team_win_rate_candidate_map_all,
  b.team_pick_minus_opponent_ban_all,
  b.opponent_pick_minus_team_ban_all,
  b.team_avg_pick_sequence_minus_opponent_avg_pick_sequence,
  b.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  b.team_series_wr_minus_opponent_series_wr_when_map_played_all,
  b.team_win_rate_30d_minus_opponent_win_rate_30d,
  b.team_pick_minus_opponent_ban_all_smoothed,
  b.team_pick_minus_opponent_ban_90d_smoothed,
  b.team_ban_minus_opponent_pick_all_smoothed,
  b.team_ban_minus_opponent_pick_90d_smoothed,
  b.team_keep_rate_all_smoothed,
  b.opponent_keep_rate_all_smoothed,
  b.team_keep_minus_opponent_keep_all_smoothed,
  b.team_keep_times_opponent_keep_all_smoothed
FROM map_grid g
CROSS JOIN starter_context sc
JOIN team_grid tg
  ON TRUE
JOIN base b
  ON b.team_role = tg.team_role
 AND b.team_hltv_id = tg.team_hltv_id
 AND b.opponent_hltv_id = tg.opponent_hltv_id
 AND b.candidate_map = g.candidate_map
ORDER BY tg.team_role, g.candidate_map;
$$;

-- V2 Leftover Scoring Features
-- Grain: one row per candidate_map for active v2 map pool.
-- Pre-veto scoring for predicting the final leftover map.
-- Usage:
--   SELECT *
--   FROM hltv_ml.f_leftover_v2_scoring_features(
--       p_match_datetime => TIMESTAMP '2026-03-01 18:00:00',
--       p_best_of => 3,
--       p_match_format => 'Online',
--       p_team_x_hltv_id => 6665,
--       p_team_y_hltv_id => 4608
--   );
CREATE OR REPLACE FUNCTION hltv_ml.f_leftover_v2_scoring_features(
  p_match_datetime TIMESTAMP,
  p_best_of INTEGER,
  p_match_format TEXT,
  p_team_x_hltv_id INTEGER,
  p_team_y_hltv_id INTEGER
)
RETURNS TABLE (
  match_datetime TIMESTAMP,
  best_of INTEGER,
  match_format TEXT,
  team_x_hltv_id INTEGER,
  team_y_hltv_id INTEGER,
  candidate_map TEXT,

  x_ban_rate_all NUMERIC,
  x_pick_rate_all NUMERIC,
  x_first_ban_rate_all NUMERIC,
  x_second_ban_rate_all NUMERIC,
  x_first_pick_rate_all NUMERIC,
  x_avg_ban_sequence_all NUMERIC,
  x_avg_pick_sequence_all NUMERIC,
  x_ban_rate_90d NUMERIC,
  x_pick_rate_90d NUMERIC,
  x_series_wr_when_map_played_all NUMERIC,
  x_series_wr_when_map_played_180d NUMERIC,
  x_win_rate_30d NUMERIC,
  x_win_rate_90d NUMERIC,
  x_days_since_last_match NUMERIC,
  x_opportunity_count_all BIGINT,
  x_opportunity_count_90d BIGINT,
  x_leftover_rate_all NUMERIC,
  x_leftover_rate_90d NUMERIC,
  x_ban_rate_all_smoothed NUMERIC,
  x_pick_rate_all_smoothed NUMERIC,
  x_leftover_rate_all_smoothed NUMERIC,
  x_ban_rate_90d_smoothed NUMERIC,
  x_pick_rate_90d_smoothed NUMERIC,
  x_leftover_rate_90d_smoothed NUMERIC,

  y_ban_rate_all NUMERIC,
  y_pick_rate_all NUMERIC,
  y_first_ban_rate_all NUMERIC,
  y_second_ban_rate_all NUMERIC,
  y_first_pick_rate_all NUMERIC,
  y_avg_ban_sequence_all NUMERIC,
  y_avg_pick_sequence_all NUMERIC,
  y_ban_rate_90d NUMERIC,
  y_pick_rate_90d NUMERIC,
  y_series_wr_when_map_played_all NUMERIC,
  y_series_wr_when_map_played_180d NUMERIC,
  y_win_rate_30d NUMERIC,
  y_win_rate_90d NUMERIC,
  y_days_since_last_match NUMERIC,
  y_opportunity_count_all BIGINT,
  y_opportunity_count_90d BIGINT,
  y_leftover_rate_all NUMERIC,
  y_leftover_rate_90d NUMERIC,
  y_ban_rate_all_smoothed NUMERIC,
  y_pick_rate_all_smoothed NUMERIC,
  y_leftover_rate_all_smoothed NUMERIC,
  y_ban_rate_90d_smoothed NUMERIC,
  y_pick_rate_90d_smoothed NUMERIC,
  y_leftover_rate_90d_smoothed NUMERIC,

  x_rank_asof INTEGER,
  y_rank_asof INTEGER,
  rank_diff_x_minus_y INTEGER,
  x_points_asof INTEGER,
  y_points_asof INTEGER,
  points_diff_x_minus_y INTEGER,
  global_ban_rate_best_of_all NUMERIC,
  global_pick_rate_best_of_all NUMERIC,
  global_leftover_rate_best_of_all NUMERIC,

  h2h_match_count_all BIGINT,
  h2h_x_win_rate_all NUMERIC,
  h2h_candidate_map_count_all BIGINT,
  h2h_x_win_rate_candidate_map_all NUMERIC,

  x_pick_minus_y_ban_all NUMERIC,
  y_pick_minus_x_ban_all NUMERIC,
  x_avg_pick_sequence_minus_y_avg_pick_sequence NUMERIC,
  x_avg_ban_sequence_minus_y_avg_ban_sequence NUMERIC,
  x_series_wr_minus_y_series_wr_when_map_played_all NUMERIC,
  x_win_rate_30d_minus_y_win_rate_30d NUMERIC,
  x_keep_rate_all_smoothed NUMERIC,
  y_keep_rate_all_smoothed NUMERIC,
  x_keep_minus_y_keep_all_smoothed NUMERIC,
  x_keep_times_y_keep_all_smoothed NUMERIC,
  combined_pick_rate_all_smoothed NUMERIC,
  combined_ban_rate_all_smoothed NUMERIC,
  combined_leftover_rate_all_smoothed NUMERIC
)
LANGUAGE SQL
AS $$
WITH map_grid AS (
  SELECT map_name AS candidate_map
  FROM hltv_ml.v_map_prediction_v2_active_map_pool
),
base AS (
  -- Leakage safety remains enforced inside the shared helper via:
  -- AND ve.match_datetime < p_match_datetime
  -- AND tmr.match_datetime < p_match_datetime
  SELECT *
  FROM hltv_ml.f_v2_team_matchup_feature_frame(
    p_match_datetime => p_match_datetime,
    p_best_of => p_best_of,
    p_match_format => p_match_format,
    p_team_x_hltv_id => p_team_x_hltv_id,
    p_team_y_hltv_id => p_team_y_hltv_id
  )
),
x_base AS (
  SELECT *
  FROM base
  WHERE team_hltv_id = p_team_x_hltv_id
),
y_base AS (
  SELECT *
  FROM base
  WHERE team_hltv_id = p_team_y_hltv_id
)
SELECT
  p_match_datetime AS match_datetime,
  p_best_of AS best_of,
  p_match_format AS match_format,
  p_team_x_hltv_id AS team_x_hltv_id,
  p_team_y_hltv_id AS team_y_hltv_id,
  g.candidate_map,
  xb.team_ban_rate_all AS x_ban_rate_all,
  xb.team_pick_rate_all AS x_pick_rate_all,
  xb.team_first_ban_rate_all AS x_first_ban_rate_all,
  xb.team_second_ban_rate_all AS x_second_ban_rate_all,
  xb.team_first_pick_rate_all AS x_first_pick_rate_all,
  xb.team_avg_ban_sequence_all AS x_avg_ban_sequence_all,
  xb.team_avg_pick_sequence_all AS x_avg_pick_sequence_all,
  xb.team_ban_rate_90d AS x_ban_rate_90d,
  xb.team_pick_rate_90d AS x_pick_rate_90d,
  xb.team_series_wr_when_map_played_all AS x_series_wr_when_map_played_all,
  xb.team_series_wr_when_map_played_180d AS x_series_wr_when_map_played_180d,
  xb.team_win_rate_30d AS x_win_rate_30d,
  xb.team_win_rate_90d AS x_win_rate_90d,
  xb.team_days_since_last_match AS x_days_since_last_match,
  xb.team_opportunity_count_all AS x_opportunity_count_all,
  xb.team_opportunity_count_90d AS x_opportunity_count_90d,
  xb.team_leftover_rate_all AS x_leftover_rate_all,
  xb.team_leftover_rate_90d AS x_leftover_rate_90d,
  xb.team_ban_rate_all_smoothed AS x_ban_rate_all_smoothed,
  xb.team_pick_rate_all_smoothed AS x_pick_rate_all_smoothed,
  xb.team_leftover_rate_all_smoothed AS x_leftover_rate_all_smoothed,
  xb.team_ban_rate_90d_smoothed AS x_ban_rate_90d_smoothed,
  xb.team_pick_rate_90d_smoothed AS x_pick_rate_90d_smoothed,
  xb.team_leftover_rate_90d_smoothed AS x_leftover_rate_90d_smoothed,
  yb.team_ban_rate_all AS y_ban_rate_all,
  yb.team_pick_rate_all AS y_pick_rate_all,
  yb.team_first_ban_rate_all AS y_first_ban_rate_all,
  yb.team_second_ban_rate_all AS y_second_ban_rate_all,
  yb.team_first_pick_rate_all AS y_first_pick_rate_all,
  yb.team_avg_ban_sequence_all AS y_avg_ban_sequence_all,
  yb.team_avg_pick_sequence_all AS y_avg_pick_sequence_all,
  yb.team_ban_rate_90d AS y_ban_rate_90d,
  yb.team_pick_rate_90d AS y_pick_rate_90d,
  yb.team_series_wr_when_map_played_all AS y_series_wr_when_map_played_all,
  yb.team_series_wr_when_map_played_180d AS y_series_wr_when_map_played_180d,
  yb.team_win_rate_30d AS y_win_rate_30d,
  yb.team_win_rate_90d AS y_win_rate_90d,
  yb.team_days_since_last_match AS y_days_since_last_match,
  yb.team_opportunity_count_all AS y_opportunity_count_all,
  yb.team_opportunity_count_90d AS y_opportunity_count_90d,
  yb.team_leftover_rate_all AS y_leftover_rate_all,
  yb.team_leftover_rate_90d AS y_leftover_rate_90d,
  yb.team_ban_rate_all_smoothed AS y_ban_rate_all_smoothed,
  yb.team_pick_rate_all_smoothed AS y_pick_rate_all_smoothed,
  yb.team_leftover_rate_all_smoothed AS y_leftover_rate_all_smoothed,
  yb.team_ban_rate_90d_smoothed AS y_ban_rate_90d_smoothed,
  yb.team_pick_rate_90d_smoothed AS y_pick_rate_90d_smoothed,
  yb.team_leftover_rate_90d_smoothed AS y_leftover_rate_90d_smoothed,
  xb.team_rank_asof AS x_rank_asof,
  yb.team_rank_asof AS y_rank_asof,
  (xb.team_rank_asof - yb.team_rank_asof) AS rank_diff_x_minus_y,
  xb.team_points_asof AS x_points_asof,
  yb.team_points_asof AS y_points_asof,
  (xb.team_points_asof - yb.team_points_asof) AS points_diff_x_minus_y,
  xb.global_team_ban_rate_best_of_all AS global_ban_rate_best_of_all,
  xb.global_team_pick_rate_best_of_all AS global_pick_rate_best_of_all,
  xb.global_leftover_rate_best_of_all AS global_leftover_rate_best_of_all,
  xb.h2h_match_count_all AS h2h_match_count_all,
  xb.h2h_team_win_rate_all AS h2h_x_win_rate_all,
  xb.h2h_candidate_map_count_all AS h2h_candidate_map_count_all,
  xb.h2h_team_win_rate_candidate_map_all AS h2h_x_win_rate_candidate_map_all,
  xb.team_pick_minus_opponent_ban_all AS x_pick_minus_y_ban_all,
  xb.opponent_pick_minus_team_ban_all AS y_pick_minus_x_ban_all,
  xb.team_avg_pick_sequence_minus_opponent_avg_pick_sequence AS x_avg_pick_sequence_minus_y_avg_pick_sequence,
  xb.team_avg_ban_sequence_minus_opponent_avg_ban_sequence AS x_avg_ban_sequence_minus_y_avg_ban_sequence,
  xb.team_series_wr_minus_opponent_series_wr_when_map_played_all AS x_series_wr_minus_y_series_wr_when_map_played_all,
  xb.team_win_rate_30d_minus_opponent_win_rate_30d AS x_win_rate_30d_minus_y_win_rate_30d,
  xb.team_keep_rate_all_smoothed AS x_keep_rate_all_smoothed,
  yb.team_keep_rate_all_smoothed AS y_keep_rate_all_smoothed,
  xb.team_keep_minus_opponent_keep_all_smoothed AS x_keep_minus_y_keep_all_smoothed,
  xb.team_keep_times_opponent_keep_all_smoothed AS x_keep_times_y_keep_all_smoothed,
  xb.team_pick_rate_all_smoothed + yb.team_pick_rate_all_smoothed AS combined_pick_rate_all_smoothed,
  xb.team_ban_rate_all_smoothed + yb.team_ban_rate_all_smoothed AS combined_ban_rate_all_smoothed,
  xb.team_leftover_rate_all_smoothed + yb.team_leftover_rate_all_smoothed AS combined_leftover_rate_all_smoothed
FROM map_grid g
LEFT JOIN x_base xb
  ON xb.candidate_map = g.candidate_map
LEFT JOIN y_base yb
  ON yb.candidate_map = g.candidate_map
ORDER BY g.candidate_map;
$$;

-- =============================================================================
-- ordered-v2 scoring: emits one row per candidate map for a provided veto prefix.
-- Supports inference-time partial veto inputs while preserving ordered-v1 functions.
-- =============================================================================

CREATE OR REPLACE FUNCTION hltv_ml.f_map_prediction_ordered_v2_scoring_features(
  p_match_datetime TIMESTAMP,
  p_best_of INTEGER,
  p_match_format TEXT,
  p_team_x_hltv_id INTEGER,
  p_team_y_hltv_id INTEGER,
  p_veto_prefix JSONB DEFAULT '[]'::jsonb,
  p_next_actor_team_hltv_id INTEGER DEFAULT NULL,
  p_next_action TEXT DEFAULT NULL
)
RETURNS TABLE (
  match_datetime TIMESTAMP,
  best_of INTEGER,
  match_format TEXT,
  team_x_hltv_id INTEGER,
  team_y_hltv_id INTEGER,
  veto_step_index INTEGER,
  prefix_event_count INTEGER,
  prefix_state TEXT,
  next_actor_team_hltv_id INTEGER,
  next_actor_role TEXT,
  next_action TEXT,
  candidate_map TEXT,
  is_candidate_available INTEGER,
  remaining_map_count INTEGER,
  remaining_map_mask TEXT,
  remaining_maps TEXT[]
)
LANGUAGE SQL
AS $$
WITH prefix_events AS (
  SELECT
    pe.veto_step_index,
    pe.actor_team_hltv_id,
    pe.actor_role,
    pe.actor_action,
    pe.action_map
  FROM hltv_ml.f_map_prediction_ordered_v2_parse_prefix_actions(
    p_prefix_actions => p_veto_prefix,
    p_team_x_hltv_id => p_team_x_hltv_id,
    p_team_y_hltv_id => p_team_y_hltv_id
  ) pe
),
prefix_used_maps AS (
  SELECT DISTINCT
    pe.action_map
  FROM prefix_events pe
  WHERE pe.actor_action IN ('ban', 'pick', 'leftover')
    AND pe.action_map IS NOT NULL
),
prefix_summary AS (
  SELECT
    COALESCE(MAX(pe.veto_step_index), 0)::integer AS prefix_event_count,
    COALESCE(
      STRING_AGG(
        CONCAT(
          pe.veto_step_index::text,
          ':',
          pe.actor_role,
          ':',
          COALESCE(pe.actor_action, ''),
          ':',
          COALESCE(pe.action_map, '')
        ),
        ' | '
        ORDER BY pe.veto_step_index
      ),
      ''
    ) AS prefix_state
  FROM prefix_events pe
),
next_step AS (
  SELECT
    (ps.prefix_event_count + 1)::integer AS veto_step_index,
    ps.prefix_event_count,
    ps.prefix_state,
    COALESCE(
      p_next_actor_team_hltv_id,
      CASE
        WHEN MOD(ps.prefix_event_count, 2) = 0 THEN p_team_x_hltv_id
        ELSE p_team_y_hltv_id
      END
    ) AS next_actor_team_hltv_id,
    hltv_ml.f_map_prediction_normalize_veto_action(p_next_action, NULL) AS next_action
  FROM prefix_summary ps
),
remaining_mask AS (
  SELECT
    COUNT(*) FILTER (WHERE pum.action_map IS NULL)::integer AS remaining_map_count,
    STRING_AGG(
      CONCAT(mu.map_name, ':', CASE WHEN pum.action_map IS NULL THEN '1' ELSE '0' END),
      ','
      ORDER BY mu.map_name
    ) AS remaining_map_mask,
    ARRAY_AGG(mu.map_name ORDER BY mu.map_name) FILTER (WHERE pum.action_map IS NULL) AS remaining_maps
  FROM hltv_ml.v_map_prediction_map_universe mu
  LEFT JOIN prefix_used_maps pum
    ON pum.action_map = mu.map_name
)
SELECT
  p_match_datetime AS match_datetime,
  p_best_of AS best_of,
  p_match_format AS match_format,
  p_team_x_hltv_id AS team_x_hltv_id,
  p_team_y_hltv_id AS team_y_hltv_id,
  ns.veto_step_index,
  ns.prefix_event_count,
  ns.prefix_state,
  ns.next_actor_team_hltv_id,
  CASE
    WHEN ns.next_actor_team_hltv_id IS NOT DISTINCT FROM p_team_x_hltv_id THEN 'team_x'
    WHEN ns.next_actor_team_hltv_id IS NOT DISTINCT FROM p_team_y_hltv_id THEN 'team_y'
    ELSE 'unknown'
  END AS next_actor_role,
  ns.next_action,
  mu.map_name AS candidate_map,
  CASE WHEN pum.action_map IS NULL THEN 1 ELSE 0 END AS is_candidate_available,
  rm.remaining_map_count,
  COALESCE(rm.remaining_map_mask, '') AS remaining_map_mask,
  COALESCE(rm.remaining_maps, ARRAY[]::TEXT[]) AS remaining_maps
FROM hltv_ml.v_map_prediction_map_universe mu
CROSS JOIN next_step ns
CROSS JOIN remaining_mask rm
LEFT JOIN prefix_used_maps pum
  ON pum.action_map = mu.map_name
WHERE p_best_of IN (1, 3, 5)
ORDER BY mu.map_name;
$$;
