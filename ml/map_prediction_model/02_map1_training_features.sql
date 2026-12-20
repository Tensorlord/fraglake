-- =============================================================================
-- 02_map1_training_features.sql
-- -----------------------------------------------------------------------------
-- Creates training feature view for map-1 prediction.
-- Grain: one row per (historical_match, candidate_map).
-- Label: is_map1_label (1 if candidate_map was actual map1, else 0).
--
-- Leakage policy:
--   Every historical feature uses only rows strictly before match_datetime.
--
-- Important modeling note:
--   This schema has match winner at series level (winner_team_hltv_id), not per-map
--   winners. Therefore map performance features use a proxy:
--   "series_win_rate_when_map_played".
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_map1_training_features AS
WITH training_matches AS (
  SELECT
    mb.match_key,
    mb.hltv_match_id,
    mb.match_datetime,
    mb.match_date,
    mb.event_key,
    mb.event_name,
    mb.best_of,
    mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id,
    mb.team1_name AS team_x_name,
    mb.team2_hltv_id AS team_y_hltv_id,
    mb.team2_name AS team_y_name,
    mb.map1_name
  FROM hltv_ml.v_map_prediction_match_base mb
  WHERE mb.map1_name IS NOT NULL
    AND mb.map1_name <> ''
    AND mb.map1_name <> 'train'
),
match_map_grid AS (
  SELECT
    tm.*,
    mu.map_name AS candidate_map,
    CASE WHEN tm.map1_name = mu.map_name THEN 1 ELSE 0 END AS is_map1_label
  FROM training_matches tm
  CROSS JOIN hltv_ml.v_map_prediction_map_universe mu
)
SELECT
  g.match_key,
  g.hltv_match_id,
  g.match_datetime,
  g.match_date,
  g.event_key,
  g.event_name,
  g.best_of,
  g.match_format,
  g.team_x_hltv_id,
  g.team_x_name,
  g.team_y_hltv_id,
  g.team_y_name,
  g.candidate_map,
  g.map1_name AS actual_map1,
  g.is_map1_label,

  COALESCE(xv_all.veto_matches_all, 0) AS x_veto_matches_all,
  COALESCE(xv_all.ban_count_all, 0) AS x_ban_count_all,
  COALESCE(xv_all.pick_count_all, 0) AS x_pick_count_all,
  COALESCE(xv_all.leftover_count_all, 0) AS x_leftover_count_all,
  COALESCE(xv_all.first_ban_count_all, 0) AS x_first_ban_count_all,
  COALESCE(xv_all.second_ban_count_all, 0) AS x_second_ban_count_all,
  COALESCE(xv_all.first_pick_count_all, 0) AS x_first_pick_count_all,
  xv_all.avg_ban_sequence_all AS x_avg_ban_sequence_all,
  xv_all.avg_pick_sequence_all AS x_avg_pick_sequence_all,
  xv_all.avg_leftover_sequence_all AS x_avg_leftover_sequence_all,
  COALESCE(xv_90.veto_matches_90d, 0) AS x_veto_matches_90d,
  COALESCE(xv_90.ban_count_90d, 0) AS x_ban_count_90d,
  COALESCE(xv_90.pick_count_90d, 0) AS x_pick_count_90d,
  COALESCE(xv_bo.veto_matches_bo, 0) AS x_veto_matches_same_bo,
  COALESCE(xv_bo.ban_count_bo, 0) AS x_ban_count_same_bo,
  COALESCE(xv_bo.pick_count_bo, 0) AS x_pick_count_same_bo,

  COALESCE(yv_all.veto_matches_all, 0) AS y_veto_matches_all,
  COALESCE(yv_all.ban_count_all, 0) AS y_ban_count_all,
  COALESCE(yv_all.pick_count_all, 0) AS y_pick_count_all,
  COALESCE(yv_all.leftover_count_all, 0) AS y_leftover_count_all,
  COALESCE(yv_all.first_ban_count_all, 0) AS y_first_ban_count_all,
  COALESCE(yv_all.second_ban_count_all, 0) AS y_second_ban_count_all,
  COALESCE(yv_all.first_pick_count_all, 0) AS y_first_pick_count_all,
  yv_all.avg_ban_sequence_all AS y_avg_ban_sequence_all,
  yv_all.avg_pick_sequence_all AS y_avg_pick_sequence_all,
  yv_all.avg_leftover_sequence_all AS y_avg_leftover_sequence_all,
  COALESCE(yv_90.veto_matches_90d, 0) AS y_veto_matches_90d,
  COALESCE(yv_90.ban_count_90d, 0) AS y_ban_count_90d,
  COALESCE(yv_90.pick_count_90d, 0) AS y_pick_count_90d,
  COALESCE(yv_bo.veto_matches_bo, 0) AS y_veto_matches_same_bo,
  COALESCE(yv_bo.ban_count_bo, 0) AS y_ban_count_same_bo,
  COALESCE(yv_bo.pick_count_bo, 0) AS y_pick_count_same_bo,

  (COALESCE(xv_all.ban_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0)) AS x_ban_rate_all,
  (COALESCE(xv_all.pick_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0)) AS x_pick_rate_all,
  (COALESCE(xv_all.leftover_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0)) AS x_leftover_rate_all,
  (COALESCE(xv_all.first_ban_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.veto_matches_all, 0), 0)) AS x_first_ban_rate_all,
  (COALESCE(xv_all.second_ban_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.ban_count_all, 0), 0)) AS x_second_ban_rate_all,
  (COALESCE(xv_all.first_pick_count_all, 0)::numeric / NULLIF(COALESCE(xv_all.pick_count_all, 0), 0)) AS x_first_pick_rate_all,
  (COALESCE(xv_90.ban_count_90d, 0)::numeric / NULLIF(COALESCE(xv_90.veto_matches_90d, 0), 0)) AS x_ban_rate_90d,
  (COALESCE(xv_90.pick_count_90d, 0)::numeric / NULLIF(COALESCE(xv_90.veto_matches_90d, 0), 0)) AS x_pick_rate_90d,

  (COALESCE(yv_all.ban_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0)) AS y_ban_rate_all,
  (COALESCE(yv_all.pick_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0)) AS y_pick_rate_all,
  (COALESCE(yv_all.leftover_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0)) AS y_leftover_rate_all,
  (COALESCE(yv_all.first_ban_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.veto_matches_all, 0), 0)) AS y_first_ban_rate_all,
  (COALESCE(yv_all.second_ban_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.ban_count_all, 0), 0)) AS y_second_ban_rate_all,
  (COALESCE(yv_all.first_pick_count_all, 0)::numeric / NULLIF(COALESCE(yv_all.pick_count_all, 0), 0)) AS y_first_pick_rate_all,
  (COALESCE(yv_90.ban_count_90d, 0)::numeric / NULLIF(COALESCE(yv_90.veto_matches_90d, 0), 0)) AS y_ban_rate_90d,
  (COALESCE(yv_90.pick_count_90d, 0)::numeric / NULLIF(COALESCE(yv_90.veto_matches_90d, 0), 0)) AS y_pick_rate_90d,

  COALESCE(xm_all.map_played_matches_all, 0) AS x_map_played_matches_all,
  xm_all.series_win_rate_when_map_played_all AS x_series_wr_when_map_played_all,
  COALESCE(xm_180.map_played_matches_180d, 0) AS x_map_played_matches_180d,
  xm_180.series_win_rate_when_map_played_180d AS x_series_wr_when_map_played_180d,

  COALESCE(ym_all.map_played_matches_all, 0) AS y_map_played_matches_all,
  ym_all.series_win_rate_when_map_played_all AS y_series_wr_when_map_played_all,
  COALESCE(ym_180.map_played_matches_180d, 0) AS y_map_played_matches_180d,
  ym_180.series_win_rate_when_map_played_180d AS y_series_wr_when_map_played_180d,

  COALESCE(xf.match_count_all, 0) AS x_match_count_all,
  xf.win_rate_all AS x_win_rate_all,
  COALESCE(xf.match_count_30d, 0) AS x_match_count_30d,
  xf.win_rate_30d AS x_win_rate_30d,
  COALESCE(xf.match_count_90d, 0) AS x_match_count_90d,
  xf.win_rate_90d AS x_win_rate_90d,
  EXTRACT(EPOCH FROM (g.match_datetime - xf.last_match_datetime)) / 86400.0 AS x_days_since_last_match,

  COALESCE(yf.match_count_all, 0) AS y_match_count_all,
  yf.win_rate_all AS y_win_rate_all,
  COALESCE(yf.match_count_30d, 0) AS y_match_count_30d,
  yf.win_rate_30d AS y_win_rate_30d,
  COALESCE(yf.match_count_90d, 0) AS y_match_count_90d,
  yf.win_rate_90d AS y_win_rate_90d,
  EXTRACT(EPOCH FROM (g.match_datetime - yf.last_match_datetime)) / 86400.0 AS y_days_since_last_match,

  xr.hltv_world_rank AS x_rank_asof,
  yr.hltv_world_rank AS y_rank_asof,
  xr.hltv_points AS x_points_asof,
  yr.hltv_points AS y_points_asof,
  xr.valve_ranking AS x_valve_rank_asof,
  yr.valve_ranking AS y_valve_rank_asof,

  (xr.hltv_world_rank - yr.hltv_world_rank) AS rank_diff_x_minus_y,
  (xr.hltv_points - yr.hltv_points) AS points_diff_x_minus_y,
  (xr.valve_ranking - yr.valve_ranking) AS valve_rank_diff_x_minus_y,

  COALESCE(xs.active_roster_size_asof, 0) AS x_active_roster_size_asof,
  COALESCE(xs.roster_starts_90d, 0) AS x_roster_starts_90d,
  COALESCE(xs.roster_ends_90d, 0) AS x_roster_ends_90d,
  COALESCE(xs.active_coach_count_asof, 0) AS x_active_coach_count_asof,
  COALESCE(xs.coach_starts_180d, 0) AS x_coach_starts_180d,

  COALESCE(ys.active_roster_size_asof, 0) AS y_active_roster_size_asof,
  COALESCE(ys.roster_starts_90d, 0) AS y_roster_starts_90d,
  COALESCE(ys.roster_ends_90d, 0) AS y_roster_ends_90d,
  COALESCE(ys.active_coach_count_asof, 0) AS y_active_coach_count_asof,
  COALESCE(ys.coach_starts_180d, 0) AS y_coach_starts_180d,

  COALESCE(h2h.match_count_all, 0) AS h2h_match_count_all,
  h2h.x_win_rate_all AS h2h_x_win_rate_all,
  COALESCE(h2h.match_count_180d, 0) AS h2h_match_count_180d,
  h2h.x_win_rate_180d AS h2h_x_win_rate_180d,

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
FROM match_map_grid g

LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_all,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_all,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_all,
    SUM(CASE WHEN ve.veto_action = 'leftover' THEN 1 ELSE 0 END) AS leftover_count_all,
    SUM(ve.is_first_ban) AS first_ban_count_all,
    SUM(ve.is_second_ban) AS second_ban_count_all,
    SUM(ve.is_first_pick) AS first_pick_count_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'ban') AS avg_ban_sequence_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'pick') AS avg_pick_sequence_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'leftover') AS avg_leftover_sequence_all
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = g.team_x_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < g.match_datetime
) xv_all ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_90d,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_90d,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_90d
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = g.team_x_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < g.match_datetime
    AND ve.match_datetime >= g.match_datetime - INTERVAL '90 days'
) xv_90 ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_bo,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_bo,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_bo
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = g.team_x_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < g.match_datetime
    AND ve.best_of IS NOT DISTINCT FROM g.best_of
) xv_bo ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_all,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_all,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_all,
    SUM(CASE WHEN ve.veto_action = 'leftover' THEN 1 ELSE 0 END) AS leftover_count_all,
    SUM(ve.is_first_ban) AS first_ban_count_all,
    SUM(ve.is_second_ban) AS second_ban_count_all,
    SUM(ve.is_first_pick) AS first_pick_count_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'ban') AS avg_ban_sequence_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'pick') AS avg_pick_sequence_all,
    AVG(ve.veto_sequence_number::numeric) FILTER (WHERE ve.veto_action = 'leftover') AS avg_leftover_sequence_all
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = g.team_y_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < g.match_datetime
) yv_all ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_90d,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_90d,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_90d
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = g.team_y_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < g.match_datetime
    AND ve.match_datetime >= g.match_datetime - INTERVAL '90 days'
) yv_90 ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT ve.match_key) AS veto_matches_bo,
    SUM(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_count_bo,
    SUM(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_count_bo
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.team_hltv_id = g.team_y_hltv_id
    AND ve.map_name = g.candidate_map
    AND ve.match_datetime < g.match_datetime
    AND ve.best_of IS NOT DISTINCT FROM g.best_of
) yv_bo ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_played_matches_all,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_all
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = g.team_x_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < g.match_datetime
) xm_all ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_played_matches_180d,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_180d
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = g.team_x_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < g.match_datetime
    AND tmr.match_datetime >= g.match_datetime - INTERVAL '180 days'
) xm_180 ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_played_matches_all,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_all
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = g.team_y_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < g.match_datetime
) ym_all ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_played_matches_180d,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS series_win_rate_when_map_played_180d
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = g.team_y_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < g.match_datetime
    AND tmr.match_datetime >= g.match_datetime - INTERVAL '180 days'
) ym_180 ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS match_count_all,
    AVG(tmr.won_flag::numeric) FILTER (WHERE tmr.won_flag IS NOT NULL) AS win_rate_all,
    COUNT(*) FILTER (WHERE tmr.match_datetime >= g.match_datetime - INTERVAL '30 days') AS match_count_30d,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= g.match_datetime - INTERVAL '30 days'
    ) AS win_rate_30d,
    COUNT(*) FILTER (WHERE tmr.match_datetime >= g.match_datetime - INTERVAL '90 days') AS match_count_90d,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= g.match_datetime - INTERVAL '90 days'
    ) AS win_rate_90d,
    MAX(tmr.match_datetime) AS last_match_datetime
  FROM hltv_ml.v_map_prediction_team_match_results tmr
  WHERE tmr.team_hltv_id = g.team_x_hltv_id
    AND tmr.match_datetime < g.match_datetime
) xf ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS match_count_all,
    AVG(tmr.won_flag::numeric) FILTER (WHERE tmr.won_flag IS NOT NULL) AS win_rate_all,
    COUNT(*) FILTER (WHERE tmr.match_datetime >= g.match_datetime - INTERVAL '30 days') AS match_count_30d,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= g.match_datetime - INTERVAL '30 days'
    ) AS win_rate_30d,
    COUNT(*) FILTER (WHERE tmr.match_datetime >= g.match_datetime - INTERVAL '90 days') AS match_count_90d,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= g.match_datetime - INTERVAL '90 days'
    ) AS win_rate_90d,
    MAX(tmr.match_datetime) AS last_match_datetime
  FROM hltv_ml.v_map_prediction_team_match_results tmr
  WHERE tmr.team_hltv_id = g.team_y_hltv_id
    AND tmr.match_datetime < g.match_datetime
) yf ON TRUE

LEFT JOIN LATERAL (
  SELECT
    r.hltv_world_rank,
    r.hltv_points,
    r.valve_ranking
  FROM hltv_metadata_bronze.fact_team_rankings r
  WHERE r.hltv_team_id = g.team_x_hltv_id
    AND r.snapshot_date <= g.match_date
  ORDER BY r.snapshot_date DESC
  LIMIT 1
) xr ON TRUE

LEFT JOIN LATERAL (
  SELECT
    r.hltv_world_rank,
    r.hltv_points,
    r.valve_ranking
  FROM hltv_metadata_bronze.fact_team_rankings r
  WHERE r.hltv_team_id = g.team_y_hltv_id
    AND r.snapshot_date <= g.match_date
  ORDER BY r.snapshot_date DESC
  LIMIT 1
) yr ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT btp.hltv_player_id) FILTER (
      WHERE btp.start_date <= g.match_date
        AND COALESCE(btp.end_date, DATE '2999-12-31') >= g.match_date
    ) AS active_roster_size_asof,
    COUNT(*) FILTER (
      WHERE btp.start_date >= g.match_date - 90
        AND btp.start_date < g.match_date
    ) AS roster_starts_90d,
    COUNT(*) FILTER (
      WHERE btp.end_date IS NOT NULL
        AND btp.end_date >= g.match_date - 90
        AND btp.end_date < g.match_date
    ) AS roster_ends_90d,
    (
      SELECT COUNT(DISTINCT btc.hltv_coach_id)
      FROM hltv_metadata_bronze.bridge_team_coaches btc
      WHERE btc.hltv_team_id = g.team_x_hltv_id
        AND btc.start_date <= g.match_date
        AND COALESCE(btc.end_date, DATE '2999-12-31') >= g.match_date
        AND NOT btc.is_benched
    ) AS active_coach_count_asof,
    (
      SELECT COUNT(*)
      FROM hltv_metadata_bronze.bridge_team_coaches btc
      WHERE btc.hltv_team_id = g.team_x_hltv_id
        AND btc.start_date >= g.match_date - 180
        AND btc.start_date < g.match_date
        AND NOT btc.is_benched
    ) AS coach_starts_180d
  FROM hltv_metadata_bronze.bridge_team_players btp
  WHERE btp.hltv_team_id = g.team_x_hltv_id
) xs ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(DISTINCT btp.hltv_player_id) FILTER (
      WHERE btp.start_date <= g.match_date
        AND COALESCE(btp.end_date, DATE '2999-12-31') >= g.match_date
    ) AS active_roster_size_asof,
    COUNT(*) FILTER (
      WHERE btp.start_date >= g.match_date - 90
        AND btp.start_date < g.match_date
    ) AS roster_starts_90d,
    COUNT(*) FILTER (
      WHERE btp.end_date IS NOT NULL
        AND btp.end_date >= g.match_date - 90
        AND btp.end_date < g.match_date
    ) AS roster_ends_90d,
    (
      SELECT COUNT(DISTINCT btc.hltv_coach_id)
      FROM hltv_metadata_bronze.bridge_team_coaches btc
      WHERE btc.hltv_team_id = g.team_y_hltv_id
        AND btc.start_date <= g.match_date
        AND COALESCE(btc.end_date, DATE '2999-12-31') >= g.match_date
        AND NOT btc.is_benched
    ) AS active_coach_count_asof,
    (
      SELECT COUNT(*)
      FROM hltv_metadata_bronze.bridge_team_coaches btc
      WHERE btc.hltv_team_id = g.team_y_hltv_id
        AND btc.start_date >= g.match_date - 180
        AND btc.start_date < g.match_date
        AND NOT btc.is_benched
    ) AS coach_starts_180d
  FROM hltv_metadata_bronze.bridge_team_players btp
  WHERE btp.hltv_team_id = g.team_y_hltv_id
) ys ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS match_count_all,
    AVG(tmr.won_flag::numeric) FILTER (WHERE tmr.won_flag IS NOT NULL) AS x_win_rate_all,
    COUNT(*) FILTER (WHERE tmr.match_datetime >= g.match_datetime - INTERVAL '180 days') AS match_count_180d,
    AVG(tmr.won_flag::numeric) FILTER (
      WHERE tmr.won_flag IS NOT NULL
        AND tmr.match_datetime >= g.match_datetime - INTERVAL '180 days'
    ) AS x_win_rate_180d
  FROM hltv_ml.v_map_prediction_team_match_results tmr
  WHERE tmr.team_hltv_id = g.team_x_hltv_id
    AND tmr.opponent_hltv_id = g.team_y_hltv_id
    AND tmr.match_datetime < g.match_datetime
) h2h ON TRUE

LEFT JOIN LATERAL (
  SELECT
    COUNT(*) AS map_count_all,
    AVG(tmr.map_win_flag::numeric) FILTER (WHERE tmr.map_win_flag IS NOT NULL) AS x_win_rate_map_all
  FROM hltv_ml.v_map_prediction_team_map_results tmr
  WHERE tmr.team_hltv_id = g.team_x_hltv_id
    AND tmr.opponent_hltv_id = g.team_y_hltv_id
    AND tmr.map_name = g.candidate_map
    AND tmr.match_datetime < g.match_datetime
) h2h_map ON TRUE;
