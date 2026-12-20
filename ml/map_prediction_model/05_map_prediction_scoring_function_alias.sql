-- =============================================================================
-- 05_map_prediction_scoring_function_alias.sql
-- -----------------------------------------------------------------------------
-- Compatibility alias with generic naming for feature scoring.
-- Uses existing feature function body from f_map1_scoring_features.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE FUNCTION hltv_ml.f_map_prediction_scoring_features(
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
SELECT *
FROM hltv_ml.f_map1_scoring_features(
  p_match_datetime => p_match_datetime,
  p_best_of => p_best_of,
  p_match_format => p_match_format,
  p_team_x_hltv_id => p_team_x_hltv_id,
  p_team_y_hltv_id => p_team_y_hltv_id
);
$$;

-- V2 Unordered Team-Pick alias for v2 model scoring.
-- Returns one row per (team_role, candidate_map) for active v2 map pool.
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
SELECT *
FROM hltv_ml.f_team_pick_unordered_v2_scoring_features(
  p_match_datetime => p_match_datetime,
  p_best_of => p_best_of,
  p_match_format => p_match_format,
  p_team_x_hltv_id => p_team_x_hltv_id,
  p_team_y_hltv_id => p_team_y_hltv_id
);
$$;

-- Ordered-map alias for consumers that require slot-aware scoring rows.
CREATE OR REPLACE FUNCTION hltv_ml.f_map_prediction_ordered_scoring_features(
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
SELECT *
FROM hltv_ml.f_map_order_scoring_features(
  p_match_datetime => p_match_datetime,
  p_best_of => p_best_of,
  p_match_format => p_match_format,
  p_team_x_hltv_id => p_team_x_hltv_id,
  p_team_y_hltv_id => p_team_y_hltv_id,
  p_starting_team_hltv_id => p_starting_team_hltv_id
);
$$;

-- V2 Ordered Team-Pick alias for v2 model scoring with starter conditioning.
-- Returns one row per (team_role, candidate_map) for active v2 map pool.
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
SELECT *
FROM hltv_ml.f_team_pick_ordered_v2_scoring_features(
  p_match_datetime => p_match_datetime,
  p_best_of => p_best_of,
  p_match_format => p_match_format,
  p_team_x_hltv_id => p_team_x_hltv_id,
  p_team_y_hltv_id => p_team_y_hltv_id,
  p_starting_team_hltv_id => p_starting_team_hltv_id
);
$$;

-- V2 Leftover alias for v2 model scoring.
-- Returns one row per candidate_map for active v2 map pool.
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
SELECT *
FROM hltv_ml.f_leftover_v2_scoring_features(
  p_match_datetime => p_match_datetime,
  p_best_of => p_best_of,
  p_match_format => p_match_format,
  p_team_x_hltv_id => p_team_x_hltv_id,
  p_team_y_hltv_id => p_team_y_hltv_id
);
$$;
