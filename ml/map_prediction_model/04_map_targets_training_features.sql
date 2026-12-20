-- =============================================================================
-- 04_map_targets_training_features.sql
-- -----------------------------------------------------------------------------
-- Creates a unified training view with two targets:
-- 1) is_map_occurrence_label: map appears in series (any order)
-- 2) is_decider_map_label: map is veto leftover/decider map
--
-- Base feature set comes from:
--   hltv_ml.v_map_prediction_map1_training_features
-- (feature-only usage; map1 label can be ignored downstream)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_training_features AS
WITH decider_map_by_match AS (
  SELECT
    ve.match_key,
    MIN(ve.map_name) AS decider_map_name
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.veto_action = 'leftover'
  GROUP BY ve.match_key
),
occurrence_flags AS (
  SELECT
    mb.match_key,
    LOWER(TRIM(mp.map_name)) AS map_name,
    1 AS occurred_flag
  FROM hltv_ml.v_map_prediction_match_base mb
  CROSS JOIN LATERAL UNNEST(mb.maps_played) AS mp(map_name)
  WHERE mp.map_name IS NOT NULL
    AND LOWER(TRIM(mp.map_name)) <> 'train'
)
SELECT
  b.*,
  COALESCE(ofl.occurred_flag, 0) AS is_map_occurrence_label,
  CASE
    WHEN dmbm.decider_map_name IS NULL THEN NULL
    WHEN b.candidate_map = dmbm.decider_map_name THEN 1
    ELSE 0
  END AS is_decider_map_label
FROM hltv_ml.v_map_prediction_map1_training_features b
LEFT JOIN occurrence_flags ofl
  ON ofl.match_key = b.match_key
 AND ofl.map_name = b.candidate_map
LEFT JOIN decider_map_by_match dmbm
  ON dmbm.match_key = b.match_key;

-- Ordered training features for map-order matrix models.
-- Grain: one row per (match_key, order_slot, candidate_map).
-- Label: is_order_slot_label (1 if candidate_map was played in order_slot, else 0).
-- Rows are restricted to:
--   - supported best_of values (1/3/5),
--   - matches where starter can be derived from veto sequence step 1.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_training_features AS
WITH supported_matches AS (
  SELECT
    msc.match_key,
    msc.slot_count
  FROM hltv_ml.v_map_prediction_match_slot_config msc
  WHERE msc.is_supported_best_of = 1
    AND msc.slot_count IS NOT NULL
),
starter_ok AS (
  SELECT
    osd.match_key,
    osd.starting_team_hltv_id,
    osd.starting_team_side
  FROM hltv_ml.v_map_prediction_ordered_starter_derivation osd
  WHERE osd.starter_derivation_status = 'ok'
),
ordered_slot_grid AS (
  WITH planned_slot_maps AS (
    SELECT
      ve.match_key,
      ROW_NUMBER() OVER (
        PARTITION BY ve.match_key
        ORDER BY ve.veto_sequence_number
      ) AS order_slot,
      LOWER(TRIM(ve.map_name)) AS planned_map_for_slot
    FROM hltv_ml.v_map_prediction_team_veto_events ve
    WHERE ve.veto_action IN ('pick', 'leftover')
      AND ve.map_name IS NOT NULL
      AND LOWER(TRIM(ve.map_name)) <> ''
      AND LOWER(TRIM(ve.map_name)) <> 'train'
  )
  SELECT
    mb.match_key,
    slot.order_slot,
    COALESCE(
      NULLIF(NULLIF(LOWER(TRIM(mb.maps_played[slot.order_slot])), ''), 'train'),
      NULLIF(psm.planned_map_for_slot, 'train')
    ) AS actual_map_for_slot
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN supported_matches sm
    ON sm.match_key = mb.match_key
  CROSS JOIN LATERAL generate_series(1, sm.slot_count) AS slot(order_slot)
  LEFT JOIN planned_slot_maps psm
    ON psm.match_key = mb.match_key
   AND psm.order_slot = slot.order_slot
)
SELECT
  b.*,
  osg.order_slot,
  sm.slot_count,
  so.starting_team_hltv_id,
  so.starting_team_side,
  osg.actual_map_for_slot,
  CASE
    WHEN b.candidate_map = osg.actual_map_for_slot THEN 1
    ELSE 0
  END AS is_order_slot_label
FROM hltv_ml.v_map_prediction_map1_training_features b
JOIN supported_matches sm
  ON sm.match_key = b.match_key
JOIN starter_ok so
  ON so.match_key = b.match_key
JOIN ordered_slot_grid osg
  ON osg.match_key = b.match_key
WHERE osg.actual_map_for_slot IS NOT NULL;

-- ---------------------------------------------------------------------------
-- SOURCE OF TRUTH (change D2): the DEPLOYED form of the three v2 training views
-- below (team_pick_unordered_v2 / team_pick_ordered_v2 / leftover_v2) is in
-- migrations/20260709_v2_training_feature_frame_mv.sql (deploy_local_postgres.ps1
-- STEP 6e). That migration materializes the shared per-match matchup feature frame
-- ONCE into hltv_ml.mv_map_prediction_v2_training_feature_frame and CREATE OR
-- REPLACEs these three views to JOIN their labels onto that MV instead of each
-- CROSS JOIN LATERAL-ing a per-match scoring wrapper (which each recompute the
-- identical frame) -- ~3x less DB feature compute per retrain, verified
-- bit-identical (max abs diff = 0) to the wrapper form below.
--
-- These numbered-bootstrap definitions intentionally keep the per-match
-- CROSS JOIN LATERAL wrapper form and are NOT edited to read the MV: the MV is
-- created only by that migration (STEP 6e), which runs AFTER the numbered sql/
-- files (STEP 3). A CREATE VIEW here that referenced
-- mv_map_prediction_v2_training_feature_frame would forward-reference a
-- not-yet-created relation (CREATE VIEW always resolves referenced relations,
-- regardless of check_function_bodies) and fail the STEP-3 bootstrap. If the
-- wrapper form below ever changes, mirror the change in the migration.
-- ---------------------------------------------------------------------------

-- V2 Training Features for Unordered Team-Pick Model
-- Grain: one row per (match, team_role, candidate_map)
-- Label: is_team_pick_unordered_label (1 if the team picked the candidate map, else 0)
-- Note: This target is pre-veto and does not use starting-team conditioning.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_team_pick_unordered_v2_training_features AS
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
    mb.team2_name AS team_y_name
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm
    ON tvm.match_key = mb.match_key
  WHERE mb.match_datetime IS NOT NULL
),
scored AS (
  SELECT
    tm.match_key,
    tm.hltv_match_id,
    tm.match_date,
    tm.event_key,
    tm.event_name,
    score.team_role,
    score.team_hltv_id,
    score.opponent_hltv_id,
    score.candidate_map,
    score.match_datetime,
    score.best_of,
    score.match_format,
    score.team_ban_rate_all,
    score.team_pick_rate_all,
    score.team_first_ban_rate_all,
    score.team_second_ban_rate_all,
    score.team_first_pick_rate_all,
    score.team_avg_ban_sequence_all,
    score.team_avg_pick_sequence_all,
    score.team_ban_rate_90d,
    score.team_pick_rate_90d,
    score.team_series_wr_when_map_played_all,
    score.team_series_wr_when_map_played_180d,
    score.team_win_rate_30d,
    score.team_win_rate_90d,
    score.team_days_since_last_match,
    score.team_opportunity_count_all,
    score.team_opportunity_count_90d,
    score.team_leftover_rate_all,
    score.team_leftover_rate_90d,
    score.team_ban_rate_all_smoothed,
    score.team_pick_rate_all_smoothed,
    score.team_leftover_rate_all_smoothed,
    score.team_ban_rate_90d_smoothed,
    score.team_pick_rate_90d_smoothed,
    score.team_leftover_rate_90d_smoothed,
    score.opponent_ban_rate_all,
    score.opponent_pick_rate_all,
    score.opponent_first_ban_rate_all,
    score.opponent_second_ban_rate_all,
    score.opponent_first_pick_rate_all,
    score.opponent_avg_ban_sequence_all,
    score.opponent_avg_pick_sequence_all,
    score.opponent_ban_rate_90d,
    score.opponent_pick_rate_90d,
    score.opponent_series_wr_when_map_played_all,
    score.opponent_series_wr_when_map_played_180d,
    score.opponent_win_rate_30d,
    score.opponent_win_rate_90d,
    score.opponent_days_since_last_match,
    score.opponent_opportunity_count_all,
    score.opponent_opportunity_count_90d,
    score.opponent_leftover_rate_all,
    score.opponent_leftover_rate_90d,
    score.opponent_ban_rate_all_smoothed,
    score.opponent_pick_rate_all_smoothed,
    score.opponent_leftover_rate_all_smoothed,
    score.opponent_ban_rate_90d_smoothed,
    score.opponent_pick_rate_90d_smoothed,
    score.opponent_leftover_rate_90d_smoothed,
    score.team_rank_asof,
    score.opponent_rank_asof,
    score.rank_diff_team_minus_opponent,
    score.team_points_asof,
    score.opponent_points_asof,
    score.points_diff_team_minus_opponent,
    score.global_team_ban_rate_best_of_all,
    score.global_team_pick_rate_best_of_all,
    score.global_leftover_rate_best_of_all,
    score.h2h_match_count_all,
    score.h2h_team_win_rate_all,
    score.h2h_candidate_map_count_all,
    score.h2h_team_win_rate_candidate_map_all,
    score.team_pick_minus_opponent_ban_all,
    score.opponent_pick_minus_team_ban_all,
    score.team_avg_pick_sequence_minus_opponent_avg_pick_sequence,
    score.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
    score.team_series_wr_minus_opponent_series_wr_when_map_played_all,
    score.team_win_rate_30d_minus_opponent_win_rate_30d,
    score.team_pick_minus_opponent_ban_all_smoothed,
    score.team_pick_minus_opponent_ban_90d_smoothed,
    score.team_ban_minus_opponent_pick_all_smoothed,
    score.team_ban_minus_opponent_pick_90d_smoothed,
    score.team_keep_rate_all_smoothed,
    score.opponent_keep_rate_all_smoothed,
    score.team_keep_minus_opponent_keep_all_smoothed,
    score.team_keep_times_opponent_keep_all_smoothed
  FROM training_matches tm
  CROSS JOIN LATERAL hltv_ml.f_team_pick_unordered_v2_scoring_features(
    p_match_datetime => tm.match_datetime,
    p_best_of => tm.best_of,
    p_match_format => tm.match_format,
    p_team_x_hltv_id => tm.team_x_hltv_id,
    p_team_y_hltv_id => tm.team_y_hltv_id
  ) score
)
SELECT
  s.match_key,
  s.hltv_match_id,
  s.match_datetime,
  s.match_date,
  s.event_key,
  s.event_name,
  s.best_of,
  s.match_format,
  lbl.team_hltv_id,
  lbl.team_name,
  lbl.opponent_hltv_id,
  lbl.opponent_name,
  s.team_role,
  s.candidate_map,
  lbl.team_pick_flag AS is_team_pick_unordered_label,
  s.team_ban_rate_all,
  s.team_pick_rate_all,
  s.team_first_ban_rate_all,
  s.team_second_ban_rate_all,
  s.team_first_pick_rate_all,
  s.team_avg_ban_sequence_all,
  s.team_avg_pick_sequence_all,
  s.team_ban_rate_90d,
  s.team_pick_rate_90d,
  s.team_series_wr_when_map_played_all,
  s.team_series_wr_when_map_played_180d,
  s.team_win_rate_30d,
  s.team_win_rate_90d,
  s.team_days_since_last_match,
  s.team_opportunity_count_all,
  s.team_opportunity_count_90d,
  s.team_leftover_rate_all,
  s.team_leftover_rate_90d,
  s.team_ban_rate_all_smoothed,
  s.team_pick_rate_all_smoothed,
  s.team_leftover_rate_all_smoothed,
  s.team_ban_rate_90d_smoothed,
  s.team_pick_rate_90d_smoothed,
  s.team_leftover_rate_90d_smoothed,
  s.opponent_ban_rate_all,
  s.opponent_pick_rate_all,
  s.opponent_first_ban_rate_all,
  s.opponent_second_ban_rate_all,
  s.opponent_first_pick_rate_all,
  s.opponent_avg_ban_sequence_all,
  s.opponent_avg_pick_sequence_all,
  s.opponent_ban_rate_90d,
  s.opponent_pick_rate_90d,
  s.opponent_series_wr_when_map_played_all,
  s.opponent_series_wr_when_map_played_180d,
  s.opponent_win_rate_30d,
  s.opponent_win_rate_90d,
  s.opponent_days_since_last_match,
  s.opponent_opportunity_count_all,
  s.opponent_opportunity_count_90d,
  s.opponent_leftover_rate_all,
  s.opponent_leftover_rate_90d,
  s.opponent_ban_rate_all_smoothed,
  s.opponent_pick_rate_all_smoothed,
  s.opponent_leftover_rate_all_smoothed,
  s.opponent_ban_rate_90d_smoothed,
  s.opponent_pick_rate_90d_smoothed,
  s.opponent_leftover_rate_90d_smoothed,
  s.team_rank_asof,
  s.opponent_rank_asof,
  s.rank_diff_team_minus_opponent,
  s.team_points_asof,
  s.opponent_points_asof,
  s.points_diff_team_minus_opponent,
  s.global_team_ban_rate_best_of_all,
  s.global_team_pick_rate_best_of_all,
  s.global_leftover_rate_best_of_all,
  s.h2h_match_count_all,
  s.h2h_team_win_rate_all,
  s.h2h_candidate_map_count_all,
  s.h2h_team_win_rate_candidate_map_all,
  s.team_pick_minus_opponent_ban_all,
  s.opponent_pick_minus_team_ban_all,
  s.team_avg_pick_sequence_minus_opponent_avg_pick_sequence,
  s.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  s.team_series_wr_minus_opponent_series_wr_when_map_played_all,
  s.team_win_rate_30d_minus_opponent_win_rate_30d,
  s.team_pick_minus_opponent_ban_all_smoothed,
  s.team_pick_minus_opponent_ban_90d_smoothed,
  s.team_ban_minus_opponent_pick_all_smoothed,
  s.team_ban_minus_opponent_pick_90d_smoothed,
  s.team_keep_rate_all_smoothed,
  s.opponent_keep_rate_all_smoothed,
  s.team_keep_minus_opponent_keep_all_smoothed,
  s.team_keep_times_opponent_keep_all_smoothed
FROM scored s
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = s.match_key
 AND lbl.team_role = s.team_role
 AND lbl.candidate_map = s.candidate_map
ORDER BY s.match_key, s.team_role, s.candidate_map;

-- V2 Training Features for Ordered Team-Pick Model (Starter-Conditioned)
-- Grain: one row per (match, team_role, candidate_map, starter_context)
-- Label: is_team_pick_ordered_label (1 if the team picked the candidate map, else 0)
-- Note: This target is pre-veto and uses starting-team conditioning.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_team_pick_ordered_v2_training_features AS
WITH valid_starter_matches AS (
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
    osd.starting_team_hltv_id
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm
    ON tvm.match_key = mb.match_key
  JOIN hltv_ml.v_map_prediction_ordered_starter_derivation osd
    ON osd.match_key = mb.match_key
  WHERE osd.starter_derivation_status = 'ok'
    AND mb.match_datetime IS NOT NULL
),
scored AS (
  SELECT
    vm.match_key,
    vm.hltv_match_id,
    vm.match_date,
    vm.event_key,
    vm.event_name,
    score.*
  FROM valid_starter_matches vm
  CROSS JOIN LATERAL hltv_ml.f_team_pick_ordered_v2_scoring_features(
    p_match_datetime => vm.match_datetime,
    p_best_of => vm.best_of,
    p_match_format => vm.match_format,
    p_team_x_hltv_id => vm.team_x_hltv_id,
    p_team_y_hltv_id => vm.team_y_hltv_id,
    p_starting_team_hltv_id => vm.starting_team_hltv_id
  ) score
)
SELECT
  s.match_key,
  s.hltv_match_id,
  s.match_datetime,
  s.match_date,
  s.event_key,
  s.event_name,
  s.best_of,
  s.match_format,
  lbl.team_hltv_id,
  lbl.team_name,
  lbl.opponent_hltv_id,
  lbl.opponent_name,
  s.team_role,
  s.candidate_map,
  s.starting_team_hltv_id,
  s.starting_team_side,
  lbl.team_pick_flag AS is_team_pick_ordered_label,
  s.team_ban_rate_all,
  s.team_pick_rate_all,
  s.team_first_ban_rate_all,
  s.team_second_ban_rate_all,
  s.team_first_pick_rate_all,
  s.team_avg_ban_sequence_all,
  s.team_avg_pick_sequence_all,
  s.team_ban_rate_90d,
  s.team_pick_rate_90d,
  s.team_series_wr_when_map_played_all,
  s.team_series_wr_when_map_played_180d,
  s.team_win_rate_30d,
  s.team_win_rate_90d,
  s.team_days_since_last_match,
  s.team_opportunity_count_all,
  s.team_opportunity_count_90d,
  s.team_leftover_rate_all,
  s.team_leftover_rate_90d,
  s.team_ban_rate_all_smoothed,
  s.team_pick_rate_all_smoothed,
  s.team_leftover_rate_all_smoothed,
  s.team_ban_rate_90d_smoothed,
  s.team_pick_rate_90d_smoothed,
  s.team_leftover_rate_90d_smoothed,
  s.opponent_ban_rate_all,
  s.opponent_pick_rate_all,
  s.opponent_first_ban_rate_all,
  s.opponent_second_ban_rate_all,
  s.opponent_first_pick_rate_all,
  s.opponent_avg_ban_sequence_all,
  s.opponent_avg_pick_sequence_all,
  s.opponent_ban_rate_90d,
  s.opponent_pick_rate_90d,
  s.opponent_series_wr_when_map_played_all,
  s.opponent_series_wr_when_map_played_180d,
  s.opponent_win_rate_30d,
  s.opponent_win_rate_90d,
  s.opponent_days_since_last_match,
  s.opponent_opportunity_count_all,
  s.opponent_opportunity_count_90d,
  s.opponent_leftover_rate_all,
  s.opponent_leftover_rate_90d,
  s.opponent_ban_rate_all_smoothed,
  s.opponent_pick_rate_all_smoothed,
  s.opponent_leftover_rate_all_smoothed,
  s.opponent_ban_rate_90d_smoothed,
  s.opponent_pick_rate_90d_smoothed,
  s.opponent_leftover_rate_90d_smoothed,
  s.team_rank_asof,
  s.opponent_rank_asof,
  s.rank_diff_team_minus_opponent,
  s.team_points_asof,
  s.opponent_points_asof,
  s.points_diff_team_minus_opponent,
  s.global_team_ban_rate_best_of_all,
  s.global_team_pick_rate_best_of_all,
  s.global_leftover_rate_best_of_all,
  s.h2h_match_count_all,
  s.h2h_team_win_rate_all,
  s.h2h_candidate_map_count_all,
  s.h2h_team_win_rate_candidate_map_all,
  s.team_pick_minus_opponent_ban_all,
  s.opponent_pick_minus_team_ban_all,
  s.team_avg_pick_sequence_minus_opponent_avg_pick_sequence,
  s.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  s.team_series_wr_minus_opponent_series_wr_when_map_played_all,
  s.team_win_rate_30d_minus_opponent_win_rate_30d,
  s.team_pick_minus_opponent_ban_all_smoothed,
  s.team_pick_minus_opponent_ban_90d_smoothed,
  s.team_ban_minus_opponent_pick_all_smoothed,
  s.team_ban_minus_opponent_pick_90d_smoothed,
  s.team_keep_rate_all_smoothed,
  s.opponent_keep_rate_all_smoothed,
  s.team_keep_minus_opponent_keep_all_smoothed,
  s.team_keep_times_opponent_keep_all_smoothed
FROM scored s
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = s.match_key
 AND lbl.team_role = s.team_role
 AND lbl.candidate_map = s.candidate_map
ORDER BY s.match_key, s.team_role, s.candidate_map;

-- V2 Training Features for Leftover Model
-- Grain: one row per (match, candidate_map)
-- Label: is_leftover_label (1 if candidate_map is the final leftover map, else 0)
-- Note: This target should work for Bo1, Bo3, and Bo5 where source data is valid.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_leftover_v2_training_features AS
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
    mb.team2_name AS team_y_name
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm
    ON tvm.match_key = mb.match_key
  WHERE mb.match_datetime IS NOT NULL
),
scored AS (
  SELECT
    tm.match_key,
    tm.hltv_match_id,
    tm.match_date,
    tm.event_key,
    tm.event_name,
    tm.team_x_name,
    tm.team_y_name,
    score.*
  FROM training_matches tm
  CROSS JOIN LATERAL hltv_ml.f_leftover_v2_scoring_features(
    p_match_datetime => tm.match_datetime,
    p_best_of => tm.best_of,
    p_match_format => tm.match_format,
    p_team_x_hltv_id => tm.team_x_hltv_id,
    p_team_y_hltv_id => tm.team_y_hltv_id
  ) score
)
SELECT
  s.match_key,
  s.hltv_match_id,
  s.match_datetime,
  s.match_date,
  s.event_key,
  s.event_name,
  s.best_of,
  s.match_format,
  s.team_x_hltv_id,
  s.team_x_name,
  s.team_y_hltv_id,
  s.team_y_name,
  s.candidate_map,
  mm.is_leftover_map AS is_leftover_label,
  s.x_ban_rate_all,
  s.x_pick_rate_all,
  s.x_first_ban_rate_all,
  s.x_second_ban_rate_all,
  s.x_first_pick_rate_all,
  s.x_avg_ban_sequence_all,
  s.x_avg_pick_sequence_all,
  s.x_ban_rate_90d,
  s.x_pick_rate_90d,
  s.x_series_wr_when_map_played_all,
  s.x_series_wr_when_map_played_180d,
  s.x_win_rate_30d,
  s.x_win_rate_90d,
  s.x_days_since_last_match,
  s.x_opportunity_count_all,
  s.x_opportunity_count_90d,
  s.x_leftover_rate_all,
  s.x_leftover_rate_90d,
  s.x_ban_rate_all_smoothed,
  s.x_pick_rate_all_smoothed,
  s.x_leftover_rate_all_smoothed,
  s.x_ban_rate_90d_smoothed,
  s.x_pick_rate_90d_smoothed,
  s.x_leftover_rate_90d_smoothed,
  s.y_ban_rate_all,
  s.y_pick_rate_all,
  s.y_first_ban_rate_all,
  s.y_second_ban_rate_all,
  s.y_first_pick_rate_all,
  s.y_avg_ban_sequence_all,
  s.y_avg_pick_sequence_all,
  s.y_ban_rate_90d,
  s.y_pick_rate_90d,
  s.y_series_wr_when_map_played_all,
  s.y_series_wr_when_map_played_180d,
  s.y_win_rate_30d,
  s.y_win_rate_90d,
  s.y_days_since_last_match,
  s.y_opportunity_count_all,
  s.y_opportunity_count_90d,
  s.y_leftover_rate_all,
  s.y_leftover_rate_90d,
  s.y_ban_rate_all_smoothed,
  s.y_pick_rate_all_smoothed,
  s.y_leftover_rate_all_smoothed,
  s.y_ban_rate_90d_smoothed,
  s.y_pick_rate_90d_smoothed,
  s.y_leftover_rate_90d_smoothed,
  s.x_rank_asof,
  s.y_rank_asof,
  s.rank_diff_x_minus_y,
  s.x_points_asof,
  s.y_points_asof,
  s.points_diff_x_minus_y,
  s.global_ban_rate_best_of_all,
  s.global_pick_rate_best_of_all,
  s.global_leftover_rate_best_of_all,
  s.h2h_match_count_all,
  s.h2h_x_win_rate_all,
  s.h2h_candidate_map_count_all,
  s.h2h_x_win_rate_candidate_map_all,
  s.x_pick_minus_y_ban_all,
  s.y_pick_minus_x_ban_all,
  s.x_avg_pick_sequence_minus_y_avg_pick_sequence,
  s.x_avg_ban_sequence_minus_y_avg_ban_sequence,
  s.x_series_wr_minus_y_series_wr_when_map_played_all,
  s.x_win_rate_30d_minus_y_win_rate_30d,
  s.x_keep_rate_all_smoothed,
  s.y_keep_rate_all_smoothed,
  s.x_keep_minus_y_keep_all_smoothed,
  s.x_keep_times_y_keep_all_smoothed,
  s.combined_pick_rate_all_smoothed,
  s.combined_ban_rate_all_smoothed,
  s.combined_leftover_rate_all_smoothed
FROM scored s
JOIN hltv_ml.v_map_prediction_v2_match_map_outcomes mm
  ON mm.match_key = s.match_key
 AND mm.candidate_map = s.candidate_map
ORDER BY s.match_key, s.candidate_map;

-- =============================================================================
-- ordered-v2 datasets (prefix/step-conditioned grain).
-- Preserves ordered-v1 objects above and adds migration-safe v2 contracts.
-- =============================================================================

CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_v2_training_features AS
WITH prefix_steps AS (
  SELECT
    ps.match_key,
    ps.hltv_match_id,
    ps.match_datetime,
    ps.match_date,
    ps.best_of,
    ps.match_format,
    ps.team_x_hltv_id,
    ps.team_y_hltv_id,
    ps.veto_step_index,
    ps.prefix_event_count,
    ps.prefix_state,
    ps.actor_team_hltv_id,
    ps.actor_role,
    ps.actor_action,
    ps.action_map,
    ps.remaining_map_count_before_step,
    ps.remaining_map_mask_before_step,
    ps.remaining_maps_before_step
  FROM hltv_ml.v_map_prediction_ordered_v2_veto_prefix_steps ps
  WHERE ps.best_of IN (1, 3, 5)
),
candidate_grid AS (
  SELECT
    ps.*,
    mu.map_name AS candidate_map
  FROM prefix_steps ps
  CROSS JOIN hltv_ml.v_map_prediction_map_universe mu
)
SELECT
  cg.match_key,
  cg.hltv_match_id,
  cg.match_datetime,
  cg.match_date,
  cg.best_of,
  cg.match_format,
  cg.team_x_hltv_id,
  cg.team_y_hltv_id,
  cg.veto_step_index,
  cg.prefix_event_count,
  cg.prefix_state,
  cg.actor_team_hltv_id,
  cg.actor_role,
  cg.actor_action,
  cg.action_map AS actual_step_map,
  cg.next_actor_team_hltv_id,
  cg.next_actor_role,
  cg.next_action,
  cg.remaining_map_count_before_step,
  cg.remaining_map_mask_before_step,
  cg.remaining_maps_before_step,
  cg.remaining_map_count_before_step AS remaining_map_count,
  cg.remaining_map_mask_before_step AS remaining_map_mask,
  cg.remaining_maps_before_step AS remaining_maps,
  cg.candidate_map,
  CASE WHEN cg.candidate_map = ANY(cg.remaining_maps_before_step) THEN 1 ELSE 0 END AS is_candidate_available,
  CASE WHEN cg.candidate_map = cg.action_map THEN 1 ELSE 0 END AS is_step_target_map
FROM candidate_grid cg;

CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_v2_historical_scoring_inputs AS
SELECT
  ps.match_key,
  ps.hltv_match_id,
  ps.match_datetime,
  ps.best_of,
  ps.match_format,
  ps.team_x_hltv_id,
  ps.team_y_hltv_id,
  ps.veto_step_index,
  ps.prefix_event_count,
  ps.prefix_state,
  COALESCE(prefix_json.veto_prefix_actions, '[]'::jsonb) AS veto_prefix_actions,
  ps.actor_team_hltv_id AS next_actor_team_hltv_id,
  ps.actor_action AS next_action,
  ps.action_map AS actual_step_map,
  ps.remaining_map_count_before_step,
  ps.remaining_map_mask_before_step
FROM hltv_ml.v_map_prediction_ordered_v2_veto_prefix_steps ps
LEFT JOIN LATERAL (
  SELECT
    JSONB_AGG(
      JSONB_BUILD_OBJECT(
        'step_index', pe.veto_step_index,
        'actor_team_hltv_id', pe.actor_team_hltv_id,
        'actor', pe.actor_role,
        'action', pe.actor_action,
        'map_name', pe.action_map
      )
      ORDER BY pe.veto_step_index
    ) AS veto_prefix_actions
  FROM hltv_ml.v_map_prediction_ordered_v2_veto_sequence pe
  WHERE pe.match_key = ps.match_key
    AND pe.veto_step_index < ps.veto_step_index
) prefix_json ON TRUE
WHERE ps.best_of IN (1, 3, 5);
