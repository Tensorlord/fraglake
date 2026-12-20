-- =============================================================================
-- Change D2 parity harness: prove the rewritten training views (which JOIN their
-- labels onto the materialized shared feature frame) are BIT-IDENTICAL to the
-- pre-D2 views (which CROSS JOIN LATERAL a per-match scoring wrapper), on a
-- BOUNDED cross-timeline match sample.
--
-- READ-ONLY against live hltv_ml objects. All new objects live in throwaway schema
-- d2_scratch and are dropped/recreated at the top. Nothing live is modified; no
-- live MV is refreshed; the full per-view training load is NEVER run (only ~a few
-- dozen sampled matches drive the frame).
--
-- Method:
--   * d2_scratch.sample_matches  -- bounded sample: earliest/latest 12 overall,
--                                   ~12 spread by match_key, + earliest/latest 2 of
--                                   each best_of (Bo1/Bo3/Bo5 coverage + edge cases).
--   * d2_scratch.mv_frame        -- the D2 materialized frame, but built ONLY over
--                                   the sample (identical SELECT to the real MV in
--                                   20260709_v2_training_feature_frame_mv.sql). A
--                                   UNIQUE index on (match_key, team_role,
--                                   candidate_map) proves the frame grain is clean.
--   * d2_scratch.old_<target>    -- pre-D2 view body (live wrapper via CROSS JOIN
--                                   LATERAL) restricted to the sample.
--   * d2_scratch.new_<target>    -- D2 rewrite reading d2_scratch.mv_frame,
--                                   restricted to the sample.
-- Verdict per target: row_count(old)=row_count(new) AND (old EXCEPT ALL new)=0 AND
--   (new EXCEPT ALL old)=0  -> exact multiset equality across EVERY output column
--   (keys + all feature columns + labels). EXCEPT ALL is multiset + NULL-aware, so
--   this is the "no missing/extra keys, every value identical" proof. A supplementary
--   max-abs-diff witness is printed for the D1-sensitive smoothed/global columns.
-- =============================================================================

\set ON_ERROR_STOP on

DROP SCHEMA IF EXISTS d2_scratch CASCADE;
CREATE SCHEMA d2_scratch;

-- -----------------------------------------------------------------------------
-- Bounded sample of trainable matches (cross-timeline + best_of coverage + edges).
-- -----------------------------------------------------------------------------
CREATE TABLE d2_scratch.sample_matches AS
WITH tm AS (
  SELECT mb.match_key, mb.match_datetime, mb.best_of
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm ON tvm.match_key = mb.match_key
  WHERE mb.match_datetime IS NOT NULL
),
ranked AS (
  SELECT
    match_key, match_datetime, best_of,
    ROW_NUMBER() OVER (ORDER BY match_datetime ASC,  match_key ASC)  AS rn_asc,
    ROW_NUMBER() OVER (ORDER BY match_datetime DESC, match_key DESC) AS rn_desc,
    ROW_NUMBER() OVER (ORDER BY match_key)                           AS rn_key,
    ROW_NUMBER() OVER (PARTITION BY best_of ORDER BY match_datetime ASC,  match_key ASC)  AS rn_bo_asc,
    ROW_NUMBER() OVER (PARTITION BY best_of ORDER BY match_datetime DESC, match_key DESC) AS rn_bo_desc,
    COUNT(*) OVER () AS n
  FROM tm
)
SELECT match_key, match_datetime, best_of
FROM ranked
WHERE rn_asc <= 12
   OR rn_desc <= 12
   OR (rn_key % GREATEST((n/12)::int, 1) = 0)
   OR rn_bo_asc <= 2
   OR rn_bo_desc <= 2;

CREATE UNIQUE INDEX ux_sample_matches ON d2_scratch.sample_matches (match_key);

\echo '=== sample size + best_of coverage ==='
SELECT COUNT(*) AS sample_matches,
       MIN(match_datetime) AS earliest,
       MAX(match_datetime) AS latest,
       COUNT(*) FILTER (WHERE best_of=1) AS bo1,
       COUNT(*) FILTER (WHERE best_of=3) AS bo3,
       COUNT(*) FILTER (WHERE best_of=5) AS bo5
FROM d2_scratch.sample_matches;

-- -----------------------------------------------------------------------------
-- D2 materialized frame, built ONLY over the sample (same SELECT as the real MV).
-- -----------------------------------------------------------------------------
CREATE TABLE d2_scratch.mv_frame AS
SELECT
  tm.match_key,
  frame.*
FROM (
  SELECT
    mb.match_key,
    mb.match_datetime,
    mb.best_of,
    mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id,
    mb.team2_hltv_id AS team_y_hltv_id
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm
    ON tvm.match_key = mb.match_key
  JOIN d2_scratch.sample_matches sm
    ON sm.match_key = mb.match_key
  WHERE mb.match_datetime IS NOT NULL
) tm
CROSS JOIN LATERAL hltv_ml.f_v2_team_matchup_feature_frame(
  p_match_datetime => tm.match_datetime,
  p_best_of => tm.best_of,
  p_match_format => tm.match_format,
  p_team_x_hltv_id => tm.team_x_hltv_id,
  p_team_y_hltv_id => tm.team_y_hltv_id
) frame;

-- Proves the frame grain is unique (would ERROR if the frame ever emitted a dup
-- (match_key, team_role, candidate_map) -- the real MV carries the same index).
CREATE UNIQUE INDEX ux_mv_frame_grain
  ON d2_scratch.mv_frame (match_key, team_role, candidate_map);
CREATE INDEX ix_mv_frame_team
  ON d2_scratch.mv_frame (match_key, team_hltv_id, candidate_map);

\echo '=== frame grain (rows = sample_matches * 2 roles * 7 maps) ==='
SELECT COUNT(*) AS frame_rows,
       COUNT(DISTINCT match_key) AS matches,
       COUNT(DISTINCT candidate_map) AS maps,
       COUNT(DISTINCT team_role) AS roles
FROM d2_scratch.mv_frame;

-- =============================================================================
-- TARGET 1: team_pick_unordered_v2
-- =============================================================================

-- OLD: pre-D2 body (live wrapper via CROSS JOIN LATERAL), restricted to sample.
CREATE TABLE d2_scratch.old_unordered AS
WITH training_matches AS (
  SELECT
    mb.match_key, mb.hltv_match_id, mb.match_datetime, mb.match_date, mb.event_key,
    mb.event_name, mb.best_of, mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id, mb.team1_name AS team_x_name,
    mb.team2_hltv_id AS team_y_hltv_id, mb.team2_name AS team_y_name
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm ON tvm.match_key = mb.match_key
  JOIN d2_scratch.sample_matches sm ON sm.match_key = mb.match_key
  WHERE mb.match_datetime IS NOT NULL
),
scored AS (
  SELECT
    tm.match_key, tm.hltv_match_id, tm.match_date, tm.event_key, tm.event_name,
    score.team_role, score.team_hltv_id, score.opponent_hltv_id, score.candidate_map,
    score.match_datetime, score.best_of, score.match_format,
    score.team_ban_rate_all, score.team_pick_rate_all, score.team_first_ban_rate_all,
    score.team_second_ban_rate_all, score.team_first_pick_rate_all, score.team_avg_ban_sequence_all,
    score.team_avg_pick_sequence_all, score.team_ban_rate_90d, score.team_pick_rate_90d,
    score.team_series_wr_when_map_played_all, score.team_series_wr_when_map_played_180d,
    score.team_win_rate_30d, score.team_win_rate_90d, score.team_days_since_last_match,
    score.team_opportunity_count_all, score.team_opportunity_count_90d, score.team_leftover_rate_all,
    score.team_leftover_rate_90d, score.team_ban_rate_all_smoothed, score.team_pick_rate_all_smoothed,
    score.team_leftover_rate_all_smoothed, score.team_ban_rate_90d_smoothed, score.team_pick_rate_90d_smoothed,
    score.team_leftover_rate_90d_smoothed, score.opponent_ban_rate_all, score.opponent_pick_rate_all,
    score.opponent_first_ban_rate_all, score.opponent_second_ban_rate_all, score.opponent_first_pick_rate_all,
    score.opponent_avg_ban_sequence_all, score.opponent_avg_pick_sequence_all, score.opponent_ban_rate_90d,
    score.opponent_pick_rate_90d, score.opponent_series_wr_when_map_played_all,
    score.opponent_series_wr_when_map_played_180d, score.opponent_win_rate_30d, score.opponent_win_rate_90d,
    score.opponent_days_since_last_match, score.opponent_opportunity_count_all, score.opponent_opportunity_count_90d,
    score.opponent_leftover_rate_all, score.opponent_leftover_rate_90d, score.opponent_ban_rate_all_smoothed,
    score.opponent_pick_rate_all_smoothed, score.opponent_leftover_rate_all_smoothed, score.opponent_ban_rate_90d_smoothed,
    score.opponent_pick_rate_90d_smoothed, score.opponent_leftover_rate_90d_smoothed, score.team_rank_asof,
    score.opponent_rank_asof, score.rank_diff_team_minus_opponent, score.team_points_asof, score.opponent_points_asof,
    score.points_diff_team_minus_opponent, score.global_team_ban_rate_best_of_all, score.global_team_pick_rate_best_of_all,
    score.global_leftover_rate_best_of_all, score.h2h_match_count_all, score.h2h_team_win_rate_all,
    score.h2h_candidate_map_count_all, score.h2h_team_win_rate_candidate_map_all, score.team_pick_minus_opponent_ban_all,
    score.opponent_pick_minus_team_ban_all, score.team_avg_pick_sequence_minus_opponent_avg_pick_sequence,
    score.team_avg_ban_sequence_minus_opponent_avg_ban_sequence, score.team_series_wr_minus_opponent_series_wr_when_map_played_all,
    score.team_win_rate_30d_minus_opponent_win_rate_30d, score.team_pick_minus_opponent_ban_all_smoothed,
    score.team_pick_minus_opponent_ban_90d_smoothed, score.team_ban_minus_opponent_pick_all_smoothed,
    score.team_ban_minus_opponent_pick_90d_smoothed, score.team_keep_rate_all_smoothed, score.opponent_keep_rate_all_smoothed,
    score.team_keep_minus_opponent_keep_all_smoothed, score.team_keep_times_opponent_keep_all_smoothed
  FROM training_matches tm
  CROSS JOIN LATERAL hltv_ml.f_team_pick_unordered_v2_scoring_features(
    p_match_datetime => tm.match_datetime, p_best_of => tm.best_of, p_match_format => tm.match_format,
    p_team_x_hltv_id => tm.team_x_hltv_id, p_team_y_hltv_id => tm.team_y_hltv_id
  ) score
)
SELECT
  s.match_key, s.hltv_match_id, s.match_datetime, s.match_date, s.event_key, s.event_name,
  s.best_of, s.match_format, lbl.team_hltv_id, lbl.team_name, lbl.opponent_hltv_id, lbl.opponent_name,
  s.team_role, s.candidate_map, lbl.team_pick_flag AS is_team_pick_unordered_label,
  s.team_ban_rate_all, s.team_pick_rate_all, s.team_first_ban_rate_all, s.team_second_ban_rate_all,
  s.team_first_pick_rate_all, s.team_avg_ban_sequence_all, s.team_avg_pick_sequence_all, s.team_ban_rate_90d,
  s.team_pick_rate_90d, s.team_series_wr_when_map_played_all, s.team_series_wr_when_map_played_180d,
  s.team_win_rate_30d, s.team_win_rate_90d, s.team_days_since_last_match, s.team_opportunity_count_all,
  s.team_opportunity_count_90d, s.team_leftover_rate_all, s.team_leftover_rate_90d, s.team_ban_rate_all_smoothed,
  s.team_pick_rate_all_smoothed, s.team_leftover_rate_all_smoothed, s.team_ban_rate_90d_smoothed,
  s.team_pick_rate_90d_smoothed, s.team_leftover_rate_90d_smoothed, s.opponent_ban_rate_all, s.opponent_pick_rate_all,
  s.opponent_first_ban_rate_all, s.opponent_second_ban_rate_all, s.opponent_first_pick_rate_all,
  s.opponent_avg_ban_sequence_all, s.opponent_avg_pick_sequence_all, s.opponent_ban_rate_90d, s.opponent_pick_rate_90d,
  s.opponent_series_wr_when_map_played_all, s.opponent_series_wr_when_map_played_180d, s.opponent_win_rate_30d,
  s.opponent_win_rate_90d, s.opponent_days_since_last_match, s.opponent_opportunity_count_all,
  s.opponent_opportunity_count_90d, s.opponent_leftover_rate_all, s.opponent_leftover_rate_90d,
  s.opponent_ban_rate_all_smoothed, s.opponent_pick_rate_all_smoothed, s.opponent_leftover_rate_all_smoothed,
  s.opponent_ban_rate_90d_smoothed, s.opponent_pick_rate_90d_smoothed, s.opponent_leftover_rate_90d_smoothed,
  s.team_rank_asof, s.opponent_rank_asof, s.rank_diff_team_minus_opponent, s.team_points_asof, s.opponent_points_asof,
  s.points_diff_team_minus_opponent, s.global_team_ban_rate_best_of_all, s.global_team_pick_rate_best_of_all,
  s.global_leftover_rate_best_of_all, s.h2h_match_count_all, s.h2h_team_win_rate_all, s.h2h_candidate_map_count_all,
  s.h2h_team_win_rate_candidate_map_all, s.team_pick_minus_opponent_ban_all, s.opponent_pick_minus_team_ban_all,
  s.team_avg_pick_sequence_minus_opponent_avg_pick_sequence, s.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  s.team_series_wr_minus_opponent_series_wr_when_map_played_all, s.team_win_rate_30d_minus_opponent_win_rate_30d,
  s.team_pick_minus_opponent_ban_all_smoothed, s.team_pick_minus_opponent_ban_90d_smoothed,
  s.team_ban_minus_opponent_pick_all_smoothed, s.team_ban_minus_opponent_pick_90d_smoothed, s.team_keep_rate_all_smoothed,
  s.opponent_keep_rate_all_smoothed, s.team_keep_minus_opponent_keep_all_smoothed, s.team_keep_times_opponent_keep_all_smoothed
FROM scored s
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = s.match_key AND lbl.team_role = s.team_role AND lbl.candidate_map = s.candidate_map
ORDER BY s.match_key, s.team_role, s.candidate_map;

-- NEW: D2 rewrite reading d2_scratch.mv_frame, restricted to sample.
CREATE TABLE d2_scratch.new_unordered AS
WITH training_matches AS (
  SELECT
    mb.match_key, mb.hltv_match_id, mb.match_datetime, mb.match_date, mb.event_key,
    mb.event_name, mb.best_of, mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id, mb.team1_name AS team_x_name,
    mb.team2_hltv_id AS team_y_hltv_id, mb.team2_name AS team_y_name
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm ON tvm.match_key = mb.match_key
  JOIN d2_scratch.sample_matches sm ON sm.match_key = mb.match_key
  WHERE mb.match_datetime IS NOT NULL
)
SELECT
  tm.match_key, tm.hltv_match_id, frame.match_datetime, tm.match_date, tm.event_key, tm.event_name,
  frame.best_of, frame.match_format, lbl.team_hltv_id, lbl.team_name, lbl.opponent_hltv_id, lbl.opponent_name,
  frame.team_role, frame.candidate_map, lbl.team_pick_flag AS is_team_pick_unordered_label,
  frame.team_ban_rate_all, frame.team_pick_rate_all, frame.team_first_ban_rate_all, frame.team_second_ban_rate_all,
  frame.team_first_pick_rate_all, frame.team_avg_ban_sequence_all, frame.team_avg_pick_sequence_all, frame.team_ban_rate_90d,
  frame.team_pick_rate_90d, frame.team_series_wr_when_map_played_all, frame.team_series_wr_when_map_played_180d,
  frame.team_win_rate_30d, frame.team_win_rate_90d, frame.team_days_since_last_match, frame.team_opportunity_count_all,
  frame.team_opportunity_count_90d, frame.team_leftover_rate_all, frame.team_leftover_rate_90d, frame.team_ban_rate_all_smoothed,
  frame.team_pick_rate_all_smoothed, frame.team_leftover_rate_all_smoothed, frame.team_ban_rate_90d_smoothed,
  frame.team_pick_rate_90d_smoothed, frame.team_leftover_rate_90d_smoothed, frame.opponent_ban_rate_all, frame.opponent_pick_rate_all,
  frame.opponent_first_ban_rate_all, frame.opponent_second_ban_rate_all, frame.opponent_first_pick_rate_all,
  frame.opponent_avg_ban_sequence_all, frame.opponent_avg_pick_sequence_all, frame.opponent_ban_rate_90d, frame.opponent_pick_rate_90d,
  frame.opponent_series_wr_when_map_played_all, frame.opponent_series_wr_when_map_played_180d, frame.opponent_win_rate_30d,
  frame.opponent_win_rate_90d, frame.opponent_days_since_last_match, frame.opponent_opportunity_count_all,
  frame.opponent_opportunity_count_90d, frame.opponent_leftover_rate_all, frame.opponent_leftover_rate_90d,
  frame.opponent_ban_rate_all_smoothed, frame.opponent_pick_rate_all_smoothed, frame.opponent_leftover_rate_all_smoothed,
  frame.opponent_ban_rate_90d_smoothed, frame.opponent_pick_rate_90d_smoothed, frame.opponent_leftover_rate_90d_smoothed,
  frame.team_rank_asof, frame.opponent_rank_asof, frame.rank_diff_team_minus_opponent, frame.team_points_asof, frame.opponent_points_asof,
  frame.points_diff_team_minus_opponent, frame.global_team_ban_rate_best_of_all, frame.global_team_pick_rate_best_of_all,
  frame.global_leftover_rate_best_of_all, frame.h2h_match_count_all, frame.h2h_team_win_rate_all, frame.h2h_candidate_map_count_all,
  frame.h2h_team_win_rate_candidate_map_all, frame.team_pick_minus_opponent_ban_all, frame.opponent_pick_minus_team_ban_all,
  frame.team_avg_pick_sequence_minus_opponent_avg_pick_sequence, frame.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  frame.team_series_wr_minus_opponent_series_wr_when_map_played_all, frame.team_win_rate_30d_minus_opponent_win_rate_30d,
  frame.team_pick_minus_opponent_ban_all_smoothed, frame.team_pick_minus_opponent_ban_90d_smoothed,
  frame.team_ban_minus_opponent_pick_all_smoothed, frame.team_ban_minus_opponent_pick_90d_smoothed, frame.team_keep_rate_all_smoothed,
  frame.opponent_keep_rate_all_smoothed, frame.team_keep_minus_opponent_keep_all_smoothed, frame.team_keep_times_opponent_keep_all_smoothed
FROM training_matches tm
JOIN d2_scratch.mv_frame frame ON frame.match_key = tm.match_key
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = frame.match_key AND lbl.team_role = frame.team_role AND lbl.candidate_map = frame.candidate_map
ORDER BY frame.match_key, frame.team_role, frame.candidate_map;

-- =============================================================================
-- TARGET 2: team_pick_ordered_v2
-- =============================================================================

-- OLD: pre-D2 body (live ordered wrapper via CROSS JOIN LATERAL), restricted to sample.
CREATE TABLE d2_scratch.old_ordered AS
WITH valid_starter_matches AS (
  SELECT
    mb.match_key, mb.hltv_match_id, mb.match_datetime, mb.match_date, mb.event_key,
    mb.event_name, mb.best_of, mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id, mb.team1_name AS team_x_name,
    mb.team2_hltv_id AS team_y_hltv_id, mb.team2_name AS team_y_name,
    osd.starting_team_hltv_id
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm ON tvm.match_key = mb.match_key
  JOIN hltv_ml.v_map_prediction_ordered_starter_derivation osd ON osd.match_key = mb.match_key
  JOIN d2_scratch.sample_matches sm ON sm.match_key = mb.match_key
  WHERE osd.starter_derivation_status = 'ok' AND mb.match_datetime IS NOT NULL
),
scored AS (
  SELECT
    vm.match_key, vm.hltv_match_id, vm.match_date, vm.event_key, vm.event_name,
    score.*
  FROM valid_starter_matches vm
  CROSS JOIN LATERAL hltv_ml.f_team_pick_ordered_v2_scoring_features(
    p_match_datetime => vm.match_datetime, p_best_of => vm.best_of, p_match_format => vm.match_format,
    p_team_x_hltv_id => vm.team_x_hltv_id, p_team_y_hltv_id => vm.team_y_hltv_id,
    p_starting_team_hltv_id => vm.starting_team_hltv_id
  ) score
)
SELECT
  s.match_key, s.hltv_match_id, s.match_datetime, s.match_date, s.event_key, s.event_name,
  s.best_of, s.match_format, lbl.team_hltv_id, lbl.team_name, lbl.opponent_hltv_id, lbl.opponent_name,
  s.team_role, s.candidate_map, s.starting_team_hltv_id, s.starting_team_side,
  lbl.team_pick_flag AS is_team_pick_ordered_label,
  s.team_ban_rate_all, s.team_pick_rate_all, s.team_first_ban_rate_all, s.team_second_ban_rate_all,
  s.team_first_pick_rate_all, s.team_avg_ban_sequence_all, s.team_avg_pick_sequence_all, s.team_ban_rate_90d,
  s.team_pick_rate_90d, s.team_series_wr_when_map_played_all, s.team_series_wr_when_map_played_180d,
  s.team_win_rate_30d, s.team_win_rate_90d, s.team_days_since_last_match, s.team_opportunity_count_all,
  s.team_opportunity_count_90d, s.team_leftover_rate_all, s.team_leftover_rate_90d, s.team_ban_rate_all_smoothed,
  s.team_pick_rate_all_smoothed, s.team_leftover_rate_all_smoothed, s.team_ban_rate_90d_smoothed,
  s.team_pick_rate_90d_smoothed, s.team_leftover_rate_90d_smoothed, s.opponent_ban_rate_all, s.opponent_pick_rate_all,
  s.opponent_first_ban_rate_all, s.opponent_second_ban_rate_all, s.opponent_first_pick_rate_all,
  s.opponent_avg_ban_sequence_all, s.opponent_avg_pick_sequence_all, s.opponent_ban_rate_90d, s.opponent_pick_rate_90d,
  s.opponent_series_wr_when_map_played_all, s.opponent_series_wr_when_map_played_180d, s.opponent_win_rate_30d,
  s.opponent_win_rate_90d, s.opponent_days_since_last_match, s.opponent_opportunity_count_all,
  s.opponent_opportunity_count_90d, s.opponent_leftover_rate_all, s.opponent_leftover_rate_90d,
  s.opponent_ban_rate_all_smoothed, s.opponent_pick_rate_all_smoothed, s.opponent_leftover_rate_all_smoothed,
  s.opponent_ban_rate_90d_smoothed, s.opponent_pick_rate_90d_smoothed, s.opponent_leftover_rate_90d_smoothed,
  s.team_rank_asof, s.opponent_rank_asof, s.rank_diff_team_minus_opponent, s.team_points_asof, s.opponent_points_asof,
  s.points_diff_team_minus_opponent, s.global_team_ban_rate_best_of_all, s.global_team_pick_rate_best_of_all,
  s.global_leftover_rate_best_of_all, s.h2h_match_count_all, s.h2h_team_win_rate_all, s.h2h_candidate_map_count_all,
  s.h2h_team_win_rate_candidate_map_all, s.team_pick_minus_opponent_ban_all, s.opponent_pick_minus_team_ban_all,
  s.team_avg_pick_sequence_minus_opponent_avg_pick_sequence, s.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  s.team_series_wr_minus_opponent_series_wr_when_map_played_all, s.team_win_rate_30d_minus_opponent_win_rate_30d,
  s.team_pick_minus_opponent_ban_all_smoothed, s.team_pick_minus_opponent_ban_90d_smoothed,
  s.team_ban_minus_opponent_pick_all_smoothed, s.team_ban_minus_opponent_pick_90d_smoothed, s.team_keep_rate_all_smoothed,
  s.opponent_keep_rate_all_smoothed, s.team_keep_minus_opponent_keep_all_smoothed, s.team_keep_times_opponent_keep_all_smoothed
FROM scored s
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = s.match_key AND lbl.team_role = s.team_role AND lbl.candidate_map = s.candidate_map
ORDER BY s.match_key, s.team_role, s.candidate_map;

-- NEW: D2 rewrite reading d2_scratch.mv_frame + inline starter columns, sample.
CREATE TABLE d2_scratch.new_ordered AS
WITH valid_starter_matches AS (
  SELECT
    mb.match_key, mb.hltv_match_id, mb.match_datetime, mb.match_date, mb.event_key,
    mb.event_name, mb.best_of, mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id, mb.team1_name AS team_x_name,
    mb.team2_hltv_id AS team_y_hltv_id, mb.team2_name AS team_y_name,
    osd.starting_team_hltv_id
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm ON tvm.match_key = mb.match_key
  JOIN hltv_ml.v_map_prediction_ordered_starter_derivation osd ON osd.match_key = mb.match_key
  JOIN d2_scratch.sample_matches sm ON sm.match_key = mb.match_key
  WHERE osd.starter_derivation_status = 'ok' AND mb.match_datetime IS NOT NULL
)
SELECT
  vm.match_key, vm.hltv_match_id, frame.match_datetime, vm.match_date, vm.event_key, vm.event_name,
  frame.best_of, frame.match_format, lbl.team_hltv_id, lbl.team_name, lbl.opponent_hltv_id, lbl.opponent_name,
  frame.team_role, frame.candidate_map,
  CASE WHEN vm.starting_team_hltv_id = vm.team_x_hltv_id THEN vm.team_x_hltv_id
       WHEN vm.starting_team_hltv_id = vm.team_y_hltv_id THEN vm.team_y_hltv_id ELSE NULL END AS starting_team_hltv_id,
  CASE WHEN vm.starting_team_hltv_id = vm.team_x_hltv_id THEN 'team_x'
       WHEN vm.starting_team_hltv_id = vm.team_y_hltv_id THEN 'team_y' ELSE NULL END AS starting_team_side,
  lbl.team_pick_flag AS is_team_pick_ordered_label,
  frame.team_ban_rate_all, frame.team_pick_rate_all, frame.team_first_ban_rate_all, frame.team_second_ban_rate_all,
  frame.team_first_pick_rate_all, frame.team_avg_ban_sequence_all, frame.team_avg_pick_sequence_all, frame.team_ban_rate_90d,
  frame.team_pick_rate_90d, frame.team_series_wr_when_map_played_all, frame.team_series_wr_when_map_played_180d,
  frame.team_win_rate_30d, frame.team_win_rate_90d, frame.team_days_since_last_match, frame.team_opportunity_count_all,
  frame.team_opportunity_count_90d, frame.team_leftover_rate_all, frame.team_leftover_rate_90d, frame.team_ban_rate_all_smoothed,
  frame.team_pick_rate_all_smoothed, frame.team_leftover_rate_all_smoothed, frame.team_ban_rate_90d_smoothed,
  frame.team_pick_rate_90d_smoothed, frame.team_leftover_rate_90d_smoothed, frame.opponent_ban_rate_all, frame.opponent_pick_rate_all,
  frame.opponent_first_ban_rate_all, frame.opponent_second_ban_rate_all, frame.opponent_first_pick_rate_all,
  frame.opponent_avg_ban_sequence_all, frame.opponent_avg_pick_sequence_all, frame.opponent_ban_rate_90d, frame.opponent_pick_rate_90d,
  frame.opponent_series_wr_when_map_played_all, frame.opponent_series_wr_when_map_played_180d, frame.opponent_win_rate_30d,
  frame.opponent_win_rate_90d, frame.opponent_days_since_last_match, frame.opponent_opportunity_count_all,
  frame.opponent_opportunity_count_90d, frame.opponent_leftover_rate_all, frame.opponent_leftover_rate_90d,
  frame.opponent_ban_rate_all_smoothed, frame.opponent_pick_rate_all_smoothed, frame.opponent_leftover_rate_all_smoothed,
  frame.opponent_ban_rate_90d_smoothed, frame.opponent_pick_rate_90d_smoothed, frame.opponent_leftover_rate_90d_smoothed,
  frame.team_rank_asof, frame.opponent_rank_asof, frame.rank_diff_team_minus_opponent, frame.team_points_asof, frame.opponent_points_asof,
  frame.points_diff_team_minus_opponent, frame.global_team_ban_rate_best_of_all, frame.global_team_pick_rate_best_of_all,
  frame.global_leftover_rate_best_of_all, frame.h2h_match_count_all, frame.h2h_team_win_rate_all, frame.h2h_candidate_map_count_all,
  frame.h2h_team_win_rate_candidate_map_all, frame.team_pick_minus_opponent_ban_all, frame.opponent_pick_minus_team_ban_all,
  frame.team_avg_pick_sequence_minus_opponent_avg_pick_sequence, frame.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  frame.team_series_wr_minus_opponent_series_wr_when_map_played_all, frame.team_win_rate_30d_minus_opponent_win_rate_30d,
  frame.team_pick_minus_opponent_ban_all_smoothed, frame.team_pick_minus_opponent_ban_90d_smoothed,
  frame.team_ban_minus_opponent_pick_all_smoothed, frame.team_ban_minus_opponent_pick_90d_smoothed, frame.team_keep_rate_all_smoothed,
  frame.opponent_keep_rate_all_smoothed, frame.team_keep_minus_opponent_keep_all_smoothed, frame.team_keep_times_opponent_keep_all_smoothed
FROM valid_starter_matches vm
JOIN d2_scratch.mv_frame frame ON frame.match_key = vm.match_key
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = frame.match_key AND lbl.team_role = frame.team_role AND lbl.candidate_map = frame.candidate_map
ORDER BY frame.match_key, frame.team_role, frame.candidate_map;

-- =============================================================================
-- TARGET 3: leftover_v2
-- =============================================================================

-- OLD: pre-D2 body (live leftover wrapper via CROSS JOIN LATERAL), restricted to sample.
CREATE TABLE d2_scratch.old_leftover AS
WITH training_matches AS (
  SELECT
    mb.match_key, mb.hltv_match_id, mb.match_datetime, mb.match_date, mb.event_key,
    mb.event_name, mb.best_of, mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id, mb.team1_name AS team_x_name,
    mb.team2_hltv_id AS team_y_hltv_id, mb.team2_name AS team_y_name
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm ON tvm.match_key = mb.match_key
  JOIN d2_scratch.sample_matches sm ON sm.match_key = mb.match_key
  WHERE mb.match_datetime IS NOT NULL
),
scored AS (
  SELECT
    tm.match_key, tm.hltv_match_id, tm.match_date, tm.event_key, tm.event_name,
    tm.team_x_name, tm.team_y_name, score.*
  FROM training_matches tm
  CROSS JOIN LATERAL hltv_ml.f_leftover_v2_scoring_features(
    p_match_datetime => tm.match_datetime, p_best_of => tm.best_of, p_match_format => tm.match_format,
    p_team_x_hltv_id => tm.team_x_hltv_id, p_team_y_hltv_id => tm.team_y_hltv_id
  ) score
)
SELECT
  s.match_key, s.hltv_match_id, s.match_datetime, s.match_date, s.event_key, s.event_name,
  s.best_of, s.match_format, s.team_x_hltv_id, s.team_x_name, s.team_y_hltv_id, s.team_y_name,
  s.candidate_map, mm.is_leftover_map AS is_leftover_label,
  s.x_ban_rate_all, s.x_pick_rate_all, s.x_first_ban_rate_all, s.x_second_ban_rate_all, s.x_first_pick_rate_all,
  s.x_avg_ban_sequence_all, s.x_avg_pick_sequence_all, s.x_ban_rate_90d, s.x_pick_rate_90d,
  s.x_series_wr_when_map_played_all, s.x_series_wr_when_map_played_180d, s.x_win_rate_30d, s.x_win_rate_90d,
  s.x_days_since_last_match, s.x_opportunity_count_all, s.x_opportunity_count_90d, s.x_leftover_rate_all,
  s.x_leftover_rate_90d, s.x_ban_rate_all_smoothed, s.x_pick_rate_all_smoothed, s.x_leftover_rate_all_smoothed,
  s.x_ban_rate_90d_smoothed, s.x_pick_rate_90d_smoothed, s.x_leftover_rate_90d_smoothed,
  s.y_ban_rate_all, s.y_pick_rate_all, s.y_first_ban_rate_all, s.y_second_ban_rate_all, s.y_first_pick_rate_all,
  s.y_avg_ban_sequence_all, s.y_avg_pick_sequence_all, s.y_ban_rate_90d, s.y_pick_rate_90d,
  s.y_series_wr_when_map_played_all, s.y_series_wr_when_map_played_180d, s.y_win_rate_30d, s.y_win_rate_90d,
  s.y_days_since_last_match, s.y_opportunity_count_all, s.y_opportunity_count_90d, s.y_leftover_rate_all,
  s.y_leftover_rate_90d, s.y_ban_rate_all_smoothed, s.y_pick_rate_all_smoothed, s.y_leftover_rate_all_smoothed,
  s.y_ban_rate_90d_smoothed, s.y_pick_rate_90d_smoothed, s.y_leftover_rate_90d_smoothed,
  s.x_rank_asof, s.y_rank_asof, s.rank_diff_x_minus_y, s.x_points_asof, s.y_points_asof, s.points_diff_x_minus_y,
  s.global_ban_rate_best_of_all, s.global_pick_rate_best_of_all, s.global_leftover_rate_best_of_all,
  s.h2h_match_count_all, s.h2h_x_win_rate_all, s.h2h_candidate_map_count_all, s.h2h_x_win_rate_candidate_map_all,
  s.x_pick_minus_y_ban_all, s.y_pick_minus_x_ban_all, s.x_avg_pick_sequence_minus_y_avg_pick_sequence,
  s.x_avg_ban_sequence_minus_y_avg_ban_sequence, s.x_series_wr_minus_y_series_wr_when_map_played_all,
  s.x_win_rate_30d_minus_y_win_rate_30d, s.x_keep_rate_all_smoothed, s.y_keep_rate_all_smoothed,
  s.x_keep_minus_y_keep_all_smoothed, s.x_keep_times_y_keep_all_smoothed, s.combined_pick_rate_all_smoothed,
  s.combined_ban_rate_all_smoothed, s.combined_leftover_rate_all_smoothed
FROM scored s
JOIN hltv_ml.v_map_prediction_v2_match_map_outcomes mm
  ON mm.match_key = s.match_key AND mm.candidate_map = s.candidate_map
ORDER BY s.match_key, s.candidate_map;

-- NEW: D2 rewrite reading d2_scratch.mv_frame (pivot), restricted to sample.
CREATE TABLE d2_scratch.new_leftover AS
WITH training_matches AS (
  SELECT
    mb.match_key, mb.hltv_match_id, mb.match_datetime, mb.match_date, mb.event_key,
    mb.event_name, mb.best_of, mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id, mb.team1_name AS team_x_name,
    mb.team2_hltv_id AS team_y_hltv_id, mb.team2_name AS team_y_name
  FROM hltv_ml.v_map_prediction_match_base mb
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm ON tvm.match_key = mb.match_key
  JOIN d2_scratch.sample_matches sm ON sm.match_key = mb.match_key
  WHERE mb.match_datetime IS NOT NULL
),
map_grid AS (
  SELECT map_name AS candidate_map FROM hltv_ml.v_map_prediction_v2_active_map_pool
),
x_base AS (
  SELECT frame.*
  FROM training_matches tm
  JOIN d2_scratch.mv_frame frame ON frame.match_key = tm.match_key AND frame.team_hltv_id = tm.team_x_hltv_id
),
y_base AS (
  SELECT frame.*
  FROM training_matches tm
  JOIN d2_scratch.mv_frame frame ON frame.match_key = tm.match_key AND frame.team_hltv_id = tm.team_y_hltv_id
),
scored AS (
  SELECT
    tm.match_key, tm.hltv_match_id, tm.match_date, tm.event_key, tm.event_name,
    tm.team_x_name, tm.team_y_name, tm.match_datetime, tm.best_of, tm.match_format,
    tm.team_x_hltv_id, tm.team_y_hltv_id, g.candidate_map,
    xb.team_ban_rate_all AS x_ban_rate_all, xb.team_pick_rate_all AS x_pick_rate_all,
    xb.team_first_ban_rate_all AS x_first_ban_rate_all, xb.team_second_ban_rate_all AS x_second_ban_rate_all,
    xb.team_first_pick_rate_all AS x_first_pick_rate_all, xb.team_avg_ban_sequence_all AS x_avg_ban_sequence_all,
    xb.team_avg_pick_sequence_all AS x_avg_pick_sequence_all, xb.team_ban_rate_90d AS x_ban_rate_90d,
    xb.team_pick_rate_90d AS x_pick_rate_90d, xb.team_series_wr_when_map_played_all AS x_series_wr_when_map_played_all,
    xb.team_series_wr_when_map_played_180d AS x_series_wr_when_map_played_180d, xb.team_win_rate_30d AS x_win_rate_30d,
    xb.team_win_rate_90d AS x_win_rate_90d, xb.team_days_since_last_match AS x_days_since_last_match,
    xb.team_opportunity_count_all AS x_opportunity_count_all, xb.team_opportunity_count_90d AS x_opportunity_count_90d,
    xb.team_leftover_rate_all AS x_leftover_rate_all, xb.team_leftover_rate_90d AS x_leftover_rate_90d,
    xb.team_ban_rate_all_smoothed AS x_ban_rate_all_smoothed, xb.team_pick_rate_all_smoothed AS x_pick_rate_all_smoothed,
    xb.team_leftover_rate_all_smoothed AS x_leftover_rate_all_smoothed, xb.team_ban_rate_90d_smoothed AS x_ban_rate_90d_smoothed,
    xb.team_pick_rate_90d_smoothed AS x_pick_rate_90d_smoothed, xb.team_leftover_rate_90d_smoothed AS x_leftover_rate_90d_smoothed,
    yb.team_ban_rate_all AS y_ban_rate_all, yb.team_pick_rate_all AS y_pick_rate_all,
    yb.team_first_ban_rate_all AS y_first_ban_rate_all, yb.team_second_ban_rate_all AS y_second_ban_rate_all,
    yb.team_first_pick_rate_all AS y_first_pick_rate_all, yb.team_avg_ban_sequence_all AS y_avg_ban_sequence_all,
    yb.team_avg_pick_sequence_all AS y_avg_pick_sequence_all, yb.team_ban_rate_90d AS y_ban_rate_90d,
    yb.team_pick_rate_90d AS y_pick_rate_90d, yb.team_series_wr_when_map_played_all AS y_series_wr_when_map_played_all,
    yb.team_series_wr_when_map_played_180d AS y_series_wr_when_map_played_180d, yb.team_win_rate_30d AS y_win_rate_30d,
    yb.team_win_rate_90d AS y_win_rate_90d, yb.team_days_since_last_match AS y_days_since_last_match,
    yb.team_opportunity_count_all AS y_opportunity_count_all, yb.team_opportunity_count_90d AS y_opportunity_count_90d,
    yb.team_leftover_rate_all AS y_leftover_rate_all, yb.team_leftover_rate_90d AS y_leftover_rate_90d,
    yb.team_ban_rate_all_smoothed AS y_ban_rate_all_smoothed, yb.team_pick_rate_all_smoothed AS y_pick_rate_all_smoothed,
    yb.team_leftover_rate_all_smoothed AS y_leftover_rate_all_smoothed, yb.team_ban_rate_90d_smoothed AS y_ban_rate_90d_smoothed,
    yb.team_pick_rate_90d_smoothed AS y_pick_rate_90d_smoothed, yb.team_leftover_rate_90d_smoothed AS y_leftover_rate_90d_smoothed,
    xb.team_rank_asof AS x_rank_asof, yb.team_rank_asof AS y_rank_asof,
    (xb.team_rank_asof - yb.team_rank_asof) AS rank_diff_x_minus_y,
    xb.team_points_asof AS x_points_asof, yb.team_points_asof AS y_points_asof,
    (xb.team_points_asof - yb.team_points_asof) AS points_diff_x_minus_y,
    xb.global_team_ban_rate_best_of_all AS global_ban_rate_best_of_all,
    xb.global_team_pick_rate_best_of_all AS global_pick_rate_best_of_all,
    xb.global_leftover_rate_best_of_all AS global_leftover_rate_best_of_all,
    xb.h2h_match_count_all AS h2h_match_count_all, xb.h2h_team_win_rate_all AS h2h_x_win_rate_all,
    xb.h2h_candidate_map_count_all AS h2h_candidate_map_count_all,
    xb.h2h_team_win_rate_candidate_map_all AS h2h_x_win_rate_candidate_map_all,
    xb.team_pick_minus_opponent_ban_all AS x_pick_minus_y_ban_all,
    xb.opponent_pick_minus_team_ban_all AS y_pick_minus_x_ban_all,
    xb.team_avg_pick_sequence_minus_opponent_avg_pick_sequence AS x_avg_pick_sequence_minus_y_avg_pick_sequence,
    xb.team_avg_ban_sequence_minus_opponent_avg_ban_sequence AS x_avg_ban_sequence_minus_y_avg_ban_sequence,
    xb.team_series_wr_minus_opponent_series_wr_when_map_played_all AS x_series_wr_minus_y_series_wr_when_map_played_all,
    xb.team_win_rate_30d_minus_opponent_win_rate_30d AS x_win_rate_30d_minus_y_win_rate_30d,
    xb.team_keep_rate_all_smoothed AS x_keep_rate_all_smoothed, yb.team_keep_rate_all_smoothed AS y_keep_rate_all_smoothed,
    xb.team_keep_minus_opponent_keep_all_smoothed AS x_keep_minus_y_keep_all_smoothed,
    xb.team_keep_times_opponent_keep_all_smoothed AS x_keep_times_y_keep_all_smoothed,
    xb.team_pick_rate_all_smoothed + yb.team_pick_rate_all_smoothed AS combined_pick_rate_all_smoothed,
    xb.team_ban_rate_all_smoothed + yb.team_ban_rate_all_smoothed AS combined_ban_rate_all_smoothed,
    xb.team_leftover_rate_all_smoothed + yb.team_leftover_rate_all_smoothed AS combined_leftover_rate_all_smoothed
  FROM training_matches tm
  CROSS JOIN map_grid g
  LEFT JOIN x_base xb ON xb.match_key = tm.match_key AND xb.candidate_map = g.candidate_map
  LEFT JOIN y_base yb ON yb.match_key = tm.match_key AND yb.candidate_map = g.candidate_map
)
SELECT
  s.match_key, s.hltv_match_id, s.match_datetime, s.match_date, s.event_key, s.event_name,
  s.best_of, s.match_format, s.team_x_hltv_id, s.team_x_name, s.team_y_hltv_id, s.team_y_name,
  s.candidate_map, mm.is_leftover_map AS is_leftover_label,
  s.x_ban_rate_all, s.x_pick_rate_all, s.x_first_ban_rate_all, s.x_second_ban_rate_all, s.x_first_pick_rate_all,
  s.x_avg_ban_sequence_all, s.x_avg_pick_sequence_all, s.x_ban_rate_90d, s.x_pick_rate_90d,
  s.x_series_wr_when_map_played_all, s.x_series_wr_when_map_played_180d, s.x_win_rate_30d, s.x_win_rate_90d,
  s.x_days_since_last_match, s.x_opportunity_count_all, s.x_opportunity_count_90d, s.x_leftover_rate_all,
  s.x_leftover_rate_90d, s.x_ban_rate_all_smoothed, s.x_pick_rate_all_smoothed, s.x_leftover_rate_all_smoothed,
  s.x_ban_rate_90d_smoothed, s.x_pick_rate_90d_smoothed, s.x_leftover_rate_90d_smoothed,
  s.y_ban_rate_all, s.y_pick_rate_all, s.y_first_ban_rate_all, s.y_second_ban_rate_all, s.y_first_pick_rate_all,
  s.y_avg_ban_sequence_all, s.y_avg_pick_sequence_all, s.y_ban_rate_90d, s.y_pick_rate_90d,
  s.y_series_wr_when_map_played_all, s.y_series_wr_when_map_played_180d, s.y_win_rate_30d, s.y_win_rate_90d,
  s.y_days_since_last_match, s.y_opportunity_count_all, s.y_opportunity_count_90d, s.y_leftover_rate_all,
  s.y_leftover_rate_90d, s.y_ban_rate_all_smoothed, s.y_pick_rate_all_smoothed, s.y_leftover_rate_all_smoothed,
  s.y_ban_rate_90d_smoothed, s.y_pick_rate_90d_smoothed, s.y_leftover_rate_90d_smoothed,
  s.x_rank_asof, s.y_rank_asof, s.rank_diff_x_minus_y, s.x_points_asof, s.y_points_asof, s.points_diff_x_minus_y,
  s.global_ban_rate_best_of_all, s.global_pick_rate_best_of_all, s.global_leftover_rate_best_of_all,
  s.h2h_match_count_all, s.h2h_x_win_rate_all, s.h2h_candidate_map_count_all, s.h2h_x_win_rate_candidate_map_all,
  s.x_pick_minus_y_ban_all, s.y_pick_minus_x_ban_all, s.x_avg_pick_sequence_minus_y_avg_pick_sequence,
  s.x_avg_ban_sequence_minus_y_avg_ban_sequence, s.x_series_wr_minus_y_series_wr_when_map_played_all,
  s.x_win_rate_30d_minus_y_win_rate_30d, s.x_keep_rate_all_smoothed, s.y_keep_rate_all_smoothed,
  s.x_keep_minus_y_keep_all_smoothed, s.x_keep_times_y_keep_all_smoothed, s.combined_pick_rate_all_smoothed,
  s.combined_ban_rate_all_smoothed, s.combined_leftover_rate_all_smoothed
FROM scored s
JOIN hltv_ml.v_map_prediction_v2_match_map_outcomes mm
  ON mm.match_key = s.match_key AND mm.candidate_map = s.candidate_map
ORDER BY s.match_key, s.candidate_map;

-- =============================================================================
-- VERDICTS: row-count equality + multiset (EXCEPT ALL) equality, both directions.
-- =============================================================================
\echo '=== PARITY VERDICT (PASS requires n_old=n_new AND old_not_new=0 AND new_not_old=0) ==='
SELECT 'team_pick_unordered_v2' AS target,
  (SELECT COUNT(*) FROM d2_scratch.old_unordered) AS n_old,
  (SELECT COUNT(*) FROM d2_scratch.new_unordered) AS n_new,
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_unordered EXCEPT ALL SELECT * FROM d2_scratch.new_unordered) d) AS old_not_new,
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_unordered EXCEPT ALL SELECT * FROM d2_scratch.old_unordered) d) AS new_not_old,
  CASE WHEN (SELECT COUNT(*) FROM d2_scratch.old_unordered) = (SELECT COUNT(*) FROM d2_scratch.new_unordered)
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_unordered EXCEPT ALL SELECT * FROM d2_scratch.new_unordered) d) = 0
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_unordered EXCEPT ALL SELECT * FROM d2_scratch.old_unordered) d) = 0
       THEN 'PASS' ELSE 'FAIL' END AS verdict
UNION ALL
SELECT 'team_pick_ordered_v2',
  (SELECT COUNT(*) FROM d2_scratch.old_ordered),
  (SELECT COUNT(*) FROM d2_scratch.new_ordered),
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_ordered EXCEPT ALL SELECT * FROM d2_scratch.new_ordered) d),
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_ordered EXCEPT ALL SELECT * FROM d2_scratch.old_ordered) d),
  CASE WHEN (SELECT COUNT(*) FROM d2_scratch.old_ordered) = (SELECT COUNT(*) FROM d2_scratch.new_ordered)
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_ordered EXCEPT ALL SELECT * FROM d2_scratch.new_ordered) d) = 0
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_ordered EXCEPT ALL SELECT * FROM d2_scratch.old_ordered) d) = 0
       THEN 'PASS' ELSE 'FAIL' END
UNION ALL
SELECT 'leftover_v2',
  (SELECT COUNT(*) FROM d2_scratch.old_leftover),
  (SELECT COUNT(*) FROM d2_scratch.new_leftover),
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_leftover EXCEPT ALL SELECT * FROM d2_scratch.new_leftover) d),
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_leftover EXCEPT ALL SELECT * FROM d2_scratch.old_leftover) d),
  CASE WHEN (SELECT COUNT(*) FROM d2_scratch.old_leftover) = (SELECT COUNT(*) FROM d2_scratch.new_leftover)
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_leftover EXCEPT ALL SELECT * FROM d2_scratch.new_leftover) d) = 0
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_leftover EXCEPT ALL SELECT * FROM d2_scratch.old_leftover) d) = 0
       THEN 'PASS' ELSE 'FAIL' END
ORDER BY target;

-- Supplementary numeric witness: max abs diff on D1-sensitive smoothed/global cols
-- (0.0 confirms exact numeric equality, not just multiset membership).
\echo '=== max-abs-diff witness (unordered/ordered smoothed+global+diff cols; expect all 0) ==='
SELECT 'unordered' AS target,
  MAX(ABS(o.team_ban_rate_all_smoothed          - n.team_ban_rate_all_smoothed))          AS d_team_ban_sm,
  MAX(ABS(o.team_pick_rate_all_smoothed         - n.team_pick_rate_all_smoothed))         AS d_team_pick_sm,
  MAX(ABS(o.team_leftover_rate_all_smoothed     - n.team_leftover_rate_all_smoothed))     AS d_team_lft_sm,
  MAX(ABS(o.global_team_ban_rate_best_of_all    - n.global_team_ban_rate_best_of_all))    AS d_glob_ban,
  MAX(ABS(o.global_team_pick_rate_best_of_all   - n.global_team_pick_rate_best_of_all))   AS d_glob_pick,
  MAX(ABS(o.global_leftover_rate_best_of_all    - n.global_leftover_rate_best_of_all))    AS d_glob_lft,
  MAX(ABS(o.team_keep_times_opponent_keep_all_smoothed - n.team_keep_times_opponent_keep_all_smoothed)) AS d_keep_prod,
  MAX(ABS(o.team_days_since_last_match          - n.team_days_since_last_match))          AS d_days,
  COUNT(*) FILTER (WHERE o.h2h_team_win_rate_all IS DISTINCT FROM n.h2h_team_win_rate_all) AS h2h_null_mismatch
FROM d2_scratch.old_unordered o
JOIN d2_scratch.new_unordered n
  ON o.match_key=n.match_key AND o.team_role=n.team_role AND o.candidate_map=n.candidate_map;

\echo '=== max-abs-diff witness (leftover x/y/combined cols; expect all 0) ==='
SELECT 'leftover' AS target,
  MAX(ABS(o.x_ban_rate_all_smoothed         - n.x_ban_rate_all_smoothed))         AS d_x_ban_sm,
  MAX(ABS(o.y_pick_rate_all_smoothed        - n.y_pick_rate_all_smoothed))        AS d_y_pick_sm,
  MAX(ABS(o.global_ban_rate_best_of_all     - n.global_ban_rate_best_of_all))     AS d_glob_ban,
  MAX(ABS(o.combined_pick_rate_all_smoothed - n.combined_pick_rate_all_smoothed)) AS d_comb_pick,
  MAX(ABS(o.combined_leftover_rate_all_smoothed - n.combined_leftover_rate_all_smoothed)) AS d_comb_lft,
  MAX(ABS(o.x_keep_times_y_keep_all_smoothed - n.x_keep_times_y_keep_all_smoothed)) AS d_keep_prod,
  MAX(ABS(COALESCE(o.rank_diff_x_minus_y,0)   - COALESCE(n.rank_diff_x_minus_y,0)))   AS d_rankdiff,
  MAX(ABS(COALESCE(o.points_diff_x_minus_y,0) - COALESCE(n.points_diff_x_minus_y,0))) AS d_ptsdiff,
  COUNT(*) FILTER (WHERE o.rank_diff_x_minus_y IS DISTINCT FROM n.rank_diff_x_minus_y) AS rankdiff_null_mismatch
FROM d2_scratch.old_leftover o
JOIN d2_scratch.new_leftover n
  ON o.match_key=n.match_key AND o.candidate_map=n.candidate_map;

-- Edge-case spotlight: earliest matches (near-empty history -> many NULL features).
\echo '=== edge case: earliest sampled matches, per-target diff counts (expect 0) ==='
WITH earliest AS (
  SELECT match_key FROM d2_scratch.sample_matches ORDER BY match_datetime ASC, match_key ASC LIMIT 5
)
SELECT 'unordered_earliest' AS scope,
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_unordered WHERE match_key IN (SELECT match_key FROM earliest)
     EXCEPT ALL SELECT * FROM d2_scratch.new_unordered WHERE match_key IN (SELECT match_key FROM earliest)) d) AS diff_rows
UNION ALL
SELECT 'leftover_earliest',
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_leftover WHERE match_key IN (SELECT match_key FROM earliest)
     EXCEPT ALL SELECT * FROM d2_scratch.new_leftover WHERE match_key IN (SELECT match_key FROM earliest)) d);
