-- =============================================================================
-- Change D2 NEGATIVE CONTROL: prove the parity check in
-- d2_feature_frame_parity.sql is NON-HOLLOW -- i.e. it actually DETECTS a wrong
-- materialized frame. We deliberately corrupt a copy of the materialized frame in
-- TWO ways and rebuild the D2 views from the corrupted frame, then run the SAME
-- verdict machinery (row-count + EXCEPT ALL, both directions) used for the PASS.
-- Expectation: every target now reports FAIL.
--
--   Perturbation 1 (VALUE SHIFT): add +0.001 to team_ban_rate_all_smoothed on every
--                                 team_x frame row. Must surface as a non-zero
--                                 max-abs-diff and EXCEPT-ALL rows both ways
--                                 (unordered.team_ban_rate_all_smoothed and
--                                 leftover.x_ban_rate_all_smoothed +
--                                 combined_ban_rate_all_smoothed).
--   Perturbation 2 (DROP JOIN KEY): delete the team_y frame rows for the earliest
--                                 sampled match. Must surface as a row-count drop in
--                                 the unordered target (7 team_y rows vanish) and as
--                                 NULLed y_* values in the leftover target.
--
-- PREREQUISITE: run d2_feature_frame_parity.sql FIRST (this reuses its d2_scratch
-- objects: sample_matches, mv_frame, old_unordered, old_leftover). READ-ONLY vs
-- live objects; all mutation is confined to throwaway schema d2_scratch.
-- =============================================================================

\set ON_ERROR_STOP on

-- Corrupted copy of the materialized frame.
DROP TABLE IF EXISTS d2_scratch.pert CASCADE;
CREATE TABLE d2_scratch.pert AS SELECT * FROM d2_scratch.mv_frame;

-- Perturbation 1: value shift on all team_x rows.
UPDATE d2_scratch.pert
SET team_ban_rate_all_smoothed = COALESCE(team_ban_rate_all_smoothed, 0) + 0.001
WHERE team_role = 'team_x';

-- Perturbation 2: drop the team_y frame rows for the earliest sampled match.
DELETE FROM d2_scratch.pert
WHERE team_role = 'team_y'
  AND match_key = (SELECT match_key FROM d2_scratch.sample_matches ORDER BY match_datetime ASC, match_key ASC LIMIT 1);

\echo '=== rows deleted from corrupted frame (should be 7 = 1 match x 7 maps) ==='
SELECT (SELECT COUNT(*) FROM d2_scratch.mv_frame) AS clean_rows,
       (SELECT COUNT(*) FROM d2_scratch.pert)     AS pert_rows,
       (SELECT COUNT(*) FROM d2_scratch.mv_frame) - (SELECT COUNT(*) FROM d2_scratch.pert) AS deleted;

-- Rebuild the unordered view from the CORRUPTED frame (same query as new_unordered,
-- only the frame source differs).
CREATE TABLE d2_scratch.new_unordered_pert AS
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
JOIN d2_scratch.pert frame ON frame.match_key = tm.match_key
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = frame.match_key AND lbl.team_role = frame.team_role AND lbl.candidate_map = frame.candidate_map
ORDER BY frame.match_key, frame.team_role, frame.candidate_map;

-- Rebuild the leftover view from the CORRUPTED frame (same query as new_leftover,
-- only the frame source differs).
CREATE TABLE d2_scratch.new_leftover_pert AS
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
  SELECT frame.* FROM training_matches tm
  JOIN d2_scratch.pert frame ON frame.match_key = tm.match_key AND frame.team_hltv_id = tm.team_x_hltv_id
),
y_base AS (
  SELECT frame.* FROM training_matches tm
  JOIN d2_scratch.pert frame ON frame.match_key = tm.match_key AND frame.team_hltv_id = tm.team_y_hltv_id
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
-- SAME verdict machinery as the parity harness, now against the CORRUPTED views.
-- Expectation: verdict FAIL for both targets (non-zero diffs / count mismatch).
-- =============================================================================
\echo '=== NEGATIVE-CONTROL VERDICT (each row MUST be FAIL for the check to be valid) ==='
SELECT 'team_pick_unordered_v2 (corrupted)' AS target,
  (SELECT COUNT(*) FROM d2_scratch.old_unordered) AS n_old,
  (SELECT COUNT(*) FROM d2_scratch.new_unordered_pert) AS n_new,
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_unordered EXCEPT ALL SELECT * FROM d2_scratch.new_unordered_pert) d) AS old_not_new,
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_unordered_pert EXCEPT ALL SELECT * FROM d2_scratch.old_unordered) d) AS new_not_old,
  CASE WHEN (SELECT COUNT(*) FROM d2_scratch.old_unordered) = (SELECT COUNT(*) FROM d2_scratch.new_unordered_pert)
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_unordered EXCEPT ALL SELECT * FROM d2_scratch.new_unordered_pert) d) = 0
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_unordered_pert EXCEPT ALL SELECT * FROM d2_scratch.old_unordered) d) = 0
       THEN 'PASS' ELSE 'FAIL' END AS verdict
UNION ALL
SELECT 'leftover_v2 (corrupted)',
  (SELECT COUNT(*) FROM d2_scratch.old_leftover),
  (SELECT COUNT(*) FROM d2_scratch.new_leftover_pert),
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_leftover EXCEPT ALL SELECT * FROM d2_scratch.new_leftover_pert) d),
  (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_leftover_pert EXCEPT ALL SELECT * FROM d2_scratch.old_leftover) d),
  CASE WHEN (SELECT COUNT(*) FROM d2_scratch.old_leftover) = (SELECT COUNT(*) FROM d2_scratch.new_leftover_pert)
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.old_leftover EXCEPT ALL SELECT * FROM d2_scratch.new_leftover_pert) d) = 0
        AND (SELECT COUNT(*) FROM (SELECT * FROM d2_scratch.new_leftover_pert EXCEPT ALL SELECT * FROM d2_scratch.old_leftover) d) = 0
       THEN 'PASS' ELSE 'FAIL' END
ORDER BY target;

\echo '=== witness: the value-shift is measured as exactly 0.001 (unordered) ==='
SELECT MAX(ABS(o.team_ban_rate_all_smoothed - n.team_ban_rate_all_smoothed)) AS max_abs_diff_team_ban_sm,
       COUNT(*) FILTER (WHERE o.team_ban_rate_all_smoothed IS DISTINCT FROM n.team_ban_rate_all_smoothed) AS shifted_rows
FROM d2_scratch.old_unordered o
JOIN d2_scratch.new_unordered_pert n
  ON o.match_key=n.match_key AND o.team_role=n.team_role AND o.candidate_map=n.candidate_map;

\echo '=== witness: dropped-key match now has NULLed y_* in leftover (was non-null) ==='
SELECT COUNT(*) FILTER (WHERE o.y_ban_rate_all_smoothed IS DISTINCT FROM n.y_ban_rate_all_smoothed) AS y_col_mismatches,
       COUNT(*) FILTER (WHERE o.combined_ban_rate_all_smoothed IS DISTINCT FROM n.combined_ban_rate_all_smoothed) AS combined_mismatches
FROM d2_scratch.old_leftover o
JOIN d2_scratch.new_leftover_pert n
  ON o.match_key=n.match_key AND o.candidate_map=n.candidate_map;

-- Teardown: drop the whole throwaway schema so nothing is left behind.
\echo '=== teardown: dropping d2_scratch ==='
DROP SCHEMA IF EXISTS d2_scratch CASCADE;
