-- =============================================================================
-- Migration: materialize the shared per-match matchup feature frame ONCE for the
-- TRAINING path and rewrite the three v2 training views to JOIN their
-- target-specific labels onto it instead of each recomputing the frame via a
-- CROSS JOIN LATERAL scoring wrapper (change D2).
-- -----------------------------------------------------------------------------
-- Context / root cause:
--   The three v2 TRAINING views in 04_map_targets_training_features.sql --
--     * v_map_prediction_team_pick_unordered_v2_training_features
--     * v_map_prediction_team_pick_ordered_v2_training_features
--     * v_map_prediction_leftover_v2_training_features
--   each `CROSS JOIN LATERAL` a per-match scoring wrapper
--   (f_team_pick_unordered_v2_scoring_features / f_team_pick_ordered_v2_scoring_features
--   / f_leftover_v2_scoring_features). Every one of those wrappers bottoms out in the
--   SAME shared per-match feature computation hltv_ml.f_v2_team_matchup_feature_frame
--   (the D1 as-of version). A full retrain loads all three targets (one subprocess
--   each), so the identical per-match matchup feature frame is recomputed ~3x per
--   retrain over the same matches. The three targets share the FEATURES and differ
--   ONLY in their target-specific LABELS (and, for leftover, a pure reshape/pivot;
--   for ordered, two extra starter-context columns derived from match metadata).
--
-- This migration:
--   1. Materializes the shared per-match matchup feature frame ONCE, over exactly
--      the trainable-match driver used by the training views
--      (v_map_prediction_match_base JOIN v_map_prediction_trainable_veto_matches,
--       match_datetime IS NOT NULL; team_x = team1, team_y = team2 -- identical to
--       what all three wrappers receive), into
--      hltv_ml.mv_map_prediction_v2_training_feature_frame. Grain:
--      (match_key, team_role, candidate_map) -- one frame row per candidate map per
--      team role per trainable match. UNIQUE index on that grain.
--   2. Extends f_refresh_v2_inference_materialized_views() to refresh the new MV
--      LAST -- after every source it transitively depends on, including D1's
--      mv_map_prediction_v2_global_priors_running (the frame reads it) and the five
--      other inference MVs.
--   3. Rewrites the three training views to JOIN their labels onto the materialized
--      frame. The frame columns emitted are BYTE-FOR-BYTE the columns the wrappers
--      emitted (the unordered wrapper is a pass-through of the frame; the ordered
--      wrapper is the frame plus two starter-context columns derived purely from
--      match metadata; the leftover wrapper is a fixed team_x/team_y pivot of the
--      frame plus three additive `combined_*` columns). No feature arithmetic
--      changes -- only the SOURCE of the frame changes from a per-row LATERAL
--      recompute to a single materialized read. Verified bit-identical (max abs
--      diff = 0, equal row multisets) against the pre-D2 per-view output on a
--      bounded cross-timeline match sample; see
--      migrations/parity/d2_feature_frame_parity.* .
--
-- Compute: pre-D2, the frame is evaluated 3x per trainable match per retrain (once
--   per target subprocess). Post-D2 it is evaluated ONCE per trainable match (the
--   single MV refresh) and the three views become cheap label JOINs onto it -->
--   ~3x less DB feature compute per retrain. D1's as-of global_priors is preserved
--   verbatim inside the materialized frame (no O(n^2) re-introduced).
--
-- Prerequisites (already present at deploy time; see deploy_local_postgres.ps1):
--   - hltv_ml.f_v2_team_matchup_feature_frame            (03 + D1 as-of rewrite, STEP 6c)
--   - hltv_ml.mv_map_prediction_v2_global_priors_running (D1, STEP 6c)
--   - the five other v2 inference MVs                     (STEP 4 / STEP 6)
--   - hltv_ml.v_map_prediction_match_base                (STEP 3, 01_feature_helpers.sql)
--   - hltv_ml.v_map_prediction_trainable_veto_matches    (STEP 3, 01_feature_helpers.sql)
--   - hltv_ml.v_map_prediction_ordered_starter_derivation(STEP 3)
--   - hltv_ml.v_map_prediction_v2_active_map_pool        (STEP 2/3)
--   - hltv_ml.v_map_prediction_v2_team_map_opportunities (label view, STEP 3)
--   - hltv_ml.v_map_prediction_v2_match_map_outcomes     (label view, STEP 3)
--   - hltv_ml.f_refresh_v2_inference_materialized_views()(D1, STEP 6c)
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '10s';

CREATE SCHEMA IF NOT EXISTS hltv_ml;

-- -----------------------------------------------------------------------------
-- 1) Materialized shared per-match matchup feature frame for the TRAINING path.
--    One row per (match_key, team_role, candidate_map). team_x = team1_hltv_id,
--    team_y = team2_hltv_id -- exactly what all three training-view wrappers pass
--    to f_v2_team_matchup_feature_frame. The driver is the trainable-veto-match set
--    used by the unordered/leftover views (a superset of the ordered view's set,
--    which additionally requires starter_derivation_status = 'ok'; verified subset).
-- -----------------------------------------------------------------------------

-- CO-REFRESH COUPLING (do NOT decouple): this MV is a materialization of
-- hltv_ml.f_v2_team_matchup_feature_frame evaluated per trainable match. That
-- function reads the five v2 inference MVs AND D1's
-- mv_map_prediction_v2_global_priors_running. This MV MUST therefore be refreshed
-- LAST -- after every one of those sources -- or it will carry frame values that
-- are stale relative to them. The refresh helper (section 2) is the single place
-- that enforces this ordering.
DROP MATERIALIZED VIEW IF EXISTS hltv_ml.mv_map_prediction_v2_training_feature_frame;

CREATE MATERIALIZED VIEW hltv_ml.mv_map_prediction_v2_training_feature_frame AS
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
  WHERE mb.match_datetime IS NOT NULL
) tm
CROSS JOIN LATERAL hltv_ml.f_v2_team_matchup_feature_frame(
  p_match_datetime => tm.match_datetime,
  p_best_of => tm.best_of,
  p_match_format => tm.match_format,
  p_team_x_hltv_id => tm.team_x_hltv_id,
  p_team_y_hltv_id => tm.team_y_hltv_id
) frame;

-- Unique per frame grain; also lets REFRESH MATERIALIZED VIEW CONCURRENTLY be used
-- if ever needed.
CREATE UNIQUE INDEX idx_mv_mp_v2_training_feature_frame_grain
  ON hltv_ml.mv_map_prediction_v2_training_feature_frame (match_key, team_role, candidate_map);

-- Supports the leftover pivot, which splits the frame by (match_key, team_hltv_id,
-- candidate_map) into team_x / team_y sides.
CREATE INDEX idx_mv_mp_v2_training_feature_frame_team
  ON hltv_ml.mv_map_prediction_v2_training_feature_frame (match_key, team_hltv_id, candidate_map);

-- Match the access grants on the existing v2 training/inference objects. Guarded so
-- the migration still applies on hosts where a role is absent.
DO $grant$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cs_platform_owner') THEN
    GRANT ALL ON hltv_ml.mv_map_prediction_v2_training_feature_frame TO cs_platform_owner;
  END IF;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'map_model_infer_ro') THEN
    GRANT SELECT ON hltv_ml.mv_map_prediction_v2_training_feature_frame TO map_model_infer_ro;
  END IF;
END
$grant$;

-- -----------------------------------------------------------------------------
-- 2) Extend the refresh helper. The training feature frame MV is a strict
--    derivative of the frame function, which reads all five inference MVs and D1's
--    running-priors MV, so it MUST be refreshed LAST (placed after every other
--    REFRESH). This CREATE OR REPLACE supersedes D1's version and preserves every
--    refresh it performed, in the same order, then adds the training frame MV.
-- -----------------------------------------------------------------------------

CREATE OR REPLACE FUNCTION hltv_ml.f_refresh_v2_inference_materialized_views()
RETURNS VOID
LANGUAGE plpgsql
AS $$
BEGIN
  REFRESH MATERIALIZED VIEW hltv_ml.mv_map_prediction_v2_match_map_outcomes;
  REFRESH MATERIALIZED VIEW hltv_ml.mv_map_prediction_v2_team_map_opportunities;
  REFRESH MATERIALIZED VIEW hltv_ml.mv_map_prediction_team_veto_events;
  REFRESH MATERIALIZED VIEW hltv_ml.mv_map_prediction_team_map_results;
  REFRESH MATERIALIZED VIEW hltv_ml.mv_map_prediction_team_match_results;
  -- D1 CO-REFRESH GUARD: running-priors MV is a strict derivative of the
  -- opportunity MV; it must come after it. (Preserved from D1, do not reorder.)
  REFRESH MATERIALIZED VIEW hltv_ml.mv_map_prediction_v2_global_priors_running;
  -- D2 CO-REFRESH GUARD: the training feature frame MV materializes
  -- f_v2_team_matchup_feature_frame, which reads all of the MVs refreshed above
  -- (incl. the running-priors MV). It MUST be refreshed LAST so it never carries
  -- frame values that are stale relative to its sources. Do not reorder.
  REFRESH MATERIALIZED VIEW hltv_ml.mv_map_prediction_v2_training_feature_frame;
END;
$$;

-- -----------------------------------------------------------------------------
-- 3) Rewrite the three v2 training views to JOIN their labels onto the
--    materialized frame instead of CROSS JOIN LATERAL-ing a per-match scoring
--    wrapper. Output columns / names / order are preserved verbatim; only the
--    source of the frame changes (materialized read vs per-row recompute).
--
--    NOTE (deploy safety): the canonical bootstrap definitions of these views live
--    in 04_map_targets_training_features.sql (STEP 3) and are intentionally kept in
--    their pre-D2 wrapper form, because this MV is created only here (STEP 6e),
--    AFTER the numbered files run -- a CREATE VIEW that referenced a not-yet-created
--    MV would fail STEP 3. This migration is authoritative for the deployed views.
-- -----------------------------------------------------------------------------

-- 3a) Unordered team-pick target. The unordered wrapper was a pass-through of the
--     frame, so this joins the frame MV directly and attaches the label
--     (team_pick_flag) + identity columns from the opportunity view.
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
)
SELECT
  tm.match_key,
  tm.hltv_match_id,
  frame.match_datetime,
  tm.match_date,
  tm.event_key,
  tm.event_name,
  frame.best_of,
  frame.match_format,
  lbl.team_hltv_id,
  lbl.team_name,
  lbl.opponent_hltv_id,
  lbl.opponent_name,
  frame.team_role,
  frame.candidate_map,
  lbl.team_pick_flag AS is_team_pick_unordered_label,
  frame.team_ban_rate_all,
  frame.team_pick_rate_all,
  frame.team_first_ban_rate_all,
  frame.team_second_ban_rate_all,
  frame.team_first_pick_rate_all,
  frame.team_avg_ban_sequence_all,
  frame.team_avg_pick_sequence_all,
  frame.team_ban_rate_90d,
  frame.team_pick_rate_90d,
  frame.team_series_wr_when_map_played_all,
  frame.team_series_wr_when_map_played_180d,
  frame.team_win_rate_30d,
  frame.team_win_rate_90d,
  frame.team_days_since_last_match,
  frame.team_opportunity_count_all,
  frame.team_opportunity_count_90d,
  frame.team_leftover_rate_all,
  frame.team_leftover_rate_90d,
  frame.team_ban_rate_all_smoothed,
  frame.team_pick_rate_all_smoothed,
  frame.team_leftover_rate_all_smoothed,
  frame.team_ban_rate_90d_smoothed,
  frame.team_pick_rate_90d_smoothed,
  frame.team_leftover_rate_90d_smoothed,
  frame.opponent_ban_rate_all,
  frame.opponent_pick_rate_all,
  frame.opponent_first_ban_rate_all,
  frame.opponent_second_ban_rate_all,
  frame.opponent_first_pick_rate_all,
  frame.opponent_avg_ban_sequence_all,
  frame.opponent_avg_pick_sequence_all,
  frame.opponent_ban_rate_90d,
  frame.opponent_pick_rate_90d,
  frame.opponent_series_wr_when_map_played_all,
  frame.opponent_series_wr_when_map_played_180d,
  frame.opponent_win_rate_30d,
  frame.opponent_win_rate_90d,
  frame.opponent_days_since_last_match,
  frame.opponent_opportunity_count_all,
  frame.opponent_opportunity_count_90d,
  frame.opponent_leftover_rate_all,
  frame.opponent_leftover_rate_90d,
  frame.opponent_ban_rate_all_smoothed,
  frame.opponent_pick_rate_all_smoothed,
  frame.opponent_leftover_rate_all_smoothed,
  frame.opponent_ban_rate_90d_smoothed,
  frame.opponent_pick_rate_90d_smoothed,
  frame.opponent_leftover_rate_90d_smoothed,
  frame.team_rank_asof,
  frame.opponent_rank_asof,
  frame.rank_diff_team_minus_opponent,
  frame.team_points_asof,
  frame.opponent_points_asof,
  frame.points_diff_team_minus_opponent,
  frame.global_team_ban_rate_best_of_all,
  frame.global_team_pick_rate_best_of_all,
  frame.global_leftover_rate_best_of_all,
  frame.h2h_match_count_all,
  frame.h2h_team_win_rate_all,
  frame.h2h_candidate_map_count_all,
  frame.h2h_team_win_rate_candidate_map_all,
  frame.team_pick_minus_opponent_ban_all,
  frame.opponent_pick_minus_team_ban_all,
  frame.team_avg_pick_sequence_minus_opponent_avg_pick_sequence,
  frame.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  frame.team_series_wr_minus_opponent_series_wr_when_map_played_all,
  frame.team_win_rate_30d_minus_opponent_win_rate_30d,
  frame.team_pick_minus_opponent_ban_all_smoothed,
  frame.team_pick_minus_opponent_ban_90d_smoothed,
  frame.team_ban_minus_opponent_pick_all_smoothed,
  frame.team_ban_minus_opponent_pick_90d_smoothed,
  frame.team_keep_rate_all_smoothed,
  frame.opponent_keep_rate_all_smoothed,
  frame.team_keep_minus_opponent_keep_all_smoothed,
  frame.team_keep_times_opponent_keep_all_smoothed
FROM training_matches tm
JOIN hltv_ml.mv_map_prediction_v2_training_feature_frame frame
  ON frame.match_key = tm.match_key
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = frame.match_key
 AND lbl.team_role = frame.team_role
 AND lbl.candidate_map = frame.candidate_map
ORDER BY frame.match_key, frame.team_role, frame.candidate_map;

-- 3b) Ordered team-pick target (starter-conditioned). The ordered wrapper was the
--     frame plus two starter-context columns derived purely from match metadata
--     (starting_team_hltv_id / starting_team_side); those are reproduced inline with
--     the wrapper's exact CASE logic. Match set adds starter_derivation_status='ok'.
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
)
SELECT
  vm.match_key,
  vm.hltv_match_id,
  frame.match_datetime,
  vm.match_date,
  vm.event_key,
  vm.event_name,
  frame.best_of,
  frame.match_format,
  lbl.team_hltv_id,
  lbl.team_name,
  lbl.opponent_hltv_id,
  lbl.opponent_name,
  frame.team_role,
  frame.candidate_map,
  CASE
    WHEN vm.starting_team_hltv_id = vm.team_x_hltv_id THEN vm.team_x_hltv_id
    WHEN vm.starting_team_hltv_id = vm.team_y_hltv_id THEN vm.team_y_hltv_id
    ELSE NULL
  END AS starting_team_hltv_id,
  CASE
    WHEN vm.starting_team_hltv_id = vm.team_x_hltv_id THEN 'team_x'
    WHEN vm.starting_team_hltv_id = vm.team_y_hltv_id THEN 'team_y'
    ELSE NULL
  END AS starting_team_side,
  lbl.team_pick_flag AS is_team_pick_ordered_label,
  frame.team_ban_rate_all,
  frame.team_pick_rate_all,
  frame.team_first_ban_rate_all,
  frame.team_second_ban_rate_all,
  frame.team_first_pick_rate_all,
  frame.team_avg_ban_sequence_all,
  frame.team_avg_pick_sequence_all,
  frame.team_ban_rate_90d,
  frame.team_pick_rate_90d,
  frame.team_series_wr_when_map_played_all,
  frame.team_series_wr_when_map_played_180d,
  frame.team_win_rate_30d,
  frame.team_win_rate_90d,
  frame.team_days_since_last_match,
  frame.team_opportunity_count_all,
  frame.team_opportunity_count_90d,
  frame.team_leftover_rate_all,
  frame.team_leftover_rate_90d,
  frame.team_ban_rate_all_smoothed,
  frame.team_pick_rate_all_smoothed,
  frame.team_leftover_rate_all_smoothed,
  frame.team_ban_rate_90d_smoothed,
  frame.team_pick_rate_90d_smoothed,
  frame.team_leftover_rate_90d_smoothed,
  frame.opponent_ban_rate_all,
  frame.opponent_pick_rate_all,
  frame.opponent_first_ban_rate_all,
  frame.opponent_second_ban_rate_all,
  frame.opponent_first_pick_rate_all,
  frame.opponent_avg_ban_sequence_all,
  frame.opponent_avg_pick_sequence_all,
  frame.opponent_ban_rate_90d,
  frame.opponent_pick_rate_90d,
  frame.opponent_series_wr_when_map_played_all,
  frame.opponent_series_wr_when_map_played_180d,
  frame.opponent_win_rate_30d,
  frame.opponent_win_rate_90d,
  frame.opponent_days_since_last_match,
  frame.opponent_opportunity_count_all,
  frame.opponent_opportunity_count_90d,
  frame.opponent_leftover_rate_all,
  frame.opponent_leftover_rate_90d,
  frame.opponent_ban_rate_all_smoothed,
  frame.opponent_pick_rate_all_smoothed,
  frame.opponent_leftover_rate_all_smoothed,
  frame.opponent_ban_rate_90d_smoothed,
  frame.opponent_pick_rate_90d_smoothed,
  frame.opponent_leftover_rate_90d_smoothed,
  frame.team_rank_asof,
  frame.opponent_rank_asof,
  frame.rank_diff_team_minus_opponent,
  frame.team_points_asof,
  frame.opponent_points_asof,
  frame.points_diff_team_minus_opponent,
  frame.global_team_ban_rate_best_of_all,
  frame.global_team_pick_rate_best_of_all,
  frame.global_leftover_rate_best_of_all,
  frame.h2h_match_count_all,
  frame.h2h_team_win_rate_all,
  frame.h2h_candidate_map_count_all,
  frame.h2h_team_win_rate_candidate_map_all,
  frame.team_pick_minus_opponent_ban_all,
  frame.opponent_pick_minus_team_ban_all,
  frame.team_avg_pick_sequence_minus_opponent_avg_pick_sequence,
  frame.team_avg_ban_sequence_minus_opponent_avg_ban_sequence,
  frame.team_series_wr_minus_opponent_series_wr_when_map_played_all,
  frame.team_win_rate_30d_minus_opponent_win_rate_30d,
  frame.team_pick_minus_opponent_ban_all_smoothed,
  frame.team_pick_minus_opponent_ban_90d_smoothed,
  frame.team_ban_minus_opponent_pick_all_smoothed,
  frame.team_ban_minus_opponent_pick_90d_smoothed,
  frame.team_keep_rate_all_smoothed,
  frame.opponent_keep_rate_all_smoothed,
  frame.team_keep_minus_opponent_keep_all_smoothed,
  frame.team_keep_times_opponent_keep_all_smoothed
FROM valid_starter_matches vm
JOIN hltv_ml.mv_map_prediction_v2_training_feature_frame frame
  ON frame.match_key = vm.match_key
JOIN hltv_ml.v_map_prediction_v2_team_map_opportunities lbl
  ON lbl.match_key = frame.match_key
 AND lbl.team_role = frame.team_role
 AND lbl.candidate_map = frame.candidate_map
ORDER BY frame.match_key, frame.team_role, frame.candidate_map;

-- 3c) Leftover target. The leftover wrapper pivoted the frame into one row per
--     candidate_map with team_x -> x_* and team_y -> y_* columns plus three additive
--     combined_* columns. This reproduces that pivot from the frame MV (splitting on
--     team_hltv_id, exactly as the wrapper split x_base/y_base) and attaches the
--     is_leftover_map label from the match-map-outcome view.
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
map_grid AS (
  SELECT map_name AS candidate_map
  FROM hltv_ml.v_map_prediction_v2_active_map_pool
),
x_base AS (
  SELECT frame.*
  FROM training_matches tm
  JOIN hltv_ml.mv_map_prediction_v2_training_feature_frame frame
    ON frame.match_key = tm.match_key
   AND frame.team_hltv_id = tm.team_x_hltv_id
),
y_base AS (
  SELECT frame.*
  FROM training_matches tm
  JOIN hltv_ml.mv_map_prediction_v2_training_feature_frame frame
    ON frame.match_key = tm.match_key
   AND frame.team_hltv_id = tm.team_y_hltv_id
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
    tm.match_datetime,
    tm.best_of,
    -- Change D2 review fix: v_map_prediction_match_base.match_format is
    -- character varying(20); the pre-D2 wrapper (f_leftover_v2_scoring_features)
    -- declared RETURNS TABLE (... match_format TEXT ...), so the live leftover
    -- view's match_format column is `text`. CREATE OR REPLACE VIEW requires the
    -- replacement's column types to match the existing view exactly, so this must
    -- stay `text` (value-preserving cast; varchar(20) and text share the same
    -- underlying representation -- no value change).
    tm.match_format::text AS match_format,
    tm.team_x_hltv_id,
    tm.team_y_hltv_id,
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
  FROM training_matches tm
  CROSS JOIN map_grid g
  LEFT JOIN x_base xb
    ON xb.match_key = tm.match_key
   AND xb.candidate_map = g.candidate_map
  LEFT JOIN y_base yb
    ON yb.match_key = tm.match_key
   AND yb.candidate_map = g.candidate_map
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

COMMIT;
