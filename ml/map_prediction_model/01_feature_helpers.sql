-- =============================================================================
-- 01_feature_helpers.sql
-- -----------------------------------------------------------------------------
-- Helper views for map prediction feature engineering.
-- Grain notes:
--   - v_map_prediction_match_base: 1 row per match
--   - v_map_prediction_team_match_results: 2 rows per match (one per team)
--   - v_map_prediction_team_map_results: 2 * maps_played rows per match
--   - v_map_prediction_team_veto_events: veto-event grain
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

-- 1) Canonical map universe used for match-map feature scaffold.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_map_universe AS
WITH maps_from_veto AS (
  SELECT DISTINCT LOWER(TRIM(v.map_name)) AS map_name
  FROM hltv_metadata_bronze.fact_match_veto_process v
  WHERE v.map_name IS NOT NULL
),
maps_from_played AS (
  SELECT DISTINCT LOWER(TRIM(mp.map_name)) AS map_name
  FROM hltv_metadata_bronze.dim_matches m
  CROSS JOIN LATERAL UNNEST(m.maps_played) AS mp(map_name)
  WHERE mp.map_name IS NOT NULL
)
SELECT map_name
FROM (
  SELECT map_name FROM maps_from_veto
  UNION
  SELECT map_name FROM maps_from_played
) x
WHERE map_name <> ''
  AND map_name <> 'train';

-- 2) Match base with normalized target map1.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_match_base AS
SELECT
  m.match_key,
  m.hltv_match_id,
  m.match_datetime,
  m.match_datetime::date AS match_date,
  m.event_key,
  m.event_name,
  m.best_of,
  m.match_format,
  m.team1_hltv_id,
  m.team2_hltv_id,
  m.team1_name,
  m.team2_name,
  m.winner_team_hltv_id,
  LOWER(TRIM(m.maps_played[1])) AS map1_name,
  m.maps_played
FROM hltv_metadata_bronze.dim_matches m
WHERE m.match_datetime IS NOT NULL
  AND m.team1_hltv_id IS NOT NULL
  AND m.team2_hltv_id IS NOT NULL;

-- 2b) Match-level veto audit for format-transfer experiment eligibility.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_veto_format_audit AS
WITH veto_source AS (
  SELECT
    m.match_key,
    m.hltv_match_id,
    m.match_datetime,
    m.best_of,
    m.match_format,
    v.veto_sequence_number,
    LOWER(TRIM(COALESCE(v.action_type, ''))) AS action_type_l,
    LOWER(TRIM(COALESCE(v.veto_step_full, ''))) AS veto_step_l
  FROM hltv_metadata_bronze.dim_matches m
  JOIN hltv_metadata_bronze.fact_match_veto_process v
    ON v.match_key = m.match_key
  WHERE m.match_datetime IS NOT NULL
    AND m.team1_hltv_id IS NOT NULL
    AND m.team2_hltv_id IS NOT NULL
),
classified AS (
  SELECT
    vs.*,
    CASE
      WHEN vs.action_type_l IN ('ban', 'banned', 'remove', 'removed')
           OR vs.veto_step_l LIKE '% ban %'
           OR vs.veto_step_l LIKE 'ban %'
           OR vs.veto_step_l LIKE '% banned %'
           OR vs.veto_step_l LIKE '% removed %'
        THEN 'ban'
      WHEN vs.action_type_l IN ('pick', 'picked')
           OR vs.veto_step_l LIKE '% pick %'
           OR vs.veto_step_l LIKE 'pick %'
           OR vs.veto_step_l LIKE '% picked %'
        THEN 'pick'
      WHEN vs.action_type_l IN ('leftover', 'left_over', 'decider', 'remain', 'remaining')
           OR vs.veto_step_l LIKE '% decider %'
           OR vs.veto_step_l LIKE '% remaining %'
           OR vs.veto_step_l LIKE '% left %'
        THEN 'leftover'
      ELSE NULL
    END AS veto_action
  FROM veto_source vs
),
step_actions AS (
  SELECT
    c.match_key,
    c.hltv_match_id,
    c.match_datetime,
    c.best_of,
    c.match_format,
    c.veto_sequence_number,
    COUNT(*)::integer AS raw_rows_in_step,
    COUNT(DISTINCT c.veto_action) FILTER (WHERE c.veto_action IS NOT NULL)::integer AS classified_action_count,
    SUM(CASE WHEN c.veto_action IS NULL THEN 1 ELSE 0 END)::integer AS unclassified_row_count,
    MIN(c.veto_action) FILTER (WHERE c.veto_action IS NOT NULL) AS veto_action
  FROM classified c
  GROUP BY
    c.match_key,
    c.hltv_match_id,
    c.match_datetime,
    c.best_of,
    c.match_format,
    c.veto_sequence_number
),
match_templates AS (
  SELECT
    sa.match_key,
    sa.hltv_match_id,
    sa.match_datetime,
    sa.best_of,
    sa.match_format,
    COUNT(*)::integer AS veto_step_count,
    SUM(CASE WHEN sa.veto_action = 'ban' THEN 1 ELSE 0 END)::integer AS ban_step_count,
    SUM(CASE WHEN sa.veto_action = 'pick' THEN 1 ELSE 0 END)::integer AS pick_step_count,
    SUM(CASE WHEN sa.veto_action = 'leftover' THEN 1 ELSE 0 END)::integer AS leftover_step_count,
    SUM(CASE WHEN sa.classified_action_count <> 1 OR sa.unclassified_row_count > 0 THEN 1 ELSE 0 END)::integer AS malformed_step_count,
    STRING_AGG(
      COALESCE(
        CASE
          WHEN sa.classified_action_count = 1 AND sa.unclassified_row_count = 0 THEN sa.veto_action
          WHEN sa.classified_action_count > 1 THEN 'ambiguous'
          ELSE 'unknown'
        END,
        'unknown'
      ),
      ','
      ORDER BY sa.veto_sequence_number
    ) AS observed_action_template
  FROM step_actions sa
  GROUP BY
    sa.match_key,
    sa.hltv_match_id,
    sa.match_datetime,
    sa.best_of,
    sa.match_format
),
expected_templates AS (
  SELECT 1 AS best_of, 'ban,ban,ban,ban,ban,ban,leftover' AS expected_action_template
  UNION ALL
  SELECT 3 AS best_of, 'ban,ban,pick,pick,ban,ban,leftover' AS expected_action_template
  UNION ALL
  SELECT 5 AS best_of, 'ban,ban,pick,pick,pick,pick,leftover' AS expected_action_template
)
SELECT
  mt.match_key,
  mt.hltv_match_id,
  mt.match_datetime,
  mt.best_of,
  mt.match_format,
  mt.veto_step_count,
  mt.ban_step_count,
  mt.pick_step_count,
  mt.leftover_step_count,
  mt.malformed_step_count,
  mt.observed_action_template,
  et.expected_action_template,
  CASE
    WHEN mt.best_of NOT IN (1, 3, 5) THEN 'unsupported_best_of'
    WHEN mt.veto_step_count <> 7 THEN 'invalid_step_count'
    WHEN mt.malformed_step_count > 0 THEN 'ambiguous_or_unclassified_step'
    WHEN mt.observed_action_template IS DISTINCT FROM et.expected_action_template THEN 'template_mismatch'
    ELSE 'eligible'
  END AS exclusion_reason,
  CASE
    WHEN mt.best_of IN (1, 3, 5)
      AND mt.veto_step_count = 7
      AND mt.malformed_step_count = 0
      AND mt.observed_action_template IS NOT DISTINCT FROM et.expected_action_template
      THEN 1
    ELSE 0
  END AS is_trainable_veto_match
FROM match_templates mt
LEFT JOIN expected_templates et
  ON et.best_of = mt.best_of;

-- 2c) Per-format audit summary to show trainable sample balance before training.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_veto_format_audit_summary AS
SELECT
  vfa.best_of,
  COUNT(*)::bigint AS joined_match_count,
  SUM(CASE WHEN vfa.is_trainable_veto_match = 1 THEN 1 ELSE 0 END)::bigint AS trainable_match_count,
  SUM(CASE WHEN vfa.is_trainable_veto_match = 0 THEN 1 ELSE 0 END)::bigint AS malformed_match_count,
  STRING_AGG(DISTINCT vfa.exclusion_reason, ',' ORDER BY vfa.exclusion_reason)
    FILTER (WHERE vfa.is_trainable_veto_match = 0) AS malformed_reasons,
  MIN(vfa.expected_action_template) AS expected_action_template
FROM hltv_ml.v_map_prediction_veto_format_audit vfa
GROUP BY vfa.best_of
ORDER BY vfa.best_of;

-- 2d) Canonical eligible match list for downstream veto experiment datasets.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_trainable_veto_matches AS
SELECT
  vfa.match_key,
  vfa.best_of,
  vfa.match_format,
  vfa.expected_action_template,
  vfa.observed_action_template
FROM hltv_ml.v_map_prediction_veto_format_audit vfa
WHERE vfa.is_trainable_veto_match = 1;

-- 3) Team-level match outcomes (one row per team per match).
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_team_match_results AS
SELECT
  mb.match_key,
  mb.hltv_match_id,
  mb.match_datetime,
  mb.match_date,
  mb.event_key,
  mb.event_name,
  mb.best_of,
  mb.match_format,
  mb.team1_hltv_id AS team_hltv_id,
  mb.team1_name AS team_name,
  mb.team2_hltv_id AS opponent_hltv_id,
  mb.team2_name AS opponent_name,
  CASE
    WHEN mb.winner_team_hltv_id = mb.team1_hltv_id THEN 1
    WHEN mb.winner_team_hltv_id IS NULL THEN NULL
    ELSE 0
  END AS won_flag,
  mb.map1_name
FROM hltv_ml.v_map_prediction_match_base mb

UNION ALL

SELECT
  mb.match_key,
  mb.hltv_match_id,
  mb.match_datetime,
  mb.match_date,
  mb.event_key,
  mb.event_name,
  mb.best_of,
  mb.match_format,
  mb.team2_hltv_id AS team_hltv_id,
  mb.team2_name AS team_name,
  mb.team1_hltv_id AS opponent_hltv_id,
  mb.team1_name AS opponent_name,
  CASE
    WHEN mb.winner_team_hltv_id = mb.team2_hltv_id THEN 1
    WHEN mb.winner_team_hltv_id IS NULL THEN NULL
    ELSE 0
  END AS won_flag,
  mb.map1_name
FROM hltv_ml.v_map_prediction_match_base mb;

-- 4) Team-level map outcomes (one row per team per played map).
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_team_map_results AS
WITH match_maps AS (
  SELECT
    mb.match_key,
    mb.hltv_match_id,
    mb.match_datetime,
    mb.match_date,
    mb.best_of,
    mb.match_format,
    mb.team1_hltv_id,
    mb.team2_hltv_id,
    mb.team1_name,
    mb.team2_name,
    mb.winner_team_hltv_id,
    LOWER(TRIM(mp.map_name)) AS map_name,
    mp.map_order
  FROM hltv_ml.v_map_prediction_match_base mb
  CROSS JOIN LATERAL UNNEST(mb.maps_played) WITH ORDINALITY AS mp(map_name, map_order)
  WHERE mp.map_name IS NOT NULL
    AND LOWER(TRIM(mp.map_name)) <> 'train'
)
SELECT
  mm.match_key,
  mm.hltv_match_id,
  mm.match_datetime,
  mm.match_date,
  mm.best_of,
  mm.match_format,
  mm.map_name,
  mm.map_order,
  mm.team1_hltv_id AS team_hltv_id,
  mm.team1_name AS team_name,
  mm.team2_hltv_id AS opponent_hltv_id,
  mm.team2_name AS opponent_name,
  CASE
    WHEN mm.winner_team_hltv_id = mm.team1_hltv_id THEN 1
    WHEN mm.winner_team_hltv_id IS NULL THEN NULL
    ELSE 0
  END AS map_win_flag
FROM match_maps mm

UNION ALL

SELECT
  mm.match_key,
  mm.hltv_match_id,
  mm.match_datetime,
  mm.match_date,
  mm.best_of,
  mm.match_format,
  mm.map_name,
  mm.map_order,
  mm.team2_hltv_id AS team_hltv_id,
  mm.team2_name AS team_name,
  mm.team1_hltv_id AS opponent_hltv_id,
  mm.team1_name AS opponent_name,
  CASE
    WHEN mm.winner_team_hltv_id = mm.team2_hltv_id THEN 1
    WHEN mm.winner_team_hltv_id IS NULL THEN NULL
    ELSE 0
  END AS map_win_flag
FROM match_maps mm;

-- 5) Normalized veto events with action classification and order markers.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_team_veto_events AS
WITH veto_raw AS (
  SELECT
    v.match_key,
    mb.match_datetime,
    mb.match_date,
    mb.best_of,
    mb.match_format,
    v.veto_sequence_number,
    v.hltv_team_id AS team_hltv_id,
    v.team_name,
    CASE
      WHEN mb.team1_hltv_id = v.hltv_team_id THEN mb.team2_hltv_id
      WHEN mb.team2_hltv_id = v.hltv_team_id THEN mb.team1_hltv_id
      ELSE NULL
    END AS opponent_hltv_id,
    LOWER(TRIM(v.map_name)) AS map_name,
    LOWER(COALESCE(v.action_type, '')) AS action_type_l,
    LOWER(COALESCE(v.veto_step_full, '')) AS veto_step_l
  FROM hltv_metadata_bronze.fact_match_veto_process v
  JOIN hltv_ml.v_map_prediction_match_base mb
    ON mb.match_key = v.match_key
  WHERE v.hltv_team_id IS NOT NULL
    AND v.map_name IS NOT NULL
    AND LOWER(TRIM(v.map_name)) <> 'train'
),
veto_classified AS (
  SELECT
    vr.*,
    CASE
      WHEN vr.action_type_l IN ('ban', 'banned', 'remove', 'removed')
           OR vr.veto_step_l LIKE '% ban %'
           OR vr.veto_step_l LIKE 'ban %'
           OR vr.veto_step_l LIKE '% banned %'
           OR vr.veto_step_l LIKE '% removed %'
        THEN 'ban'
      WHEN vr.action_type_l IN ('pick', 'picked')
           OR vr.veto_step_l LIKE '% pick %'
           OR vr.veto_step_l LIKE 'pick %'
           OR vr.veto_step_l LIKE '% picked %'
        THEN 'pick'
      WHEN vr.action_type_l IN ('leftover', 'left_over', 'decider', 'remain', 'remaining')
           OR vr.veto_step_l LIKE '% decider %'
           OR vr.veto_step_l LIKE '% remaining %'
           OR vr.veto_step_l LIKE '% left %'
        THEN 'leftover'
      ELSE NULL
    END AS veto_action
  FROM veto_raw vr
),
veto_ranked AS (
  SELECT
    vc.*,
    ROW_NUMBER() OVER (
      PARTITION BY vc.match_key, vc.team_hltv_id, vc.veto_action
      ORDER BY vc.veto_sequence_number
    ) AS action_order_for_team
  FROM veto_classified vc
  WHERE vc.veto_action IS NOT NULL
)
SELECT
  vr.match_key,
  vr.match_datetime,
  vr.match_date,
  vr.best_of,
  vr.match_format,
  vr.veto_sequence_number,
  vr.team_hltv_id,
  vr.team_name,
  vr.opponent_hltv_id,
  vr.map_name,
  vr.veto_action,
  vr.action_order_for_team,
  CASE
    WHEN vr.veto_action = 'ban' AND vr.action_order_for_team = 1 THEN 1
    ELSE 0
  END AS is_first_ban,
  CASE
    WHEN vr.veto_action = 'ban' AND vr.action_order_for_team = 2 THEN 1
    ELSE 0
  END AS is_second_ban,
  CASE
    WHEN vr.veto_action = 'pick' AND vr.action_order_for_team = 1 THEN 1
    ELSE 0
  END AS is_first_pick
FROM veto_ranked vr;

-- 6) Raw action-type vocabulary profile for training data-quality gates.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_veto_action_vocabulary AS
SELECT
  LOWER(TRIM(COALESCE(action_type, ''))) AS action_type_l,
  COUNT(*)::bigint AS rows
FROM hltv_metadata_bronze.fact_match_veto_process
GROUP BY LOWER(TRIM(COALESCE(action_type, '')));

-- 7) Match slot configuration for ordered targets (supports Bo1/Bo3/Bo5 only).
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_match_slot_config AS
SELECT
  mb.match_key,
  mb.best_of,
  CASE
    WHEN mb.best_of IN (1, 3, 5) THEN mb.best_of
    ELSE NULL
  END AS slot_count,
  CASE
    WHEN mb.best_of IN (1, 3, 5) THEN 1
    ELSE 0
  END AS is_supported_best_of
FROM hltv_ml.v_map_prediction_match_base mb;

-- 8) Starter derivation from veto sequence step 1 (first-ban actor).
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_starter_derivation AS
WITH first_veto_step AS (
  SELECT
    v.match_key,
    v.veto_sequence_number,
    v.hltv_team_id AS first_veto_team_hltv_id,
    LOWER(TRIM(COALESCE(v.action_type, ''))) AS first_veto_action_type_l
  FROM hltv_metadata_bronze.fact_match_veto_process v
  WHERE v.veto_sequence_number = 1
)
SELECT
  mb.match_key,
  mb.hltv_match_id,
  mb.match_datetime,
  mb.match_date,
  mb.best_of,
  mb.match_format,
  mb.team1_hltv_id AS team_x_hltv_id,
  mb.team2_hltv_id AS team_y_hltv_id,
  fvs.first_veto_team_hltv_id,
  fvs.first_veto_action_type_l,
  CASE
    WHEN fvs.first_veto_team_hltv_id = mb.team1_hltv_id THEN mb.team1_hltv_id
    WHEN fvs.first_veto_team_hltv_id = mb.team2_hltv_id THEN mb.team2_hltv_id
    ELSE NULL
  END AS starting_team_hltv_id,
  CASE
    WHEN fvs.first_veto_team_hltv_id = mb.team1_hltv_id THEN 'team_x'
    WHEN fvs.first_veto_team_hltv_id = mb.team2_hltv_id THEN 'team_y'
    ELSE NULL
  END AS starting_team_side,
  CASE
    WHEN fvs.match_key IS NULL THEN 'missing_first_veto_step'
    WHEN fvs.first_veto_team_hltv_id IS NULL THEN 'missing_first_veto_team'
    WHEN fvs.first_veto_team_hltv_id NOT IN (mb.team1_hltv_id, mb.team2_hltv_id) THEN 'first_veto_team_not_in_match_teams'
    ELSE 'ok'
  END AS starter_derivation_status
FROM hltv_ml.v_map_prediction_match_base mb
LEFT JOIN first_veto_step fvs
  ON fvs.match_key = mb.match_key;

-- 9) Diagnostics for rows dropped from ordered datasets due to starter derivation.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_starter_drop_diagnostics AS
SELECT
  osd.starter_derivation_status,
  COUNT(*)::bigint AS dropped_match_count
FROM hltv_ml.v_map_prediction_ordered_starter_derivation osd
WHERE osd.starter_derivation_status <> 'ok'
GROUP BY osd.starter_derivation_status;

-- 10) V2 active map pool - time-aware / versioned pool for v2 models.
-- -----------------------------------------------------------------------------
-- DESIGN: The pool is now resolved from hltv_ml.map_pool_version_history (see
-- migrations/20260531_v2_pool_versioning.sql).  This view returns the pool
-- active as of CURRENT_DATE, which is the correct set for inference-time
-- scoring.  For training-time resolution, call
--   hltv_ml.f_v2_active_map_pool_as_of(match_date) directly.
--
-- WHY: A static VALUES list caused silent row-drops via inner joins whenever
-- Valve rotated the map pool, corrupting per-(match,team) row counts and label
-- bases with no loud failure.  The versioned table + assertion views below
-- surface such failures before they reach model training.
--
-- BACKWARD COMPATIBILITY: This view still returns a single column `map_name`
-- of type TEXT — all existing consumers (v_map_prediction_v2_map_universe,
-- v_map_prediction_v2_match_map_outcomes, scoring functions) are unchanged.
--
-- DEPENDENCY: Requires hltv_ml.map_pool_version_history to be populated
-- (created and seeded by migrations/20260531_v2_pool_versioning.sql).
-- In a dev environment without that migration applied, this view will fail to
-- create (relation not found). Run the migration before deploying this file.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_active_map_pool AS
-- Fix: resolve the SINGLE applicable version first, then unnest.
-- The previous LIMIT 7 after UNNEST truncated MAP ROWS not versions, causing
-- silent corruption when two version rows overlapped for the same date.
SELECT LOWER(TRIM(m)) AS map_name
FROM (
    SELECT map_names
    FROM hltv_ml.map_pool_version_history
    WHERE effective_from <= CURRENT_DATE
      AND (effective_to IS NULL OR effective_to > CURRENT_DATE)
    ORDER BY effective_from DESC
    LIMIT 1
) v
CROSS JOIN LATERAL UNNEST(v.map_names) AS m;

-- 10a) As-of resolver function for training-time pool resolution.
-- Returns the pool that was active on p_match_date.
-- Training pipelines MUST call this (not the view) for historical matches.
-- Returns no rows if match_date predates all known pool entries — callers
-- should treat a NULL result as a DQ error (no pool known for that date).
CREATE OR REPLACE FUNCTION hltv_ml.f_v2_active_map_pool_as_of(
    p_match_date DATE
)
RETURNS TABLE (map_name TEXT)
LANGUAGE SQL
STABLE
AS $$
-- Fix: resolve the SINGLE applicable version first, then unnest.
-- The previous LIMIT 7 after UNNEST truncated MAP ROWS not versions, causing
-- silent corruption when two version rows overlapped for the same date.
SELECT LOWER(TRIM(m)) AS map_name
FROM (
    SELECT map_names
    FROM hltv_ml.map_pool_version_history
    WHERE effective_from <= p_match_date
      AND (effective_to IS NULL OR effective_to > p_match_date)
    ORDER BY effective_from DESC
    LIMIT 1
) v
CROSS JOIN LATERAL UNNEST(v.map_names) AS m
$$;

-- 10b) Out-of-pool assertion view.
-- NON-EMPTY RESULT = LOUD FAILURE: a trainable match has a picked map that
-- is not in the pool that was active on the match date.  This would silently
-- drop rows from training via inner joins.  Check this view before any
-- training run; it must return zero rows.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_out_of_pool_assertion AS
WITH trainable_picks AS (
    SELECT
        mb.match_key,
        mb.match_date,
        LOWER(TRIM(v.map_name)) AS picked_map
    FROM hltv_metadata_bronze.fact_match_veto_process v
    JOIN hltv_ml.v_map_prediction_match_base mb
        ON mb.match_key = v.match_key
    JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm
        ON tvm.match_key = mb.match_key
    WHERE v.map_name IS NOT NULL
      AND LOWER(TRIM(v.map_name)) NOT IN ('', 'train')
      AND (
          LOWER(TRIM(COALESCE(v.action_type, ''))) IN ('pick', 'picked')
          OR LOWER(TRIM(COALESCE(v.veto_step_full, ''))) LIKE '% pick %'
          OR LOWER(TRIM(COALESCE(v.veto_step_full, ''))) LIKE 'pick %'
          OR LOWER(TRIM(COALESCE(v.veto_step_full, ''))) LIKE '% picked %'
      )
)
SELECT DISTINCT
    tp.match_key,
    tp.match_date,
    tp.picked_map,
    'OUT_OF_POOL_PICK'::TEXT AS assertion_type,
    (
        'Trainable match contains a picked map not in the as-of active pool. '
        'This would silently drop rows from training via inner joins. '
        'ACTION REQUIRED: update map_pool_version_history or exclude this match.'
    )::TEXT AS assertion_message
FROM trainable_picks tp
WHERE NOT EXISTS (
    SELECT 1
    FROM hltv_ml.map_pool_version_history mph
    WHERE mph.effective_from <= tp.match_date
      AND (mph.effective_to IS NULL OR mph.effective_to > tp.match_date)
      AND LOWER(TRIM(tp.picked_map)) = ANY(
              ARRAY(SELECT LOWER(TRIM(m)) FROM UNNEST(mph.map_names) AS m)
          )
);

-- 10c) Per-(match,team) row-count invariant check view.
-- NON-EMPTY RESULT = INVARIANT VIOLATED: a (match_key, team_role) pair in
-- v2_team_map_opportunities does not have exactly pool_size rows.
-- Check this view before any training run; it must return zero rows.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_pool_row_count_check AS
WITH expected_pool_size AS (
    SELECT COUNT(*)::integer AS pool_size
    FROM hltv_ml.v_map_prediction_v2_active_map_pool
),
actual_counts AS (
    SELECT
        opp.match_key,
        opp.match_date,
        opp.team_role,
        COUNT(*)::integer AS row_count
    FROM hltv_ml.v_map_prediction_v2_team_map_opportunities opp
    GROUP BY opp.match_key, opp.match_date, opp.team_role
)
SELECT
    ac.match_key,
    ac.match_date,
    ac.team_role,
    ac.row_count   AS actual_rows,
    eps.pool_size  AS expected_rows,
    'ROW_COUNT_MISMATCH'::TEXT AS assertion_type,
    format(
        'Expected %s rows (pool_size) for (match_key=%s, team_role=%s) but got %s. '
        'Indicates pool-definition/data mismatch.',
        eps.pool_size,
        ac.match_key,
        ac.team_role,
        ac.row_count
    )::TEXT AS assertion_message
FROM actual_counts ac
CROSS JOIN expected_pool_size eps
WHERE ac.row_count <> eps.pool_size;

-- 11) V2 map universe filtered to active pool only.
-- This is the v2 equivalent of v_map_prediction_map_universe but restricted
-- to the 7 active maps defined in v2_config.py.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_map_universe AS
WITH maps_from_veto AS (
  SELECT DISTINCT LOWER(TRIM(v.map_name)) AS map_name
  FROM hltv_metadata_bronze.fact_match_veto_process v
  WHERE v.map_name IS NOT NULL
    AND LOWER(TRIM(v.map_name)) IN (SELECT map_name FROM hltv_ml.v_map_prediction_v2_active_map_pool)
),
maps_from_played AS (
  SELECT DISTINCT LOWER(TRIM(mp.map_name)) AS map_name
  FROM hltv_metadata_bronze.dim_matches m
  CROSS JOIN LATERAL UNNEST(m.maps_played) AS mp(map_name)
  WHERE mp.map_name IS NOT NULL
    AND LOWER(TRIM(mp.map_name)) IN (SELECT map_name FROM hltv_ml.v_map_prediction_v2_active_map_pool)
)
SELECT map_name
FROM (
  SELECT map_name FROM maps_from_veto
  UNION
  SELECT map_name FROM maps_from_played
) x
WHERE map_name <> ''
  AND map_name IN (SELECT map_name FROM hltv_ml.v_map_prediction_v2_active_map_pool);

-- 12) Trainable v2 match-map outcomes at the active-pool grain.
-- One row per (match, candidate_map) with explicit team_x/team_y veto outcomes.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_match_map_outcomes AS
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
  WHERE mb.best_of IN (1, 3, 5)
),
candidate_grid AS (
  SELECT
    tm.*,
    pool.map_name AS candidate_map
  FROM training_matches tm
  CROSS JOIN hltv_ml.v_map_prediction_v2_active_map_pool pool
),
team_actions AS (
  SELECT
    ve.match_key,
    ve.team_hltv_id,
    ve.map_name,
    MAX(CASE WHEN ve.veto_action = 'ban' THEN 1 ELSE 0 END) AS ban_flag,
    MAX(CASE WHEN ve.veto_action = 'pick' THEN 1 ELSE 0 END) AS pick_flag,
    MAX(ve.is_first_ban) AS first_ban_flag,
    MAX(ve.is_second_ban) AS second_ban_flag,
    MAX(ve.is_first_pick) AS first_pick_flag
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  WHERE ve.map_name IN (SELECT map_name FROM hltv_ml.v_map_prediction_v2_active_map_pool)
  GROUP BY
    ve.match_key,
    ve.team_hltv_id,
    ve.map_name
),
leftover_map_by_match AS (
  SELECT
    v.match_key,
    MIN(LOWER(TRIM(v.map_name))) AS leftover_map_name
  FROM hltv_metadata_bronze.fact_match_veto_process v
  JOIN hltv_ml.v_map_prediction_trainable_veto_matches tvm
    ON tvm.match_key = v.match_key
  WHERE (
      LOWER(TRIM(COALESCE(v.action_type, ''))) IN ('leftover', 'left_over', 'decider', 'remain', 'remaining')
      OR LOWER(TRIM(COALESCE(v.veto_step_full, ''))) LIKE '% decider %'
      OR LOWER(TRIM(COALESCE(v.veto_step_full, ''))) LIKE '% remaining %'
      OR LOWER(TRIM(COALESCE(v.veto_step_full, ''))) LIKE '% left %'
    )
    AND v.map_name IS NOT NULL
    AND LOWER(TRIM(v.map_name)) IN (SELECT map_name FROM hltv_ml.v_map_prediction_v2_active_map_pool)
  GROUP BY v.match_key
)
SELECT
  cg.match_key,
  cg.hltv_match_id,
  cg.match_datetime,
  cg.match_date,
  cg.event_key,
  cg.event_name,
  cg.best_of,
  cg.match_format,
  cg.team_x_hltv_id,
  cg.team_x_name,
  cg.team_y_hltv_id,
  cg.team_y_name,
  cg.candidate_map,
  COALESCE(xa.ban_flag, 0) AS x_ban_flag,
  COALESCE(xa.pick_flag, 0) AS x_pick_flag,
  COALESCE(xa.first_ban_flag, 0) AS x_first_ban_flag,
  COALESCE(xa.second_ban_flag, 0) AS x_second_ban_flag,
  COALESCE(xa.first_pick_flag, 0) AS x_first_pick_flag,
  COALESCE(ya.ban_flag, 0) AS y_ban_flag,
  COALESCE(ya.pick_flag, 0) AS y_pick_flag,
  COALESCE(ya.first_ban_flag, 0) AS y_first_ban_flag,
  COALESCE(ya.second_ban_flag, 0) AS y_second_ban_flag,
  COALESCE(ya.first_pick_flag, 0) AS y_first_pick_flag,
  CASE
    WHEN lmbm.leftover_map_name = cg.candidate_map THEN 1
    ELSE 0
  END AS is_leftover_map
FROM candidate_grid cg
LEFT JOIN team_actions xa
  ON xa.match_key = cg.match_key
 AND xa.team_hltv_id = cg.team_x_hltv_id
 AND xa.map_name = cg.candidate_map
LEFT JOIN team_actions ya
  ON ya.match_key = cg.match_key
 AND ya.team_hltv_id = cg.team_y_hltv_id
 AND ya.map_name = cg.candidate_map
LEFT JOIN leftover_map_by_match lmbm
  ON lmbm.match_key = cg.match_key;

-- 13) Team-centric v2 opportunity rows for pooled pick/ban/leftover history features.
-- One row per (match, team_role, candidate_map) for trainable matches and active maps.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_team_map_opportunities AS
SELECT
  mm.match_key,
  mm.hltv_match_id,
  mm.match_datetime,
  mm.match_date,
  mm.event_key,
  mm.event_name,
  mm.best_of,
  mm.match_format,
  mm.team_x_hltv_id AS team_hltv_id,
  mm.team_x_name AS team_name,
  mm.team_y_hltv_id AS opponent_hltv_id,
  mm.team_y_name AS opponent_name,
  'team_x' AS team_role,
  mm.candidate_map,
  mm.x_ban_flag AS team_ban_flag,
  mm.x_pick_flag AS team_pick_flag,
  mm.x_first_ban_flag AS team_first_ban_flag,
  mm.x_second_ban_flag AS team_second_ban_flag,
  mm.x_first_pick_flag AS team_first_pick_flag,
  mm.y_ban_flag AS opponent_ban_flag,
  mm.y_pick_flag AS opponent_pick_flag,
  mm.is_leftover_map
FROM hltv_ml.v_map_prediction_v2_match_map_outcomes mm
UNION ALL
SELECT
  mm.match_key,
  mm.hltv_match_id,
  mm.match_datetime,
  mm.match_date,
  mm.event_key,
  mm.event_name,
  mm.best_of,
  mm.match_format,
  mm.team_y_hltv_id AS team_hltv_id,
  mm.team_y_name AS team_name,
  mm.team_x_hltv_id AS opponent_hltv_id,
  mm.team_x_name AS opponent_name,
  'team_y' AS team_role,
  mm.candidate_map,
  mm.y_ban_flag AS team_ban_flag,
  mm.y_pick_flag AS team_pick_flag,
  mm.y_first_ban_flag AS team_first_ban_flag,
  mm.y_second_ban_flag AS team_second_ban_flag,
  mm.y_first_pick_flag AS team_first_pick_flag,
  mm.x_ban_flag AS opponent_ban_flag,
  mm.x_pick_flag AS opponent_pick_flag,
  mm.is_leftover_map
FROM hltv_ml.v_map_prediction_v2_match_map_outcomes mm;

-- 14) Shared veto-action normalization helper used by ordered-v2 datasets.
CREATE OR REPLACE FUNCTION hltv_ml.f_map_prediction_normalize_veto_action(
  p_action_type TEXT,
  p_veto_step_full TEXT DEFAULT NULL
)
RETURNS TEXT
LANGUAGE SQL
IMMUTABLE
AS $$
WITH normalized AS (
  SELECT
    LOWER(TRIM(COALESCE(p_action_type, ''))) AS action_type_l,
    LOWER(TRIM(COALESCE(p_veto_step_full, ''))) AS veto_step_l
)
SELECT
  CASE
    WHEN n.action_type_l IN ('ban', 'banned', 'remove', 'removed')
         OR n.veto_step_l LIKE '% ban %'
         OR n.veto_step_l LIKE 'ban %'
         OR n.veto_step_l LIKE '% banned %'
         OR n.veto_step_l LIKE '% removed %'
      THEN 'ban'
    WHEN n.action_type_l IN ('pick', 'picked')
         OR n.veto_step_l LIKE '% pick %'
         OR n.veto_step_l LIKE 'pick %'
         OR n.veto_step_l LIKE '% picked %'
      THEN 'pick'
    WHEN n.action_type_l IN ('leftover', 'left_over', 'decider', 'remain', 'remaining')
         OR n.veto_step_l LIKE '% decider %'
         OR n.veto_step_l LIKE '% remaining %'
         OR n.veto_step_l LIKE '% left %'
      THEN 'leftover'
    ELSE NULL
  END
FROM normalized n;
$$;

-- 15) Parse inference-time partial veto prefixes into canonical ordered-v2 rows.
CREATE OR REPLACE FUNCTION hltv_ml.f_map_prediction_ordered_v2_parse_prefix_actions(
  p_prefix_actions JSONB,
  p_team_x_hltv_id INTEGER,
  p_team_y_hltv_id INTEGER
)
RETURNS TABLE (
  veto_step_index INTEGER,
  actor_team_hltv_id INTEGER,
  actor_role TEXT,
  actor_action TEXT,
  action_map TEXT
)
LANGUAGE SQL
IMMUTABLE
AS $$
WITH raw AS (
  SELECT
    elem,
    ordinality::integer AS input_order
  FROM JSONB_ARRAY_ELEMENTS(COALESCE(p_prefix_actions, '[]'::jsonb)) WITH ORDINALITY AS j(elem, ordinality)
),
normalized AS (
  SELECT
    r.input_order,
    CASE
      WHEN NULLIF(TRIM(r.elem->>'step_index'), '') ~ '^[0-9]+$' THEN (r.elem->>'step_index')::integer
      ELSE r.input_order
    END AS supplied_step_index,
    CASE
      WHEN NULLIF(TRIM(r.elem->>'actor_team_hltv_id'), '') ~ '^[0-9]+$' THEN (r.elem->>'actor_team_hltv_id')::integer
      ELSE NULL
    END AS actor_team_hltv_id_raw,
    LOWER(TRIM(COALESCE(r.elem->>'actor', ''))) AS actor_role_raw,
    COALESCE(r.elem->>'action', r.elem->>'action_type', r.elem->>'veto_action', '') AS action_text_raw,
    LOWER(TRIM(COALESCE(r.elem->>'map_name', r.elem->>'map', ''))) AS action_map_raw
  FROM raw r
),
ranked AS (
  SELECT
    n.*,
    ROW_NUMBER() OVER (ORDER BY n.supplied_step_index, n.input_order) AS veto_step_index
  FROM normalized n
),
resolved_actor AS (
  SELECT
    rk.veto_step_index,
    COALESCE(
      rk.actor_team_hltv_id_raw,
      CASE
        WHEN rk.actor_role_raw IN ('team_x', 'x') THEN p_team_x_hltv_id
        WHEN rk.actor_role_raw IN ('team_y', 'y') THEN p_team_y_hltv_id
        ELSE NULL
      END
    ) AS actor_team_hltv_id,
    rk.action_text_raw,
    rk.action_map_raw
  FROM ranked rk
)
SELECT
  ra.veto_step_index,
  ra.actor_team_hltv_id,
  CASE
    WHEN ra.actor_team_hltv_id IS NOT DISTINCT FROM p_team_x_hltv_id THEN 'team_x'
    WHEN ra.actor_team_hltv_id IS NOT DISTINCT FROM p_team_y_hltv_id THEN 'team_y'
    ELSE 'unknown'
  END AS actor_role,
  hltv_ml.f_map_prediction_normalize_veto_action(ra.action_text_raw, NULL) AS actor_action,
  NULLIF(ra.action_map_raw, '') AS action_map
FROM resolved_actor ra
ORDER BY ra.veto_step_index;
$$;

-- 14) Historical veto sequence rows for ordered-v2 (full reconstruction source).
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_v2_veto_sequence AS
WITH veto_events AS (
  SELECT
    mb.match_key,
    mb.hltv_match_id,
    mb.match_datetime,
    mb.match_date,
    mb.best_of,
    mb.match_format,
    mb.team1_hltv_id AS team_x_hltv_id,
    mb.team2_hltv_id AS team_y_hltv_id,
    ve.veto_sequence_number AS veto_step_index,
    ve.team_hltv_id AS actor_team_hltv_id,
    CASE
      WHEN ve.team_hltv_id IS NOT DISTINCT FROM mb.team1_hltv_id THEN 'team_x'
      WHEN ve.team_hltv_id IS NOT DISTINCT FROM mb.team2_hltv_id THEN 'team_y'
      ELSE 'unknown'
    END AS actor_role,
    ve.veto_action AS actor_action,
    ve.map_name AS action_map
  FROM hltv_ml.v_map_prediction_team_veto_events ve
  JOIN hltv_ml.v_map_prediction_match_base mb
    ON mb.match_key = ve.match_key
  WHERE mb.best_of IN (1, 3, 5)
),
deduped AS (
  SELECT
    ve.*,
    ROW_NUMBER() OVER (
      PARTITION BY ve.match_key, ve.veto_step_index, ve.actor_team_hltv_id, ve.actor_action, ve.action_map
      ORDER BY ve.actor_team_hltv_id
    ) AS rn
  FROM veto_events ve
)
SELECT
  d.match_key,
  d.hltv_match_id,
  d.match_datetime,
  d.match_date,
  d.best_of,
  d.match_format,
  d.team_x_hltv_id,
  d.team_y_hltv_id,
  d.veto_step_index,
  d.actor_team_hltv_id,
  d.actor_role,
  d.actor_action,
  d.action_map
FROM deduped d
WHERE d.rn = 1;

-- 15) Historical ordered-v2 prefix rows with deterministic map-availability masks.
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_ordered_v2_veto_prefix_steps AS
WITH sequence_events AS (
  SELECT
    s.match_key,
    s.hltv_match_id,
    s.match_datetime,
    s.match_date,
    s.best_of,
    s.match_format,
    s.team_x_hltv_id,
    s.team_y_hltv_id,
    s.veto_step_index,
    s.actor_team_hltv_id,
    s.actor_role,
    s.actor_action,
    s.action_map
  FROM hltv_ml.v_map_prediction_ordered_v2_veto_sequence s
),
prefix_used_maps AS (
  SELECT
    curr.match_key,
    curr.veto_step_index,
    prev.action_map
  FROM sequence_events curr
  JOIN sequence_events prev
    ON prev.match_key = curr.match_key
   AND prev.veto_step_index < curr.veto_step_index
  WHERE prev.actor_action IN ('ban', 'pick', 'leftover')
    AND prev.action_map IS NOT NULL
  GROUP BY curr.match_key, curr.veto_step_index, prev.action_map
),
prefix_state AS (
  SELECT
    curr.*,
    COALESCE(prev.prefix_event_count, 0) AS prefix_event_count,
    COALESCE(prev.prefix_state, '') AS prefix_state
  FROM sequence_events curr
  LEFT JOIN LATERAL (
    SELECT
      COUNT(*)::integer AS prefix_event_count,
      STRING_AGG(
        CONCAT(
          pe.veto_step_index::text,
          ':',
          pe.actor_role,
          ':',
          pe.actor_action,
          ':',
          COALESCE(pe.action_map, '')
        ),
        ' | '
        ORDER BY pe.veto_step_index
      ) AS prefix_state
    FROM sequence_events pe
    WHERE pe.match_key = curr.match_key
      AND pe.veto_step_index < curr.veto_step_index
  ) prev ON TRUE
)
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
  COALESCE(mask.remaining_map_count_before_step, 0) AS remaining_map_count_before_step,
  COALESCE(mask.remaining_map_mask_before_step, '') AS remaining_map_mask_before_step,
  COALESCE(mask.remaining_maps_before_step, ARRAY[]::TEXT[]) AS remaining_maps_before_step
FROM prefix_state ps
LEFT JOIN LATERAL (
  SELECT
    COUNT(*) FILTER (WHERE pum.action_map IS NULL)::integer AS remaining_map_count_before_step,
    STRING_AGG(
      CONCAT(mu.map_name, ':', CASE WHEN pum.action_map IS NULL THEN '1' ELSE '0' END),
      ','
      ORDER BY mu.map_name
    ) AS remaining_map_mask_before_step,
    ARRAY_AGG(mu.map_name ORDER BY mu.map_name) FILTER (WHERE pum.action_map IS NULL) AS remaining_maps_before_step
  FROM hltv_ml.v_map_prediction_map_universe mu
  LEFT JOIN prefix_used_maps pum
    ON pum.match_key = ps.match_key
   AND pum.veto_step_index = ps.veto_step_index
   AND pum.action_map = mu.map_name
) mask ON TRUE;
