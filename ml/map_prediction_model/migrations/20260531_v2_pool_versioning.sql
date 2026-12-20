-- =============================================================================
-- Neon migration: v2 active map pool versioning + out-of-pool assertion gate
-- -----------------------------------------------------------------------------
-- Scope:
--   1) Creates hltv_ml.map_pool_version_history to record pool versions with
--      effective date ranges.  Seeded with the initial 7-map pool that has
--      been active since 2024-01-01 (conservative lower bound covering all
--      current in-window training data).
--   2) Creates hltv_ml.f_v2_active_map_pool_as_of(match_date DATE) to resolve
--      the pool valid as-of a given match date.
--   3) Replaces hltv_ml.v_map_prediction_v2_active_map_pool so it reads from
--      the version history table (current date) instead of a static VALUES
--      list.  All existing consumers are backward-compatible — the view still
--      returns a single TEXT column called map_name.
--   4) Adds hltv_ml.v_map_prediction_v2_out_of_pool_assertion: an assertion
--      view whose non-empty result means a trainable match contains a picked
--      map not in the as-of pool.  Run as part of pre-training DQ checks.
--   5) Adds hltv_ml.v_map_prediction_v2_pool_row_count_check: asserts that
--      every (match_key, team_role) pair in v2_team_map_opportunities has
--      exactly pool_size rows (== 7 for the current pool).
--
-- Design choice: versioned table (not as-of resolution via external config).
-- Rationale: the pool changes rarely but corruptly when it does.  A date-ranged
-- history table is additive — operators INSERT one row on pool rotation and the
-- as-of function auto-resolves historical rows correctly with no code change.
-- A follow-up task should populate pool entries for
-- historical rotations prior to 2024-01-01 once source data confirms them.
--
-- Prerequisites:
--   - hltv_ml schema exists
--   - 01_feature_helpers.sql views exist
--   - apply after 20260417_* migrations
-- =============================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS hltv_ml;

-- ---------------------------------------------------------------------------
-- 1) Pool version history table
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS hltv_ml.map_pool_version_history (
    version_tag    TEXT        NOT NULL,
    effective_from DATE        NOT NULL,
    -- effective_to is NULL for the currently-active pool version
    effective_to   DATE,
    map_names      TEXT[]      NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    notes          TEXT,

    CONSTRAINT map_pool_version_history_pkey PRIMARY KEY (version_tag),
    CONSTRAINT map_pool_version_history_dates_ck
        CHECK (effective_to IS NULL OR effective_to > effective_from)
);

-- Seed: the 7-map pool active as of 2024-01-01.
-- effective_to = NULL means still current.
-- If a previous rotation predates 2024-01-01 and matters for historical
-- training data, INSERT an additional row with appropriate effective_from/to.
INSERT INTO hltv_ml.map_pool_version_history
    (version_tag, effective_from, effective_to, map_names, notes)
VALUES (
    'pool_2024_01',
    '2024-01-01',
    NULL,
    ARRAY['ancient', 'anubis', 'dust', 'inferno', 'mirage', 'nuke', 'overpass'],
    'Initial versioned entry covering 2024-01+ data window; '
    'maps: ancient/anubis/dust/inferno/mirage/nuke/overpass.'
)
ON CONFLICT (version_tag) DO NOTHING;

-- ---------------------------------------------------------------------------
-- 1b) Overlap guard on map_pool_version_history
-- ---------------------------------------------------------------------------
-- Prevent two version rows from covering the same calendar date, which would
-- cause the as-of resolver to pick an arbitrary winner and return a mixed /
-- truncated pool.  Preferred: an EXCLUDE constraint using btree_gist on
-- daterange(effective_from, COALESCE(effective_to,'infinity'), '[)').
-- This requires the btree_gist extension.
CREATE EXTENSION IF NOT EXISTS btree_gist;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'map_pool_version_history_no_overlap'
          AND conrelid = 'hltv_ml.map_pool_version_history'::regclass
    ) THEN
        ALTER TABLE hltv_ml.map_pool_version_history
            ADD CONSTRAINT map_pool_version_history_no_overlap
            EXCLUDE USING GIST (
                daterange(effective_from, COALESCE(effective_to, 'infinity'::date), '[)') WITH &&
            );
    END IF;
END $$;

-- ---------------------------------------------------------------------------
-- 2) As-of resolver function
-- ---------------------------------------------------------------------------
-- Returns the map names valid for a specific match_date.
-- Overlap guard (above) prevents two versions from covering the same date, so
-- the ORDER BY / LIMIT 1 is a deterministic tie-break only for edge cases
-- during data migration.
-- Returns no rows for dates before any version entry (no pool known).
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

-- ---------------------------------------------------------------------------
-- 3) Replace v_map_prediction_v2_active_map_pool
--    Old: static VALUES list
--    New: reads from the history table for CURRENT_DATE (inference use)
--    Backward-compatible: still returns single column map_name TEXT
-- ---------------------------------------------------------------------------
-- NOTE: This view is intentionally *current-date* scoped for inference-time
-- consumers (scoring functions).  Training-time queries that need the as-of
-- pool for historical matches should call f_v2_active_map_pool_as_of(match_date)
-- directly.  The out-of-pool assertion view (below) does this correctly.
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

-- ---------------------------------------------------------------------------
-- 4) Out-of-pool assertion view
--    Non-empty result = training data corruption DETECTED.
--    Every row returned is a picked map in a trainable match that is NOT in the
--    pool that was active on the match's date.  This surfaces silently-dropped
--    rows before they reach the model.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_out_of_pool_assertion AS
WITH trainable_picks AS (
    -- Picks (action_type = 'pick') from all trainable veto matches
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
    'OUT_OF_POOL_PICK' AS assertion_type,
    'Trainable match contains a picked map that is not in the as-of active pool. '
    'This would silently drop rows from training via inner joins. '
    'ACTION REQUIRED: either update map_pool_version_history or exclude this match.'
        AS assertion_message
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

-- ---------------------------------------------------------------------------
-- 5) Per-(match,team) row count invariant check view
--    Each (match_key, team_role) must have exactly pool_size rows in
--    v_map_prediction_v2_team_map_opportunities (one row per candidate_map).
--    Non-empty result = invariant violated.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW hltv_ml.v_map_prediction_v2_pool_row_count_check AS
WITH expected_pool_size AS (
    -- Count the number of maps in the current active pool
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
    ac.row_count AS actual_rows,
    eps.pool_size AS expected_rows,
    'ROW_COUNT_MISMATCH' AS assertion_type,
    format(
        'Expected %s rows (pool_size) for (match_key=%s, team_role=%s) but got %s. '
        'This indicates a pool-definition/data mismatch.',
        eps.pool_size,
        ac.match_key,
        ac.team_role,
        ac.row_count
    ) AS assertion_message
FROM actual_counts ac
CROSS JOIN expected_pool_size eps
WHERE ac.row_count <> eps.pool_size;

-- ---------------------------------------------------------------------------
-- 6) Grants
--    The active-pool view is owned by cs_platform_owner and Postgres views execute
--    with the OWNER's privileges on underlying objects.  The new pool-version
--    table/function must therefore be readable/executable by the model roles,
--    or the pool view (and every scoring function that reads it) fails with
--    "permission denied" for inference (map_model_infer_ro) and training.
-- ---------------------------------------------------------------------------
GRANT SELECT ON hltv_ml.map_pool_version_history TO cs_platform_owner, map_model_infer_ro;
GRANT EXECUTE ON FUNCTION hltv_ml.f_v2_active_map_pool_as_of(date) TO cs_platform_owner, map_model_infer_ro;

COMMIT;
