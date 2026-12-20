-- =============================================================================
-- D1 parity harness: OLD correlated global_priors  vs  NEW as-of
-- running-window global_priors. BIT-IDENTICAL verification, bounded + read-only.
-- -----------------------------------------------------------------------------
-- Proves that the as-of running-window formulation shipped in
--   migrations/20260709_v2_global_priors_asof_running.sql
-- reproduces the exact per-(best_of, candidate_map, as-of t) values of the prior
-- correlated re-aggregation:
--     AVG(team_ban_flag)/AVG(team_pick_flag)/AVG(is_leftover_map)
--     FROM mv_map_prediction_v2_team_map_opportunities
--     WHERE best_of = p_best_of AND match_datetime < t
--     GROUP BY candidate_map          (joined to the active v2 map pool)
--
-- The comparison is deliberately BOUNDED (a small curated set of query
-- timestamps per best_of) so it never runs the unbounded O(n^2) frame that the
-- optimization removes. It covers:
--   * earliest-timestamp / pre-history EMPTY-PRIOR cases (no rows either side),
--   * the equal-`match_datetime`-across-different-matches TIE edge (11 bo3
--     matches share 2026-04-02 17:00:00): rows AT t are EXCLUDED, and the very
--     next timestamp INCLUDES them,
--   * 3 earliest + 3 near-median + 3 latest distinct timestamps per best_of.
--
-- How to run (local Docker Postgres with data):
--   docker exec -i esports-postgres-1 psql -U cs_platform_owner -d cs_platform \
--     < map_prediction_model/tests/d1_global_priors_asof_parity.sql
--
-- PASS iff the final row shows:
--   keys_only_in_new = 0, keys_only_in_old = 0, value_mismatch_rows = 0,
--   max_ban_absdiff = max_pick_absdiff = max_leftover_absdiff = 0.
-- (Verified 2026-07-09 on the live cs_platform mirror: 32 points, 182 rows each side,
--  all zero.)
-- =============================================================================
\pset pager off
WITH pool AS (
  SELECT map_name AS candidate_map
  FROM hltv_ml.v_map_prediction_v2_active_map_pool
),
distinct_dt AS (
  SELECT DISTINCT best_of, match_datetime
  FROM hltv_ml.mv_map_prediction_v2_team_map_opportunities
),
ranked_dt AS (
  SELECT best_of, match_datetime,
    ROW_NUMBER() OVER (PARTITION BY best_of ORDER BY match_datetime ASC)  AS rn_asc,
    ROW_NUMBER() OVER (PARTITION BY best_of ORDER BY match_datetime DESC) AS rn_desc,
    COUNT(*)    OVER (PARTITION BY best_of)                               AS n_dt
  FROM distinct_dt
),
sample_points AS (
  SELECT best_of, match_datetime AS t
  FROM ranked_dt
  WHERE rn_asc <= 3
     OR rn_desc <= 3
     OR rn_asc BETWEEN (n_dt/2) AND (n_dt/2 + 2)
  UNION
  SELECT 3, TIMESTAMP '2026-04-02 17:00:00'                           -- tie ts: EXCLUDE the 22 rows at t
  UNION
  SELECT 3, (SELECT MIN(match_datetime)                              -- next ts: INCLUDE the 22 tie rows
             FROM hltv_ml.mv_map_prediction_v2_team_map_opportunities
             WHERE best_of = 3 AND match_datetime > TIMESTAMP '2026-04-02 17:00:00')
  UNION
  SELECT 3, TIMESTAMP '2026-01-01 00:00:00'                          -- pre-history: empty prior
  UNION
  SELECT 1, TIMESTAMP '2026-01-01 00:00:00'
  UNION
  SELECT 5, TIMESTAMP '2026-01-01 00:00:00'
),
-- OLD (ground truth): verbatim replica of the prior global_priors, parameterized over t.
old_priors AS (
  SELECT sp.best_of, sp.t, hist.candidate_map,
    AVG(hist.team_ban_flag::numeric)   AS g_ban,
    AVG(hist.team_pick_flag::numeric)  AS g_pick,
    AVG(hist.is_leftover_map::numeric) AS g_leftover
  FROM sample_points sp
  JOIN hltv_ml.mv_map_prediction_v2_team_map_opportunities hist
    ON hist.best_of = sp.best_of
   AND hist.match_datetime < sp.t
  JOIN pool g
    ON g.candidate_map = hist.candidate_map
  GROUP BY sp.best_of, sp.t, hist.candidate_map
),
-- NEW: compute-once running window (identical to the shipped MV), then as-of.
per_ts AS (
  SELECT best_of, candidate_map, match_datetime,
    SUM(team_ban_flag::numeric)   AS s_ban,      COUNT(team_ban_flag)   AS c_ban,
    SUM(team_pick_flag::numeric)  AS s_pick,     COUNT(team_pick_flag)  AS c_pick,
    SUM(is_leftover_map::numeric) AS s_leftover, COUNT(is_leftover_map) AS c_leftover
  FROM hltv_ml.mv_map_prediction_v2_team_map_opportunities
  GROUP BY best_of, candidate_map, match_datetime
),
running AS (
  SELECT best_of, candidate_map, match_datetime,
    SUM(s_ban)      OVER w AS cum_s_ban,      SUM(c_ban)      OVER w AS cum_c_ban,
    SUM(s_pick)     OVER w AS cum_s_pick,     SUM(c_pick)     OVER w AS cum_c_pick,
    SUM(s_leftover) OVER w AS cum_s_leftover, SUM(c_leftover) OVER w AS cum_c_leftover
  FROM per_ts
  WINDOW w AS (PARTITION BY best_of, candidate_map ORDER BY match_datetime
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),
new_priors AS (
  SELECT sp.best_of, sp.t, g.candidate_map,
    asof.cum_s_ban      / NULLIF(asof.cum_c_ban, 0)      AS g_ban,
    asof.cum_s_pick     / NULLIF(asof.cum_c_pick, 0)     AS g_pick,
    asof.cum_s_leftover / NULLIF(asof.cum_c_leftover, 0) AS g_leftover
  FROM sample_points sp
  CROSS JOIN pool g
  CROSS JOIN LATERAL (
    SELECT r.cum_s_ban, r.cum_c_ban, r.cum_s_pick, r.cum_c_pick, r.cum_s_leftover, r.cum_c_leftover
    FROM running r
    WHERE r.best_of = sp.best_of
      AND r.candidate_map = g.candidate_map
      AND r.match_datetime < sp.t
    ORDER BY r.match_datetime DESC
    LIMIT 1
  ) asof
),
diff AS (
  SELECT
    (o.best_of IS NULL) AS missing_in_old,
    (n.best_of IS NULL) AS missing_in_new,
    (o.g_ban      IS DISTINCT FROM n.g_ban)      AS ban_diff,
    (o.g_pick     IS DISTINCT FROM n.g_pick)     AS pick_diff,
    (o.g_leftover IS DISTINCT FROM n.g_leftover) AS leftover_diff,
    ABS(COALESCE(o.g_ban,0)      - COALESCE(n.g_ban,0))      AS ban_absdiff,
    ABS(COALESCE(o.g_pick,0)     - COALESCE(n.g_pick,0))     AS pick_absdiff,
    ABS(COALESCE(o.g_leftover,0) - COALESCE(n.g_leftover,0)) AS leftover_absdiff
  FROM old_priors o
  FULL OUTER JOIN new_priors n
    ON  o.best_of = n.best_of AND o.t = n.t AND o.candidate_map = n.candidate_map
)
SELECT
  (SELECT COUNT(*) FROM sample_points)                           AS n_sample_points,
  (SELECT COUNT(*) FROM old_priors)                              AS n_old_rows,
  (SELECT COUNT(*) FROM new_priors)                              AS n_new_rows,
  COUNT(*) FILTER (WHERE missing_in_old)                         AS keys_only_in_new,
  COUNT(*) FILTER (WHERE missing_in_new)                         AS keys_only_in_old,
  COUNT(*) FILTER (WHERE ban_diff OR pick_diff OR leftover_diff) AS value_mismatch_rows,
  MAX(ban_absdiff)      AS max_ban_absdiff,
  MAX(pick_absdiff)     AS max_pick_absdiff,
  MAX(leftover_absdiff) AS max_leftover_absdiff,
  CASE WHEN COUNT(*) FILTER (WHERE missing_in_old OR missing_in_new
                                OR ban_diff OR pick_diff OR leftover_diff) = 0
       THEN 'PASS' ELSE 'FAIL' END AS verdict
FROM diff;
