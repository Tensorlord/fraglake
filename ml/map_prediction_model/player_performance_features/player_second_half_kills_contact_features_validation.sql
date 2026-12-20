-- =============================================================================
-- player_second_half_kills_contact_features_validation.sql
-- -----------------------------------------------------------------------------
-- Bounded validation for the optimized contact-feature path.
--
-- Before replacing the production contact view, preserve the old definition as:
--   hltv_ml.v_player_second_half_kills_contact_features_legacy
--
-- This query compares the legacy and optimized contracts for a recent bounded
-- keyset so review can validate row counts, null/fallback rates, contact
-- history-depth buckets, and overlap-score parity without scanning the full
-- relation twice.
-- =============================================================================

WITH optimized_relation AS (
  SELECT *
  FROM hltv_ml.v_player_second_half_kills_contact_features
),
legacy_relation AS (
  SELECT *
  FROM hltv_ml.v_player_second_half_kills_contact_features_legacy
),
bounded_keys AS (
  SELECT match_id, map_partition, player_steam_id
  FROM optimized_relation
  WHERE match_datetime >= TIMESTAMP '2022-01-01'
  ORDER BY match_datetime DESC, match_id DESC, map_partition DESC, player_steam_id DESC
  LIMIT 5000
),
optimized_sample AS (
  SELECT o.*
  FROM optimized_relation o
  INNER JOIN bounded_keys k
    ON k.match_id = o.match_id
   AND k.map_partition = o.map_partition
   AND k.player_steam_id = o.player_steam_id
),
legacy_sample AS (
  SELECT l.*
  FROM legacy_relation l
  INNER JOIN bounded_keys k
    ON k.match_id = l.match_id
   AND k.map_partition = l.map_partition
   AND k.player_steam_id = l.player_steam_id
),
row_counts AS (
  SELECT
    (SELECT COUNT(*) FROM legacy_sample) AS legacy_value,
    (SELECT COUNT(*) FROM optimized_sample) AS optimized_value
),
null_and_fallback_rates AS (
  SELECT
    'player_contact_prior_event_count_null_rate' AS metric_name,
    CAST(SUM(CASE WHEN player_contact_prior_event_count IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(COUNT(*), 0)
      AS optimized_value,
    CAST((
      SELECT SUM(CASE WHEN player_contact_prior_event_count IS NULL THEN 1 ELSE 0 END)
      FROM legacy_sample
    ) AS DOUBLE) / NULLIF((SELECT COUNT(*) FROM legacy_sample), 0) AS legacy_value
  FROM optimized_sample
  UNION ALL
  SELECT
    'opponent_t_contact_prior_event_count_null_rate',
    CAST(SUM(CASE WHEN opponent_t_contact_prior_event_count IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(COUNT(*), 0),
    CAST((
      SELECT SUM(CASE WHEN opponent_t_contact_prior_event_count IS NULL THEN 1 ELSE 0 END)
      FROM legacy_sample
    ) AS DOUBLE) / NULLIF((SELECT COUNT(*) FROM legacy_sample), 0)
  FROM optimized_sample
  UNION ALL
  SELECT
    'contact_overlap_fallback_used_rate',
    CAST(SUM(contact_overlap_fallback_used) AS DOUBLE) / NULLIF(COUNT(*), 0),
    CAST((SELECT SUM(contact_overlap_fallback_used) FROM legacy_sample) AS DOUBLE)
      / NULLIF((SELECT COUNT(*) FROM legacy_sample), 0)
  FROM optimized_sample
),
optimized_depth_buckets AS (
  SELECT
    CASE
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) = 0 THEN 'none'
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) < 3 THEN 'low'
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) < 10 THEN 'medium'
      ELSE 'high'
    END AS metric_key,
    COUNT(*) AS optimized_value
  FROM optimized_sample
  GROUP BY
    CASE
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) = 0 THEN 'none'
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) < 3 THEN 'low'
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) < 10 THEN 'medium'
      ELSE 'high'
    END
),
legacy_depth_buckets AS (
  SELECT
    CASE
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) = 0 THEN 'none'
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) < 3 THEN 'low'
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) < 10 THEN 'medium'
      ELSE 'high'
    END AS metric_key,
    COUNT(*) AS legacy_value
  FROM legacy_sample
  GROUP BY
    CASE
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) = 0 THEN 'none'
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) < 3 THEN 'low'
      WHEN LEAST(player_contact_prior_match_count, opponent_t_contact_prior_match_count) < 10 THEN 'medium'
      ELSE 'high'
    END
),
overlap_score_deltas AS (
  SELECT
    CONCAT(CAST(o.match_id AS VARCHAR), '|', CAST(o.map_partition AS VARCHAR), '|', CAST(o.player_steam_id AS VARCHAR))
      AS metric_key,
    l.player_opponent_t_place_overlap_score AS legacy_value,
    o.player_opponent_t_place_overlap_score AS optimized_value
  FROM optimized_sample o
  INNER JOIN legacy_sample l
    ON l.match_id = o.match_id
   AND l.map_partition = o.map_partition
   AND l.player_steam_id = o.player_steam_id
  ORDER BY o.match_datetime DESC, o.match_id DESC, o.map_partition DESC, o.player_steam_id DESC
  LIMIT 100
),
source_bombsite_place_counts AS (
  SELECT
    classified_source_places.contact_site,
    COUNT(*) AS source_place_row_count
  FROM (
    SELECT
      CASE
        WHEN REGEXP_LIKE(place_name, '(^|[^a-z0-9])(a site|site a|bombsite a|a bombsite|bombsitea)([^a-z0-9]|$)') THEN 'A'
        WHEN REGEXP_LIKE(place_name, '(^|[^a-z0-9])(b site|site b|bombsite b|b bombsite|bombsiteb)([^a-z0-9]|$)') THEN 'B'
        ELSE NULL
      END AS contact_site
    FROM hltv_ml.player_second_half_kills_contact_history_rollups chr
    INNER JOIN bounded_keys k
      ON k.match_id = chr.match_id
     AND k.map_partition = chr.map_partition
     AND k.player_steam_id = chr.player_steam_id
    WHERE chr.rollup_type = 'place'
      AND chr.place_name IS NOT NULL
  ) classified_source_places
  WHERE classified_source_places.contact_site IS NOT NULL
  GROUP BY classified_source_places.contact_site
),
site_rollup_counts AS (
  SELECT
    contact_site,
    COUNT(*) AS rollup_row_count,
    SUM(player_event_count + opponent_t_event_count) AS rollup_event_count
  FROM hltv_ml.player_second_half_kills_contact_history_rollups
  INNER JOIN bounded_keys k
    ON k.match_id = player_second_half_kills_contact_history_rollups.match_id
   AND k.map_partition = player_second_half_kills_contact_history_rollups.map_partition
   AND k.player_steam_id = player_second_half_kills_contact_history_rollups.player_steam_id
  WHERE rollup_type = 'site'
    AND contact_site IN ('A', 'B')
  GROUP BY contact_site
),
site_rollup_source_coverage AS (
  SELECT
    src.contact_site,
    src.source_place_row_count,
    COALESCE(r.rollup_row_count, 0) AS rollup_row_count,
    COALESCE(r.rollup_event_count, 0.0) AS rollup_event_count
  FROM source_bombsite_place_counts src
  LEFT JOIN site_rollup_counts r
    ON r.contact_site = src.contact_site
)
SELECT
  'row_count' AS validation_section,
  'bounded_contact_row_count' AS metric_name,
  'all' AS metric_key,
  CAST(legacy_value AS DOUBLE) AS legacy_value,
  CAST(optimized_value AS DOUBLE) AS optimized_value,
  CAST(optimized_value - legacy_value AS DOUBLE) AS delta_value,
  CASE WHEN legacy_value = optimized_value THEN 'pass' ELSE 'fail' END AS validation_status
FROM row_counts
UNION ALL
SELECT
  'null_and_fallback_rates',
  metric_name,
  'all',
  legacy_value,
  optimized_value,
  optimized_value - legacy_value,
  CASE WHEN ABS(optimized_value - legacy_value) <= 0.000001 THEN 'pass' ELSE 'fail' END
FROM null_and_fallback_rates
UNION ALL
SELECT
  'contact_history_depth_bucket',
  'bucket_row_count',
  COALESCE(o.metric_key, l.metric_key),
  CAST(COALESCE(l.legacy_value, 0) AS DOUBLE),
  CAST(COALESCE(o.optimized_value, 0) AS DOUBLE),
  CAST(COALESCE(o.optimized_value, 0) - COALESCE(l.legacy_value, 0) AS DOUBLE),
  CASE WHEN COALESCE(l.legacy_value, 0) = COALESCE(o.optimized_value, 0) THEN 'pass' ELSE 'fail' END
FROM optimized_depth_buckets o
FULL OUTER JOIN legacy_depth_buckets l
  ON l.metric_key = o.metric_key
UNION ALL
SELECT
  'overlap_score_sample',
  'player_opponent_t_place_overlap_score',
  metric_key,
  legacy_value,
  optimized_value,
  optimized_value - legacy_value,
  CASE WHEN ABS(optimized_value - legacy_value) <= 0.000001 THEN 'pass' ELSE 'fail' END
FROM overlap_score_deltas
UNION ALL
SELECT
  'site_rollup_source_coverage',
  'site_rollup_rows_when_source_bombsites_exist',
  contact_site,
  CAST(source_place_row_count AS DOUBLE),
  CAST(rollup_row_count AS DOUBLE),
  CAST(rollup_row_count AS DOUBLE) - CAST(source_place_row_count AS DOUBLE),
  CASE
    WHEN source_place_row_count > 0 AND rollup_row_count = 0 THEN 'fail'
    ELSE 'pass'
  END
FROM site_rollup_source_coverage
ORDER BY validation_section, metric_name, metric_key;
