-- =============================================================================
-- 00_source_data_profile.sql
-- -----------------------------------------------------------------------------
-- Run these checks first to validate source quality and vocabulary before
-- training map prediction models.
-- =============================================================================

-- 1) Core coverage checks.
SELECT
  COUNT(*) AS total_matches,
  COUNT(*) FILTER (WHERE team1_hltv_id IS NOT NULL AND team2_hltv_id IS NOT NULL) AS matches_with_teams,
  COUNT(*) FILTER (WHERE COALESCE(array_length(maps_played, 1), 0) > 0) AS matches_with_maps_played,
  COUNT(*) FILTER (
    WHERE COALESCE(array_length(maps_played, 1), 0) > 0
      AND maps_played[1] IS NOT NULL
  ) AS matches_with_map1
FROM hltv_metadata_bronze.dim_matches;

-- 2) Distribution by series format.
SELECT
  best_of,
  match_format,
  COUNT(*) AS matches
FROM hltv_metadata_bronze.dim_matches
GROUP BY best_of, match_format
ORDER BY best_of NULLS LAST, match_format NULLS LAST;

-- 3) Veto action vocabulary seen in raw data.
SELECT
  LOWER(COALESCE(action_type, '')) AS action_type_l,
  COUNT(*) AS rows
FROM hltv_metadata_bronze.fact_match_veto_process
GROUP BY LOWER(COALESCE(action_type, ''))
ORDER BY rows DESC;

-- 4) Common raw veto step strings (for parser rule tuning).
SELECT
  LOWER(COALESCE(veto_step_full, '')) AS veto_step_l,
  COUNT(*) AS rows
FROM hltv_metadata_bronze.fact_match_veto_process
GROUP BY LOWER(COALESCE(veto_step_full, ''))
ORDER BY rows DESC
LIMIT 200;

-- 5) Map universe from veto rows and played maps.
WITH map_names AS (
  SELECT LOWER(TRIM(v.map_name)) AS map_name
  FROM hltv_metadata_bronze.fact_match_veto_process v
  WHERE v.map_name IS NOT NULL

  UNION ALL

  SELECT LOWER(TRIM(mp.map_name)) AS map_name
  FROM hltv_metadata_bronze.dim_matches m
  CROSS JOIN LATERAL UNNEST(m.maps_played) AS mp(map_name)
  WHERE mp.map_name IS NOT NULL
)
SELECT
  map_name,
  COUNT(*) AS occurrences
FROM map_names
GROUP BY map_name
ORDER BY occurrences DESC, map_name;

-- 6) Veto sequence depth sanity.
SELECT
  m.best_of,
  COUNT(DISTINCT v.match_key) AS matches_with_veto,
  AVG(seq.max_seq::numeric) AS avg_max_veto_seq,
  PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY seq.max_seq) AS p50_max_veto_seq,
  PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY seq.max_seq) AS p90_max_veto_seq
FROM (
  SELECT match_key, MAX(veto_sequence_number) AS max_seq
  FROM hltv_metadata_bronze.fact_match_veto_process
  GROUP BY match_key
) seq
JOIN hltv_metadata_bronze.fact_match_veto_process v
  ON v.match_key = seq.match_key
JOIN hltv_metadata_bronze.dim_matches m
  ON m.match_key = v.match_key
GROUP BY m.best_of
ORDER BY m.best_of;

-- 7) Freshness probe (UTC) for training-source recency checks.
SELECT
  MAX(match_datetime) AS latest_match_datetime_utc,
  EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - MAX(match_datetime))) / 3600.0 AS staleness_hours
FROM hltv_metadata_bronze.dim_matches
WHERE match_datetime IS NOT NULL;

-- 8) Veto-action vocabulary profile grouped for gate thresholds.
SELECT
  LOWER(TRIM(COALESCE(action_type, ''))) AS action_type_l,
  COUNT(*) AS rows,
  ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 4) AS pct_rows
FROM hltv_metadata_bronze.fact_match_veto_process
GROUP BY LOWER(TRIM(COALESCE(action_type, '')))
ORDER BY rows DESC, action_type_l;
