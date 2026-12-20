-- =============================================================================
-- player_second_half_kills_gold_base_sniper_validation.sql
-- -----------------------------------------------------------------------------
-- Validates that first-half canonical sniper weapon shots from gold weapon usage
-- survive into hltv_ml.v_player_second_half_kills_gold_base.
--
-- Run after creating hltv_ml.v_player_second_half_kills_gold_base.
-- =============================================================================

WITH source_sniper_weapon_usage AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    SUM(
      CASE
        WHEN LOWER(TRIM(weapon)) IN ('awp', 'ssg 08', 'scar-20', 'g3sg1')
          OR LOWER(TRIM(weapon_class_name)) = 'sniper rifle'
        THEN COALESCE(shots_fired, 0)
        ELSE 0
      END
    ) AS source_first_half_sniper_shots
  FROM main.gold.gold_weapon_usage
  WHERE round_num BETWEEN 1 AND 12
  GROUP BY match_id, map_partition, player_steam_id
),
gold_base_with_source AS (
  SELECT
    gb.match_id,
    gb.map_partition,
    gb.player_steam_id,
    COALESCE(src.source_first_half_sniper_shots, 0) AS source_first_half_sniper_shots,
    gb.first_half_sniper_shots,
    gb.first_half_rifle_shots
  FROM hltv_ml.v_player_second_half_kills_gold_base gb
  LEFT JOIN source_sniper_weapon_usage src
    ON src.match_id = gb.match_id
   AND src.map_partition = gb.map_partition
   AND src.player_steam_id = gb.player_steam_id
),
sniper_feature_totals AS (
  SELECT
    SUM(source_first_half_sniper_shots) AS source_sniper_shots,
    SUM(first_half_sniper_shots) AS feature_sniper_shots,
    SUM(CASE WHEN source_first_half_sniper_shots > 0 THEN 1 ELSE 0 END) AS source_sniper_rows,
    SUM(
      CASE
        WHEN source_first_half_sniper_shots > 0
          AND first_half_sniper_shots <= 0
        THEN 1
        ELSE 0
      END
    ) AS missing_sniper_feature_rows,
    SUM(
      CASE
        WHEN source_first_half_sniper_shots > 0
          AND first_half_rifle_shots >= source_first_half_sniper_shots
          AND first_half_sniper_shots <= 0
        THEN 1
        ELSE 0
      END
    ) AS likely_rifle_absorbed_sniper_rows
  FROM gold_base_with_source
)
SELECT
  'sniper_feature' AS validation_section,
  'source_sniper_weapon_shots' AS metric_name,
  'eligible_gold_base_rows' AS metric_key,
  CAST(source_sniper_shots AS DOUBLE) AS source_value,
  CAST(feature_sniper_shots AS DOUBLE) AS feature_value,
  CAST(feature_sniper_shots - source_sniper_shots AS DOUBLE) AS delta_value,
  CASE WHEN source_sniper_shots = feature_sniper_shots THEN 'pass' ELSE 'fail' END AS validation_status
FROM sniper_feature_totals
UNION ALL
SELECT
  'sniper_feature',
  'sniper_rows_with_zero_feature',
  'eligible_gold_base_rows',
  CAST(source_sniper_rows AS DOUBLE),
  CAST(missing_sniper_feature_rows AS DOUBLE),
  CAST(missing_sniper_feature_rows AS DOUBLE),
  CASE
    WHEN source_sniper_rows > 0
      AND missing_sniper_feature_rows = 0
    THEN 'pass'
    ELSE 'fail'
  END
FROM sniper_feature_totals
UNION ALL
SELECT
  'sniper_feature',
  'likely_rifle_absorbed_sniper_rows',
  'eligible_gold_base_rows',
  CAST(0 AS DOUBLE),
  CAST(likely_rifle_absorbed_sniper_rows AS DOUBLE),
  CAST(likely_rifle_absorbed_sniper_rows AS DOUBLE),
  CASE WHEN likely_rifle_absorbed_sniper_rows = 0 THEN 'pass' ELSE 'fail' END
FROM sniper_feature_totals
ORDER BY validation_section, metric_name, metric_key;
