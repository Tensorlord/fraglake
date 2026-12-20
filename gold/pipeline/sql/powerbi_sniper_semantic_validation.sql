-- =============================================================================
-- Power BI Sniper Semantic Validation
-- =============================================================================
-- Purpose:
--   Validate join behavior and performance-safe cardinality for
--   main.gold_powerbi.v_sniper_player_map_features.
-- =============================================================================

CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_semantic_join_integrity AS
WITH base_counts AS (
  SELECT
    COUNT(*) AS base_rows
  FROM main.gold.gold_match_player_summary
),
semantic_counts AS (
  SELECT
    COUNT(*) AS semantic_rows
  FROM main.gold_powerbi.v_sniper_player_map_features
),
duplicate_keys AS (
  SELECT
    COUNT(*) AS duplicate_key_rows
  FROM (
    SELECT
      match_id,
      map_partition,
      player_steam_id,
      COUNT(*) AS key_count
    FROM main.gold_powerbi.v_sniper_player_map_features
    GROUP BY match_id, map_partition, player_steam_id
    HAVING COUNT(*) > 1
  ) d
)
SELECT
  b.base_rows,
  s.semantic_rows,
  d.duplicate_key_rows,
  CASE
    WHEN b.base_rows > 0
    THEN CAST(s.semantic_rows AS DOUBLE) / CAST(b.base_rows AS DOUBLE)
    ELSE 0.0
  END AS row_multiplier,
  CASE
    WHEN d.duplicate_key_rows = 0
      AND (
        CASE
          WHEN b.base_rows > 0
          THEN CAST(s.semantic_rows AS DOUBLE) / CAST(b.base_rows AS DOUBLE)
          ELSE 0.0
        END
      ) <= 1.02
    THEN 'pass'
    ELSE 'fail'
  END AS status
FROM base_counts b
CROSS JOIN semantic_counts s
CROSS JOIN duplicate_keys d;

CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_semantic_feature_coverage AS
SELECT
  COUNT(*) AS total_rows,
  SUM(CASE WHEN has_recent_form_features = 1 THEN 1 ELSE 0 END) AS rows_with_recent_form_features,
  SUM(CASE WHEN has_map_specific_features = 1 THEN 1 ELSE 0 END) AS rows_with_map_specific_features,
  SUM(CASE WHEN has_role_share_features = 1 THEN 1 ELSE 0 END) AS rows_with_role_share_features,
  SUM(CASE WHEN has_team_economy_features = 1 THEN 1 ELSE 0 END) AS rows_with_team_economy_features,
  CASE
    WHEN COUNT(*) > 0
    THEN CAST(SUM(CASE WHEN has_recent_form_features = 1 THEN 1 ELSE 0 END) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE)
    ELSE 0.0
  END AS recent_form_coverage_rate,
  CASE
    WHEN COUNT(*) > 0
    THEN CAST(SUM(CASE WHEN has_map_specific_features = 1 THEN 1 ELSE 0 END) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE)
    ELSE 0.0
  END AS map_specific_coverage_rate,
  CASE
    WHEN COUNT(*) > 0
    THEN CAST(SUM(CASE WHEN has_role_share_features = 1 THEN 1 ELSE 0 END) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE)
    ELSE 0.0
  END AS role_share_coverage_rate,
  CASE
    WHEN COUNT(*) > 0
    THEN CAST(SUM(CASE WHEN has_team_economy_features = 1 THEN 1 ELSE 0 END) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE)
    ELSE 0.0
  END AS team_economy_coverage_rate
FROM main.gold_powerbi.v_sniper_player_map_features;

CREATE OR REPLACE VIEW main.gold_powerbi.v_sniper_semantic_validation_summary AS
SELECT
  'row_multiplier' AS check_name,
  CAST(row_multiplier AS DOUBLE) AS actual_value,
  CAST(1.02 AS DOUBLE) AS threshold_value,
  CASE WHEN row_multiplier <= 1.02 THEN 'pass' ELSE 'fail' END AS status
FROM main.gold_powerbi.v_sniper_semantic_join_integrity

UNION ALL

SELECT
  'duplicate_key_rows' AS check_name,
  CAST(duplicate_key_rows AS DOUBLE) AS actual_value,
  CAST(0.0 AS DOUBLE) AS threshold_value,
  CASE WHEN duplicate_key_rows = 0 THEN 'pass' ELSE 'fail' END AS status
FROM main.gold_powerbi.v_sniper_semantic_join_integrity;
