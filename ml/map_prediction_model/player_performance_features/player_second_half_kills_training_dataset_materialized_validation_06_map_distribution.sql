-- =============================================================================
-- Stage 06: map distribution parity
-- =============================================================================

WITH source_map_distribution AS (
  SELECT COALESCE(map_name, 'null') AS metric_key, COUNT(*) AS row_count
  FROM hltv_ml.v_player_second_half_kills_training_dataset
  GROUP BY COALESCE(map_name, 'null')
),
materialized_map_distribution AS (
  SELECT COALESCE(map_name, 'null') AS metric_key, COUNT(*) AS row_count
  FROM hltv_ml.player_second_half_kills_training_dataset_materialized
  GROUP BY COALESCE(map_name, 'null')
),
map_distribution_comparison AS (
  SELECT
    COALESCE(smd.metric_key, mmd.metric_key) AS metric_key,
    COALESCE(smd.row_count, 0) AS source_row_count,
    COALESCE(mmd.row_count, 0) AS materialized_row_count
  FROM source_map_distribution smd
  FULL OUTER JOIN materialized_map_distribution mmd
    ON smd.metric_key = mmd.metric_key
)
SELECT
  'map_distribution' AS validation_section,
  'rows_by_map' AS metric_name,
  metric_key,
  CAST(source_row_count AS DOUBLE) AS source_value,
  CAST(materialized_row_count AS DOUBLE) AS materialized_value,
  CAST(materialized_row_count - source_row_count AS DOUBLE) AS delta_value,
  CASE WHEN source_row_count = materialized_row_count THEN 'pass' ELSE 'fail' END AS validation_status
FROM map_distribution_comparison
ORDER BY validation_section, metric_name, metric_key;
