-- =============================================================================
-- Stage 02: row count parity
-- =============================================================================

WITH source_counts AS (
  SELECT COUNT(*) AS source_row_count
  FROM hltv_ml.v_player_second_half_kills_training_dataset
),
materialized_counts AS (
  SELECT COUNT(*) AS materialized_row_count
  FROM hltv_ml.player_second_half_kills_training_dataset_materialized
)
SELECT
  'row_count' AS validation_section,
  'eligible_row_count' AS metric_name,
  'all' AS metric_key,
  CAST(source_row_count AS DOUBLE) AS source_value,
  CAST(materialized_row_count AS DOUBLE) AS materialized_value,
  CAST(materialized_row_count - source_row_count AS DOUBLE) AS delta_value,
  CASE WHEN source_row_count = materialized_row_count THEN 'pass' ELSE 'fail' END AS validation_status
FROM source_counts
CROSS JOIN materialized_counts
ORDER BY validation_section, metric_name, metric_key;
