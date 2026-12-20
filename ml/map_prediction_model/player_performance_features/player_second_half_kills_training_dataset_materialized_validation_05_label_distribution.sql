-- =============================================================================
-- Stage 05: label distribution parity
-- =============================================================================

WITH source_label_distribution AS (
  SELECT
    CASE
      WHEN future_kills_r13_plus IS NULL THEN 'null'
      WHEN future_kills_r13_plus >= 10 THEN '10_plus'
      ELSE CAST(future_kills_r13_plus AS VARCHAR)
    END AS metric_key,
    COUNT(*) AS row_count
  FROM hltv_ml.v_player_second_half_kills_training_dataset
  GROUP BY
    CASE
      WHEN future_kills_r13_plus IS NULL THEN 'null'
      WHEN future_kills_r13_plus >= 10 THEN '10_plus'
      ELSE CAST(future_kills_r13_plus AS VARCHAR)
    END
),
materialized_label_distribution AS (
  SELECT
    CASE
      WHEN future_kills_r13_plus IS NULL THEN 'null'
      WHEN future_kills_r13_plus >= 10 THEN '10_plus'
      ELSE CAST(future_kills_r13_plus AS VARCHAR)
    END AS metric_key,
    COUNT(*) AS row_count
  FROM hltv_ml.player_second_half_kills_training_dataset_materialized
  GROUP BY
    CASE
      WHEN future_kills_r13_plus IS NULL THEN 'null'
      WHEN future_kills_r13_plus >= 10 THEN '10_plus'
      ELSE CAST(future_kills_r13_plus AS VARCHAR)
    END
),
label_distribution_comparison AS (
  SELECT
    COALESCE(sld.metric_key, mld.metric_key) AS metric_key,
    COALESCE(sld.row_count, 0) AS source_row_count,
    COALESCE(mld.row_count, 0) AS materialized_row_count
  FROM source_label_distribution sld
  FULL OUTER JOIN materialized_label_distribution mld
    ON sld.metric_key = mld.metric_key
)
SELECT
  'label_distribution' AS validation_section,
  'future_kills_r13_plus_rows' AS metric_name,
  metric_key,
  CAST(source_row_count AS DOUBLE) AS source_value,
  CAST(materialized_row_count AS DOUBLE) AS materialized_value,
  CAST(materialized_row_count - source_row_count AS DOUBLE) AS delta_value,
  CASE WHEN source_row_count = materialized_row_count THEN 'pass' ELSE 'fail' END AS validation_status
FROM label_distribution_comparison
ORDER BY validation_section, metric_name, metric_key;
