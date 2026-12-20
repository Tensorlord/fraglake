-- =============================================================================
-- Stage 07: sample label total parity
-- =============================================================================

WITH sample_match AS (
  SELECT match_id, map_partition
  FROM hltv_ml.player_second_half_kills_training_dataset_materialized
  ORDER BY match_datetime DESC, match_id DESC, map_partition DESC
  LIMIT 1
),
sample_label_totals AS (
  SELECT
    CONCAT(CAST(sm.match_id AS VARCHAR), '|', CAST(sm.map_partition AS VARCHAR)) AS metric_key,
    CAST((
      SELECT SUM(s.future_kills_r13_plus)
      FROM hltv_ml.v_player_second_half_kills_training_dataset s
      WHERE s.match_id = sm.match_id
        AND s.map_partition = sm.map_partition
    ) AS DOUBLE) AS source_label_total,
    CAST((
      SELECT SUM(m.future_kills_r13_plus)
      FROM hltv_ml.player_second_half_kills_training_dataset_materialized m
      WHERE m.match_id = sm.match_id
        AND m.map_partition = sm.map_partition
    ) AS DOUBLE) AS materialized_label_total
  FROM sample_match sm
)
SELECT
  'label_total_parity' AS validation_section,
  'sample_match_future_kills_total' AS metric_name,
  metric_key,
  source_label_total AS source_value,
  materialized_label_total AS materialized_value,
  materialized_label_total - source_label_total AS delta_value,
  CASE WHEN source_label_total = materialized_label_total THEN 'pass' ELSE 'fail' END AS validation_status
FROM sample_label_totals
ORDER BY validation_section, metric_name, metric_key;
