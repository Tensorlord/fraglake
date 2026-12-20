-- =============================================================================
-- Stage 03: duplicate final grain
-- =============================================================================

WITH source_duplicate_grains AS (
  SELECT match_id, map_partition, player_steam_id, COUNT(*) AS grain_row_count
  FROM hltv_ml.v_player_second_half_kills_training_dataset
  GROUP BY match_id, map_partition, player_steam_id
  HAVING COUNT(*) > 1
),
materialized_duplicate_grains AS (
  SELECT match_id, map_partition, player_steam_id, COUNT(*) AS grain_row_count
  FROM hltv_ml.player_second_half_kills_training_dataset_materialized
  GROUP BY match_id, map_partition, player_steam_id
  HAVING COUNT(*) > 1
),
source_unstable_map_future_rounds AS (
  SELECT match_id, map_partition
  FROM hltv_ml.v_player_second_half_kills_training_dataset
  GROUP BY match_id, map_partition
  HAVING MIN(future_round_count) <> MAX(future_round_count)
),
materialized_unstable_map_future_rounds AS (
  SELECT match_id, map_partition
  FROM hltv_ml.player_second_half_kills_training_dataset_materialized
  GROUP BY match_id, map_partition
  HAVING MIN(future_round_count) <> MAX(future_round_count)
)
SELECT
  'final_grain' AS validation_section,
  'duplicate_final_grain_count' AS metric_name,
  'source_view' AS metric_key,
  CAST(0 AS DOUBLE) AS source_value,
  CAST((SELECT COUNT(*) FROM source_duplicate_grains) AS DOUBLE) AS materialized_value,
  CAST((SELECT COUNT(*) FROM source_duplicate_grains) AS DOUBLE) AS delta_value,
  CASE WHEN (SELECT COUNT(*) FROM source_duplicate_grains) = 0 THEN 'pass' ELSE 'fail' END AS validation_status
UNION ALL
SELECT
  'final_grain',
  'duplicate_final_grain_count',
  'materialized_relation',
  CAST(0 AS DOUBLE),
  CAST((SELECT COUNT(*) FROM materialized_duplicate_grains) AS DOUBLE),
  CAST((SELECT COUNT(*) FROM materialized_duplicate_grains) AS DOUBLE),
  CASE WHEN (SELECT COUNT(*) FROM materialized_duplicate_grains) = 0 THEN 'pass' ELSE 'fail' END
UNION ALL
SELECT
  'map_future_round_contract',
  'unstable_map_future_round_count',
  'source_view',
  CAST(0 AS DOUBLE),
  CAST((SELECT COUNT(*) FROM source_unstable_map_future_rounds) AS DOUBLE),
  CAST((SELECT COUNT(*) FROM source_unstable_map_future_rounds) AS DOUBLE),
  CASE WHEN (SELECT COUNT(*) FROM source_unstable_map_future_rounds) = 0 THEN 'pass' ELSE 'fail' END
UNION ALL
SELECT
  'map_future_round_contract',
  'unstable_map_future_round_count',
  'materialized_relation',
  CAST(0 AS DOUBLE),
  CAST((SELECT COUNT(*) FROM materialized_unstable_map_future_rounds) AS DOUBLE),
  CAST((SELECT COUNT(*) FROM materialized_unstable_map_future_rounds) AS DOUBLE),
  CASE WHEN (SELECT COUNT(*) FROM materialized_unstable_map_future_rounds) = 0 THEN 'pass' ELSE 'fail' END
ORDER BY validation_section, metric_name, metric_key;
