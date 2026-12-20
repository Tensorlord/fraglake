-- =============================================================================
-- Economy readiness validation for player_second_half_kills_v1.
--
-- This query reports source and final-dataset coverage for start_money and
-- start_equipment_value without treating expected historical gaps as failures.
-- v2_economy may only be evaluated on economy-complete Apr-May+ windows against
-- the accepted v1_no_economy baseline.
-- =============================================================================

WITH source_first_half_rounds AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    round_num,
    match_datetime,
    start_money,
    start_equipment_value
  FROM main.gold.gold_player_round_stats
  WHERE round_num BETWEEN 1 AND 12
    AND match_datetime >= TIMESTAMP '2022-01-01'
),
source_coverage AS (
  SELECT
    COUNT(*) AS source_round_count,
    SUM(CASE WHEN start_money IS NOT NULL THEN 1 ELSE 0 END) AS start_money_observed_round_count,
    SUM(CASE WHEN start_money IS NULL THEN 1 ELSE 0 END) AS start_money_null_round_count,
    SUM(CASE WHEN start_equipment_value IS NOT NULL THEN 1 ELSE 0 END) AS start_equipment_value_observed_round_count,
    SUM(CASE WHEN start_equipment_value IS NULL THEN 1 ELSE 0 END) AS start_equipment_value_null_round_count
  FROM source_first_half_rounds
),
dataset AS (
  SELECT *
  FROM hltv_ml.v_player_second_half_kills_training_dataset
  WHERE match_datetime >= TIMESTAMP '2022-01-01'
),
dataset_coverage AS (
  SELECT
    COUNT(*) AS final_row_count,
    SUM(first_half_economy_source_rounds) AS final_source_round_count,
    SUM(first_half_start_money_observed_rounds) AS final_start_money_observed_round_count,
    SUM(first_half_start_money_null_rounds) AS final_start_money_null_round_count,
    SUM(first_half_start_equipment_value_observed_rounds) AS final_start_equipment_value_observed_round_count,
    SUM(first_half_start_equipment_value_null_rounds) AS final_start_equipment_value_null_round_count,
    SUM(CASE WHEN first_half_avg_start_money IS NULL THEN 1 ELSE 0 END) AS final_avg_start_money_null_row_count,
    SUM(CASE WHEN first_half_avg_start_equipment_value IS NULL THEN 1 ELSE 0 END) AS final_avg_start_equipment_value_null_row_count,
    SUM(first_half_money_equipment_complete) AS final_money_equipment_complete_row_count,
    SUM(CASE WHEN match_datetime >= TIMESTAMP '2026-04-01' THEN 1 ELSE 0 END) AS apr_may_plus_row_count,
    SUM(CASE WHEN match_datetime >= TIMESTAMP '2026-04-01' THEN first_half_money_equipment_complete ELSE 0 END) AS apr_may_plus_money_equipment_complete_row_count
  FROM dataset
)
SELECT
  metric.validation_section,
  metric.metric_name,
  metric.metric_key,
  CAST(metric.metric_value AS DOUBLE) AS metric_value,
  metric.validation_status
FROM source_coverage sc
CROSS JOIN dataset_coverage dc
CROSS JOIN UNNEST(
  ARRAY[
    ROW('source_round_coverage', 'round_count', 'first_half_source_rows', sc.source_round_count, 'info'),
    ROW('source_round_coverage', 'observed_round_count', 'start_money', sc.start_money_observed_round_count, 'info'),
    ROW('source_round_coverage', 'null_round_count', 'start_money', sc.start_money_null_round_count, 'info'),
    ROW('source_round_coverage', 'observed_round_count', 'start_equipment_value', sc.start_equipment_value_observed_round_count, 'info'),
    ROW('source_round_coverage', 'null_round_count', 'start_equipment_value', sc.start_equipment_value_null_round_count, 'info'),
    ROW('final_dataset_coverage', 'row_count', 'training_dataset_rows', dc.final_row_count, 'info'),
    ROW('final_dataset_coverage', 'source_round_count', 'first_half_economy_source_rounds', dc.final_source_round_count, 'info'),
    ROW('final_dataset_coverage', 'observed_round_count', 'start_money', dc.final_start_money_observed_round_count, 'info'),
    ROW('final_dataset_coverage', 'null_round_count', 'start_money', dc.final_start_money_null_round_count, 'info'),
    ROW('final_dataset_coverage', 'observed_round_count', 'start_equipment_value', dc.final_start_equipment_value_observed_round_count, 'info'),
    ROW('final_dataset_coverage', 'null_round_count', 'start_equipment_value', dc.final_start_equipment_value_null_round_count, 'info'),
    ROW('final_dataset_coverage', 'null_row_count', 'first_half_avg_start_money', dc.final_avg_start_money_null_row_count, 'info'),
    ROW('final_dataset_coverage', 'null_row_count', 'first_half_avg_start_equipment_value', dc.final_avg_start_equipment_value_null_row_count, 'info'),
    ROW('readiness_gate', 'complete_row_count', 'money_equipment', dc.final_money_equipment_complete_row_count, 'info'),
    ROW('readiness_gate', 'apr_may_plus_row_count', 'match_datetime_gte_2026_04_01', dc.apr_may_plus_row_count, 'info'),
    ROW(
      'readiness_gate',
      'economy_complete_apr_may_plus_row_count',
      'match_datetime_gte_2026_04_01',
      dc.apr_may_plus_money_equipment_complete_row_count,
      CASE
        WHEN dc.apr_may_plus_row_count > 0
         AND dc.apr_may_plus_money_equipment_complete_row_count = dc.apr_may_plus_row_count THEN 'ready_to_evaluate_candidate'
        ELSE 'not_ready'
      END
    )
  ]
) AS metric(validation_section, metric_name, metric_key, metric_value, validation_status)
ORDER BY validation_section, metric_name, metric_key;
