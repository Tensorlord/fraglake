-- =============================================================================
-- Stage 04: required nulls and quality filters
-- =============================================================================

WITH materialized_quality AS (
  SELECT
    COUNT(*) AS total_rows,
    SUM(CASE WHEN match_id IS NULL THEN 1 ELSE 0 END) AS match_id_nulls,
    SUM(CASE WHEN map_partition IS NULL THEN 1 ELSE 0 END) AS map_partition_nulls,
    SUM(CASE WHEN player_steam_id IS NULL THEN 1 ELSE 0 END) AS player_steam_id_nulls,
    SUM(CASE WHEN target_name IS NULL THEN 1 ELSE 0 END) AS target_name_nulls,
    SUM(CASE WHEN dataset_contract_version IS NULL THEN 1 ELSE 0 END) AS dataset_contract_version_nulls,
    SUM(CASE WHEN match_datetime IS NULL THEN 1 ELSE 0 END) AS match_datetime_nulls,
    SUM(CASE WHEN map_name IS NULL THEN 1 ELSE 0 END) AS map_name_nulls,
    SUM(CASE WHEN prediction_cutoff_round IS NULL THEN 1 ELSE 0 END) AS prediction_cutoff_round_nulls,
    SUM(CASE WHEN active_v1_map_pool_member IS NULL THEN 1 ELSE 0 END) AS active_v1_map_pool_member_nulls,
    SUM(CASE WHEN contact_features_joined IS NULL THEN 1 ELSE 0 END) AS contact_features_joined_nulls,
    SUM(CASE WHEN rolling_priors_joined IS NULL THEN 1 ELSE 0 END) AS rolling_priors_joined_nulls,
    SUM(CASE WHEN future_round_count IS NULL THEN 1 ELSE 0 END) AS future_round_count_nulls,
    SUM(CASE WHEN player_future_round_count IS NULL THEN 1 ELSE 0 END) AS player_future_round_count_nulls,
    SUM(CASE WHEN contact_history_depth_bucket IS NULL THEN 1 ELSE 0 END) AS contact_history_depth_bucket_nulls,
    SUM(CASE WHEN prior_history_depth_bucket IS NULL THEN 1 ELSE 0 END) AS prior_history_depth_bucket_nulls,
    SUM(CASE WHEN future_kills_r13_plus IS NULL THEN 1 ELSE 0 END) AS future_kills_r13_plus_nulls,
    SUM(CASE WHEN map_name = 'train' THEN 1 ELSE 0 END) AS train_rows,
    SUM(CASE WHEN active_v1_map_pool_member <> 1 THEN 1 ELSE 0 END) AS inactive_map_rows,
    SUM(CASE WHEN prediction_cutoff_round <> 12 THEN 1 ELSE 0 END) AS non_cutoff_round_rows,
    SUM(CASE WHEN first_half_player_rounds <> 12 THEN 1 ELSE 0 END) AS incomplete_first_half_rows,
    SUM(CASE WHEN future_round_count <= 0 THEN 1 ELSE 0 END) AS no_future_round_rows,
    SUM(CASE WHEN player_future_round_count <= 0 THEN 1 ELSE 0 END) AS no_player_future_round_rows,
    SUM(CASE WHEN halftime_ct_score + halftime_t_score <> 12 THEN 1 ELSE 0 END) AS non_halftime_score_rows,
    SUM(CASE WHEN target_name <> 'player_second_half_kills_v1' THEN 1 ELSE 0 END) AS wrong_target_rows,
    SUM(CASE WHEN future_kills_r13_plus IS NULL THEN 1 ELSE 0 END) AS label_null_rows,
    SUM(CASE WHEN opponent_t_a_site_contact_share <> 0.0 THEN 1 ELSE 0 END) AS a_site_contact_nonzero_rows,
    SUM(CASE WHEN opponent_t_b_site_contact_share <> 0.0 THEN 1 ELSE 0 END) AS b_site_contact_nonzero_rows,
    SUM(CASE WHEN opponent_t_a_site_attack_share <> 0.0 THEN 1 ELSE 0 END) AS a_site_attack_nonzero_rows,
    SUM(CASE WHEN opponent_t_b_site_attack_share <> 0.0 THEN 1 ELSE 0 END) AS b_site_attack_nonzero_rows,
    SUM(CASE WHEN player_recent_prior_match_count > 0 THEN 1 ELSE 0 END) AS player_recent_prior_history_rows,
    SUM(CASE WHEN player_map_side_prior_match_count > 0 THEN 1 ELSE 0 END) AS player_map_side_prior_history_rows,
    SUM(CASE WHEN player_team_share_prior_match_count > 0 THEN 1 ELSE 0 END) AS player_team_share_prior_history_rows,
    SUM(CASE WHEN team_pace_prior_match_count > 0 THEN 1 ELSE 0 END) AS team_pace_prior_history_rows,
    SUM(CASE WHEN opponent_defense_prior_match_count > 0 THEN 1 ELSE 0 END) AS opponent_defense_prior_history_rows,
    COUNT(DISTINCT opponent_t_a_site_contact_share) AS a_site_contact_distinct_values,
    COUNT(DISTINCT opponent_t_b_site_contact_share) AS b_site_contact_distinct_values,
    COUNT(DISTINCT opponent_t_a_site_attack_share) AS a_site_attack_distinct_values,
    COUNT(DISTINCT opponent_t_b_site_attack_share) AS b_site_attack_distinct_values,
    SUM(first_half_economy_source_rounds) AS economy_source_round_count,
    SUM(first_half_start_money_observed_rounds) AS start_money_observed_round_count,
    SUM(first_half_start_money_null_rounds) AS start_money_null_round_count,
    SUM(first_half_start_equipment_value_observed_rounds) AS start_equipment_value_observed_round_count,
    SUM(first_half_start_equipment_value_null_rounds) AS start_equipment_value_null_round_count,
    SUM(CASE WHEN first_half_avg_start_money IS NULL THEN 1 ELSE 0 END) AS avg_start_money_null_rows,
    SUM(CASE WHEN first_half_avg_start_equipment_value IS NULL THEN 1 ELSE 0 END) AS avg_start_equipment_value_null_rows,
    SUM(first_half_money_equipment_complete) AS money_equipment_complete_rows,
    SUM(first_half_buy_type_complete) AS buy_type_complete_rows,
    SUM(CASE WHEN match_datetime >= TIMESTAMP '2026-04-01' THEN 1 ELSE 0 END) AS apr_may_plus_rows,
    SUM(CASE WHEN match_datetime >= TIMESTAMP '2026-04-01' THEN first_half_money_equipment_complete ELSE 0 END) AS apr_may_plus_money_equipment_complete_rows,
    COUNT(DISTINCT player_recent_kills_per_round_prior_10) AS player_recent_kpr_prior_distinct_values,
    COUNT(DISTINCT player_team_kill_share_prior_10) AS player_team_share_prior_distinct_values,
    COUNT(DISTINCT team_kills_per_round_prior_10) AS team_pace_prior_distinct_values,
    COUNT(DISTINCT opponent_deaths_allowed_per_round_prior_10) AS opponent_defense_prior_distinct_values
  FROM hltv_ml.player_second_half_kills_training_dataset_materialized
)
SELECT
  metric.validation_section,
  metric.metric_name,
  metric.metric_key,
  CAST(0 AS DOUBLE) AS source_value,
  CAST(metric.metric_value AS DOUBLE) AS materialized_value,
  CAST(metric.metric_value AS DOUBLE) AS delta_value,
  CASE WHEN metric.metric_value = 0 THEN 'pass' ELSE 'fail' END AS validation_status
FROM materialized_quality mq
CROSS JOIN UNNEST(
  ARRAY[
    ROW('required_columns', 'required_column_null_count', 'match_id', mq.match_id_nulls),
    ROW('required_columns', 'required_column_null_count', 'map_partition', mq.map_partition_nulls),
    ROW('required_columns', 'required_column_null_count', 'player_steam_id', mq.player_steam_id_nulls),
    ROW('required_columns', 'required_column_null_count', 'target_name', mq.target_name_nulls),
    ROW('required_columns', 'required_column_null_count', 'dataset_contract_version', mq.dataset_contract_version_nulls),
    ROW('required_columns', 'required_column_null_count', 'match_datetime', mq.match_datetime_nulls),
    ROW('required_columns', 'required_column_null_count', 'map_name', mq.map_name_nulls),
    ROW('required_columns', 'required_column_null_count', 'prediction_cutoff_round', mq.prediction_cutoff_round_nulls),
    ROW('required_columns', 'required_column_null_count', 'active_v1_map_pool_member', mq.active_v1_map_pool_member_nulls),
    ROW('required_columns', 'required_column_null_count', 'contact_features_joined', mq.contact_features_joined_nulls),
    ROW('required_columns', 'required_column_null_count', 'rolling_priors_joined', mq.rolling_priors_joined_nulls),
    ROW('required_columns', 'required_column_null_count', 'future_round_count', mq.future_round_count_nulls),
    ROW('required_columns', 'required_column_null_count', 'player_future_round_count', mq.player_future_round_count_nulls),
    ROW('required_columns', 'required_column_null_count', 'contact_history_depth_bucket', mq.contact_history_depth_bucket_nulls),
    ROW('required_columns', 'required_column_null_count', 'prior_history_depth_bucket', mq.prior_history_depth_bucket_nulls),
    ROW('required_columns', 'required_column_null_count', 'future_kills_r13_plus', mq.future_kills_r13_plus_nulls),
    ROW('quality_filters', 'train_rows', 'materialized_relation', mq.train_rows),
    ROW('quality_filters', 'inactive_map_rows', 'materialized_relation', mq.inactive_map_rows),
    ROW('quality_filters', 'non_cutoff_round_rows', 'materialized_relation', mq.non_cutoff_round_rows),
    ROW('quality_filters', 'incomplete_first_half_rows', 'materialized_relation', mq.incomplete_first_half_rows),
    ROW('quality_filters', 'no_future_round_rows', 'materialized_relation', mq.no_future_round_rows),
    ROW('quality_filters', 'no_player_future_round_rows', 'materialized_relation', mq.no_player_future_round_rows),
    ROW('quality_filters', 'non_halftime_score_rows', 'materialized_relation', mq.non_halftime_score_rows),
    ROW('quality_filters', 'wrong_target_rows', 'materialized_relation', mq.wrong_target_rows),
    ROW('quality_filters', 'label_null_rows', 'materialized_relation', mq.label_null_rows)
  ]
) AS metric(validation_section, metric_name, metric_key, metric_value)
UNION ALL
SELECT
  'feature_health',
  metric.metric_name,
  metric.metric_key,
  CAST(metric.minimum_passing_value AS DOUBLE) AS source_value,
  CAST(metric.metric_value AS DOUBLE) AS materialized_value,
  CAST(metric.metric_value - metric.minimum_passing_value AS DOUBLE) AS delta_value,
  CASE WHEN metric.metric_value >= metric.minimum_passing_value THEN 'pass' ELSE 'fail' END AS validation_status
FROM materialized_quality mq
CROSS JOIN UNNEST(
  ARRAY[
    ROW('non_zero_row_count', 'opponent_t_a_site_contact_share', 1, mq.a_site_contact_nonzero_rows),
    ROW('non_zero_row_count', 'opponent_t_b_site_contact_share', 1, mq.b_site_contact_nonzero_rows),
    ROW('non_zero_row_count', 'opponent_t_a_site_attack_share', 1, mq.a_site_attack_nonzero_rows),
    ROW('non_zero_row_count', 'opponent_t_b_site_attack_share', 1, mq.b_site_attack_nonzero_rows),
    ROW('distinct_value_count', 'opponent_t_a_site_contact_share', 2, mq.a_site_contact_distinct_values),
    ROW('distinct_value_count', 'opponent_t_b_site_contact_share', 2, mq.b_site_contact_distinct_values),
    ROW('distinct_value_count', 'opponent_t_a_site_attack_share', 2, mq.a_site_attack_distinct_values),
    ROW('distinct_value_count', 'opponent_t_b_site_attack_share', 2, mq.b_site_attack_distinct_values),
    ROW('history_available_row_count', 'player_recent_prior_history', 1, mq.player_recent_prior_history_rows),
    ROW('history_available_row_count', 'player_map_side_prior_history', 1, mq.player_map_side_prior_history_rows),
    ROW('history_available_row_count', 'player_team_share_prior_history', 1, mq.player_team_share_prior_history_rows),
    ROW('history_available_row_count', 'team_pace_prior_history', 1, mq.team_pace_prior_history_rows),
    ROW('history_available_row_count', 'opponent_defense_prior_history', 1, mq.opponent_defense_prior_history_rows),
    ROW('distinct_value_count', 'player_recent_kills_per_round_prior_10', 2, mq.player_recent_kpr_prior_distinct_values),
    ROW('distinct_value_count', 'player_team_kill_share_prior_10', 2, mq.player_team_share_prior_distinct_values),
    ROW('distinct_value_count', 'team_kills_per_round_prior_10', 2, mq.team_pace_prior_distinct_values),
    ROW('distinct_value_count', 'opponent_deaths_allowed_per_round_prior_10', 2, mq.opponent_defense_prior_distinct_values)
  ]
) AS metric(metric_name, metric_key, minimum_passing_value, metric_value)
UNION ALL
SELECT
  'economy_readiness',
  metric.metric_name,
  metric.metric_key,
  CAST(metric.denominator AS DOUBLE) AS source_value,
  CAST(metric.metric_value AS DOUBLE) AS materialized_value,
  CAST(metric.metric_value AS DOUBLE) AS delta_value,
  metric.validation_status
FROM materialized_quality mq
CROSS JOIN UNNEST(
  ARRAY[
    ROW('source_round_count', 'first_half_economy_source_rounds', mq.total_rows * 12, mq.economy_source_round_count, 'info'),
    ROW('source_round_observed_count', 'start_money', mq.economy_source_round_count, mq.start_money_observed_round_count, 'info'),
    ROW('source_round_null_count', 'start_money', mq.economy_source_round_count, mq.start_money_null_round_count, 'info'),
    ROW('source_round_observed_count', 'start_equipment_value', mq.economy_source_round_count, mq.start_equipment_value_observed_round_count, 'info'),
    ROW('source_round_null_count', 'start_equipment_value', mq.economy_source_round_count, mq.start_equipment_value_null_round_count, 'info'),
    ROW('final_dataset_null_row_count', 'first_half_avg_start_money', mq.total_rows, mq.avg_start_money_null_rows, 'info'),
    ROW('final_dataset_null_row_count', 'first_half_avg_start_equipment_value', mq.total_rows, mq.avg_start_equipment_value_null_rows, 'info'),
    ROW('complete_row_count', 'money_equipment', mq.total_rows, mq.money_equipment_complete_rows, 'info'),
    ROW('complete_row_count', 'buy_type', mq.total_rows, mq.buy_type_complete_rows, 'info'),
    ROW(
      'economy_complete_apr_may_plus_row_count',
      'match_datetime_gte_2026_04_01',
      mq.apr_may_plus_rows,
      mq.apr_may_plus_money_equipment_complete_rows,
      CASE
        WHEN mq.apr_may_plus_rows > 0
         AND mq.apr_may_plus_money_equipment_complete_rows = mq.apr_may_plus_rows THEN 'ready_to_evaluate_candidate'
        ELSE 'not_ready'
      END
    )
  ]
) AS metric(metric_name, metric_key, denominator, metric_value, validation_status)
ORDER BY validation_section, metric_name, metric_key;
