-- Data-quality profile for hltv_ml.v_player_second_half_kills_training_dataset.
-- Reports row count, duplicate grain count, label distribution, null rates,
-- active-map distribution, economy readiness, feature coverage, and a sample
-- label-total comparison against main.gold.gold_player_round_stats.

WITH dataset AS (
  SELECT *
  FROM hltv_ml.v_player_second_half_kills_training_dataset
  WHERE match_datetime >= TIMESTAMP '2022-01-01'
),
sample_match AS (
  SELECT match_id, map_partition
  FROM dataset
  ORDER BY match_datetime DESC, match_id DESC, map_partition DESC
  LIMIT 1
),
duplicate_grains AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    COUNT(*) AS grain_row_count
  FROM dataset
  GROUP BY match_id, map_partition, player_steam_id
  HAVING COUNT(*) > 1
),
row_profile AS (
  SELECT
    'row_count' AS profile_section,
    'eligible_row_count' AS metric_name,
    'all' AS metric_key,
    CAST(COUNT(*) AS DOUBLE) AS metric_value
  FROM dataset

  UNION ALL

  SELECT
    'row_count' AS profile_section,
    'duplicate_final_grain_count' AS metric_name,
    'match_id_map_partition_player_steam_id' AS metric_key,
    CAST(COUNT(*) AS DOUBLE) AS metric_value
  FROM duplicate_grains

  UNION ALL

  SELECT
    'row_count' AS profile_section,
    'distinct_final_grain_count' AS metric_name,
    'match_id_map_partition_player_steam_id' AS metric_key,
    CAST(COUNT(DISTINCT CONCAT(
      CAST(match_id AS VARCHAR), '|',
      CAST(map_partition AS VARCHAR), '|',
      CAST(player_steam_id AS VARCHAR)
    )) AS DOUBLE) AS metric_value
  FROM dataset
),
label_distribution AS (
  SELECT
    'label_distribution' AS profile_section,
    'future_kills_r13_plus_rows' AS metric_name,
    CASE
      WHEN future_kills_r13_plus >= 10 THEN '10_plus'
      ELSE CAST(future_kills_r13_plus AS VARCHAR)
    END AS metric_key,
    CAST(COUNT(*) AS DOUBLE) AS metric_value
  FROM dataset
  GROUP BY
    CASE
      WHEN future_kills_r13_plus >= 10 THEN '10_plus'
      ELSE CAST(future_kills_r13_plus AS VARCHAR)
    END
),
label_totals AS (
  SELECT
    'label_distribution' AS profile_section,
    'dataset_sample_match_future_kills_total' AS metric_name,
    CONCAT(CAST(d.match_id AS VARCHAR), '|', CAST(d.map_partition AS VARCHAR)) AS metric_key,
    CAST(SUM(d.future_kills_r13_plus) AS DOUBLE) AS metric_value
  FROM dataset d
  INNER JOIN sample_match sm
    ON d.match_id = sm.match_id
   AND d.map_partition = sm.map_partition
  GROUP BY d.match_id, d.map_partition

  UNION ALL

  SELECT
    'label_distribution' AS profile_section,
    'direct_gold_sample_match_future_kills_total' AS metric_name,
    CONCAT(CAST(prs.match_id AS VARCHAR), '|', CAST(prs.map_partition AS VARCHAR)) AS metric_key,
    CAST(SUM(COALESCE(prs.kills, 0)) AS DOUBLE) AS metric_value
  FROM main.gold.gold_player_round_stats prs
  INNER JOIN sample_match sm
    ON prs.match_id = sm.match_id
   AND prs.map_partition = sm.map_partition
  WHERE prs.round_num >= 13
  GROUP BY prs.match_id, prs.map_partition
),
null_rates AS (
  SELECT 'null_rates' AS profile_section, 'required_column_null_rate' AS metric_name, 'match_datetime' AS metric_key,
    CAST(SUM(CASE WHEN match_datetime IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0) AS metric_value
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'map_name',
    CAST(SUM(CASE WHEN map_name IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'future_kills_r13_plus',
    CAST(SUM(CASE WHEN future_kills_r13_plus IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'halftime_ct_score',
    CAST(SUM(CASE WHEN halftime_ct_score IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'halftime_t_score',
    CAST(SUM(CASE WHEN halftime_t_score IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'first_half_player_rounds',
    CAST(SUM(CASE WHEN first_half_player_rounds IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'first_half_kills',
    CAST(SUM(CASE WHEN first_half_kills IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'player_contact_prior_match_count',
    CAST(SUM(CASE WHEN player_contact_prior_match_count IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'contact_overlap_fallback_used',
    CAST(SUM(CASE WHEN contact_overlap_fallback_used IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'rolling_priors_joined',
    CAST(SUM(CASE WHEN rolling_priors_joined IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'required_column_null_rate', 'prior_history_depth_bucket',
    CAST(SUM(CASE WHEN prior_history_depth_bucket IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'prior_feature_null_rate', 'player_recent_kills_per_round_prior_3',
    CAST(SUM(CASE WHEN player_recent_kills_per_round_prior_3 IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'prior_feature_null_rate', 'player_map_side_kills_per_round_prior',
    CAST(SUM(CASE WHEN player_map_side_kills_per_round_prior IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'prior_feature_null_rate', 'player_team_kill_share_prior_10',
    CAST(SUM(CASE WHEN player_team_kill_share_prior_10 IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'prior_feature_null_rate', 'team_kills_per_round_prior_10',
    CAST(SUM(CASE WHEN team_kills_per_round_prior_10 IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'null_rates', 'prior_feature_null_rate', 'opponent_deaths_allowed_per_round_prior_10',
    CAST(SUM(CASE WHEN opponent_deaths_allowed_per_round_prior_10 IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'economy_readiness', 'final_dataset_null_rate', 'first_half_avg_start_money',
    CAST(SUM(CASE WHEN first_half_avg_start_money IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'economy_readiness', 'final_dataset_null_rate', 'first_half_avg_start_equipment_value',
    CAST(SUM(CASE WHEN first_half_avg_start_equipment_value IS NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'economy_readiness', 'source_round_null_rate', 'start_money',
    CAST(SUM(first_half_start_money_null_rounds) AS DOUBLE) / NULLIF(CAST(SUM(first_half_economy_source_rounds) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'economy_readiness', 'source_round_null_rate', 'start_equipment_value',
    CAST(SUM(first_half_start_equipment_value_null_rounds) AS DOUBLE) / NULLIF(CAST(SUM(first_half_economy_source_rounds) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'economy_readiness', 'complete_row_rate', 'money_equipment',
    CAST(SUM(first_half_money_equipment_complete) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'economy_readiness', 'complete_row_rate', 'buy_type',
    CAST(SUM(first_half_buy_type_complete) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'economy_readiness', 'economy_complete_apr_may_plus_row_rate', 'match_datetime_gte_2026_04_01',
    CAST(SUM(CASE WHEN match_datetime >= TIMESTAMP '2026-04-01' THEN first_half_money_equipment_complete ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN match_datetime >= TIMESTAMP '2026-04-01' THEN 1 ELSE 0 END) AS DOUBLE), 0.0)
  FROM dataset
),
map_distribution AS (
  SELECT
    'map_distribution' AS profile_section,
    'rows_by_map' AS metric_name,
    map_name AS metric_key,
    CAST(COUNT(*) AS DOUBLE) AS metric_value
  FROM dataset
  GROUP BY map_name

  UNION ALL

  SELECT
    'map_distribution' AS profile_section,
    'inactive_or_train_rows' AS metric_name,
    'active_v1_map_pool_member_not_1' AS metric_key,
    CAST(SUM(CASE WHEN active_v1_map_pool_member <> 1 OR map_name = 'train' THEN 1 ELSE 0 END) AS DOUBLE) AS metric_value
  FROM dataset
),
feature_coverage AS (
  SELECT
    'feature_coverage' AS profile_section,
    'non_null_rate' AS metric_name,
    'first_half_damage_dealt' AS metric_key,
    CAST(SUM(CASE WHEN first_half_damage_dealt IS NOT NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0) AS metric_value
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'non_null_rate', 'player_opponent_t_place_overlap_score',
    CAST(SUM(CASE WHEN player_opponent_t_place_overlap_score IS NOT NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'history_available_rate', 'player_contact_history',
    CAST(SUM(CASE WHEN player_contact_history_missing = 0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'history_available_rate', 'opponent_t_contact_history',
    CAST(SUM(CASE WHEN opponent_t_contact_history_missing = 0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'history_available_rate', 'player_recent_prior_history',
    CAST(SUM(CASE WHEN player_recent_history_missing = 0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'history_available_rate', 'player_map_side_prior_history',
    CAST(SUM(CASE WHEN player_map_side_history_missing = 0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'history_available_rate', 'player_team_share_prior_history',
    CAST(SUM(CASE WHEN player_team_share_history_missing = 0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'history_available_rate', 'team_pace_prior_history',
    CAST(SUM(CASE WHEN team_pace_history_missing = 0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'history_available_rate', 'opponent_defense_prior_history',
    CAST(SUM(CASE WHEN opponent_defense_history_missing = 0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'fallback_used_rate', 'contact_overlap_fallback_used',
    CAST(SUM(contact_overlap_fallback_used) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'non_zero_rate', 'opponent_t_a_site_contact_share',
    CAST(SUM(CASE WHEN opponent_t_a_site_contact_share <> 0.0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'non_zero_rate', 'opponent_t_b_site_contact_share',
    CAST(SUM(CASE WHEN opponent_t_b_site_contact_share <> 0.0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'non_zero_rate', 'opponent_t_a_site_attack_share',
    CAST(SUM(CASE WHEN opponent_t_a_site_attack_share <> 0.0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_coverage', 'non_zero_rate', 'opponent_t_b_site_attack_share',
    CAST(SUM(CASE WHEN opponent_t_b_site_attack_share <> 0.0 THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0)
  FROM dataset

  UNION ALL

  SELECT 'feature_distribution', 'distinct_value_count', 'opponent_t_a_site_contact_share',
    CAST(COUNT(DISTINCT opponent_t_a_site_contact_share) AS DOUBLE)
  FROM dataset

  UNION ALL

  SELECT 'feature_distribution', 'distinct_value_count', 'opponent_t_b_site_contact_share',
    CAST(COUNT(DISTINCT opponent_t_b_site_contact_share) AS DOUBLE)
  FROM dataset

  UNION ALL

  SELECT 'feature_distribution', 'distinct_value_count', 'opponent_t_a_site_attack_share',
    CAST(COUNT(DISTINCT opponent_t_a_site_attack_share) AS DOUBLE)
  FROM dataset

  UNION ALL

  SELECT 'feature_distribution', 'distinct_value_count', 'opponent_t_b_site_attack_share',
    CAST(COUNT(DISTINCT opponent_t_b_site_attack_share) AS DOUBLE)
  FROM dataset

  UNION ALL

  SELECT 'feature_distribution', 'prior_history_depth_bucket_rows', prior_history_depth_bucket,
    CAST(COUNT(*) AS DOUBLE)
  FROM dataset
  GROUP BY prior_history_depth_bucket

  UNION ALL

  SELECT 'feature_distribution', 'prior_history_match_count_mean', 'prior_history_min_match_count',
    AVG(CAST(prior_history_min_match_count AS DOUBLE))
  FROM dataset
)
SELECT profile_section, metric_name, metric_key, metric_value
FROM row_profile
UNION ALL
SELECT profile_section, metric_name, metric_key, metric_value
FROM label_distribution
UNION ALL
SELECT profile_section, metric_name, metric_key, metric_value
FROM label_totals
UNION ALL
SELECT profile_section, metric_name, metric_key, metric_value
FROM null_rates
UNION ALL
SELECT profile_section, metric_name, metric_key, metric_value
FROM map_distribution
UNION ALL
SELECT profile_section, metric_name, metric_key, metric_value
FROM feature_coverage
ORDER BY profile_section, metric_name, metric_key;
