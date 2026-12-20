-- =============================================================================
-- Stage 01: column contract
-- =============================================================================

WITH expected_required_columns(column_name) AS (
  VALUES
    ('match_id'),
    ('map_partition'),
    ('player_steam_id'),
    ('target_name'),
    ('dataset_contract_version'),
    ('match_datetime'),
    ('map_name'),
    ('prediction_cutoff_round'),
    ('active_v1_map_pool_member'),
    ('contact_features_joined'),
    ('rolling_priors_joined'),
    ('future_round_count'),
    ('player_future_round_count'),
    ('contact_history_depth_bucket'),
    ('prior_history_depth_bucket'),
    ('player_recent_prior_match_count'),
    ('team_pace_prior_match_count'),
    ('opponent_defense_prior_match_count'),
    ('future_kills_r13_plus')
),
source_columns AS (
  SELECT
    LOWER(column_name) AS column_name,
    ordinal_position
  FROM main.information_schema.columns
  WHERE table_schema = 'hltv_ml'
    AND table_name = 'v_player_second_half_kills_training_dataset'
),
materialized_columns AS (
  SELECT
    LOWER(column_name) AS column_name,
    ordinal_position
  FROM main.information_schema.columns
  WHERE table_schema = 'hltv_ml'
    AND table_name = 'player_second_half_kills_training_dataset_materialized'
),
missing_required_columns AS (
  SELECT erc.column_name
  FROM expected_required_columns erc
  LEFT JOIN materialized_columns mc
    ON erc.column_name = mc.column_name
  WHERE mc.column_name IS NULL
),
column_order_mismatches AS (
  SELECT
    COALESCE(sc.ordinal_position, mc.ordinal_position) AS ordinal_position,
    sc.column_name AS source_column_name,
    mc.column_name AS materialized_column_name
  FROM source_columns sc
  FULL OUTER JOIN materialized_columns mc
    ON sc.ordinal_position = mc.ordinal_position
  WHERE sc.column_name IS DISTINCT FROM mc.column_name
)
SELECT
  'column_contract' AS validation_section,
  'public_column_count' AS metric_name,
  'all' AS metric_key,
  CAST((SELECT COUNT(*) FROM source_columns) AS DOUBLE) AS source_value,
  CAST((SELECT COUNT(*) FROM materialized_columns) AS DOUBLE) AS materialized_value,
  CAST((SELECT COUNT(*) FROM materialized_columns) - (SELECT COUNT(*) FROM source_columns) AS DOUBLE) AS delta_value,
  CASE
    WHEN (SELECT COUNT(*) FROM source_columns) = (SELECT COUNT(*) FROM materialized_columns) THEN 'pass'
    ELSE 'fail'
  END AS validation_status
UNION ALL
SELECT
  'column_contract',
  'public_column_order_mismatch_count',
  'ordinal_position',
  CAST(0 AS DOUBLE),
  CAST((SELECT COUNT(*) FROM column_order_mismatches) AS DOUBLE),
  CAST((SELECT COUNT(*) FROM column_order_mismatches) AS DOUBLE),
  CASE WHEN (SELECT COUNT(*) FROM column_order_mismatches) = 0 THEN 'pass' ELSE 'fail' END
UNION ALL
SELECT
  'column_contract',
  'missing_required_column_count',
  'required_columns',
  CAST(0 AS DOUBLE),
  CAST((SELECT COUNT(*) FROM missing_required_columns) AS DOUBLE),
  CAST((SELECT COUNT(*) FROM missing_required_columns) AS DOUBLE),
  CASE WHEN (SELECT COUNT(*) FROM missing_required_columns) = 0 THEN 'pass' ELSE 'fail' END
ORDER BY validation_section, metric_name, metric_key;
