-- =============================================================================
-- sniper_feature_parity_validation
-- -----------------------------------------------------------------------------
-- Purpose:
--   Reproducible parity checks between legacy sniper views in main.silver and
--   governed sniper views in main.gold_ml for migration validation.
--
-- Output views:
--   - main.gold_ml.v_sniper_schema_parity_checks
--   - main.gold_ml.v_sniper_metric_parity_checks
--   - main.gold_ml.v_sniper_parity_validation_summary
--
-- Validation window:
--   Update the dates in the `params` CTE before each validation cycle.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS main.gold_ml;

CREATE OR REPLACE VIEW main.gold_ml.v_sniper_schema_parity_checks AS
WITH expected_views AS (
  SELECT 'gold_sniper_awp_acquired_in_or_after_freeze' AS view_name UNION ALL
  SELECT 'gold_sniper_had_awp_round_start' UNION ALL
  SELECT 'gold_sniper_map_specific_form_prev_maps' UNION ALL
  SELECT 'gold_sniper_recent_form_l5_maps' UNION ALL
  SELECT 'gold_sniper_role_share_prev_maps' UNION ALL
  SELECT 'gold_sniper_team_economy_prev_maps'
),
legacy_tables AS (
  SELECT LOWER(table_name) AS view_name
  FROM main.information_schema.tables
  WHERE LOWER(table_schema) = 'silver'
),
governed_tables AS (
  SELECT LOWER(table_name) AS view_name
  FROM main.information_schema.tables
  WHERE LOWER(table_schema) = 'gold_ml'
),
legacy_columns AS (
  SELECT
    LOWER(table_name) AS view_name,
    LOWER(column_name) AS column_name,
    LOWER(data_type) AS data_type
  FROM main.information_schema.columns
  WHERE LOWER(table_schema) = 'silver'
    AND LOWER(table_name) LIKE 'gold_sniper_%'
),
governed_columns AS (
  SELECT
    LOWER(table_name) AS view_name,
    LOWER(column_name) AS column_name,
    LOWER(data_type) AS data_type
  FROM main.information_schema.columns
  WHERE LOWER(table_schema) = 'gold_ml'
    AND LOWER(table_name) LIKE 'gold_sniper_%'
),
table_presence_checks AS (
  SELECT
    ev.view_name,
    'missing_legacy_table' AS check_name,
    CAST(CASE WHEN lt.view_name IS NULL THEN 1 ELSE 0 END AS BIGINT) AS metric_value,
    'Expected legacy sniper object missing in main.silver.' AS details
  FROM expected_views ev
  LEFT JOIN legacy_tables lt
    ON ev.view_name = lt.view_name

  UNION ALL

  SELECT
    ev.view_name,
    'missing_governed_table' AS check_name,
    CAST(CASE WHEN gt.view_name IS NULL THEN 1 ELSE 0 END AS BIGINT) AS metric_value,
    'Expected governed sniper object missing in main.gold_ml.' AS details
  FROM expected_views ev
  LEFT JOIN governed_tables gt
    ON ev.view_name = gt.view_name
),
column_mismatch_checks AS (
  SELECT
    COALESCE(lc.view_name, gc.view_name) AS view_name,
    'schema_mismatch_columns' AS check_name,
    CAST(COUNT(*) AS BIGINT) AS metric_value,
    'Column missing or type mismatch across legacy and governed sniper objects.' AS details
  FROM legacy_columns lc
  FULL OUTER JOIN governed_columns gc
    ON lc.view_name = gc.view_name
   AND lc.column_name = gc.column_name
  WHERE lc.column_name IS NULL
     OR gc.column_name IS NULL
     OR lc.data_type <> gc.data_type
  GROUP BY COALESCE(lc.view_name, gc.view_name)
)
SELECT
  checks.view_name,
  checks.check_name,
  checks.metric_value,
  CASE WHEN checks.metric_value = 0 THEN 'pass' ELSE 'fail' END AS status,
  checks.details
FROM (
  SELECT * FROM table_presence_checks
  UNION ALL
  SELECT * FROM column_mismatch_checks
) checks
;

CREATE OR REPLACE VIEW main.gold_ml.v_sniper_metric_parity_checks AS
WITH params AS (
  SELECT
    DATE '2026-02-01' AS validation_start_date,
    DATE '2026-02-29' AS validation_end_date
),
recent_legacy AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    CAST(recent_awp_kills_per_opportunity_prev_maps AS DOUBLE) AS recent_awp_kills_per_opportunity_prev_maps,
    CAST(awp_kills_prev_maps AS DOUBLE) AS awp_kills_prev_maps,
    CAST(awp_opportunity_rounds_prev_maps AS DOUBLE) AS awp_opportunity_rounds_prev_maps
  FROM main.silver.gold_sniper_recent_form_l5_maps
  WHERE match_date BETWEEN (SELECT validation_start_date FROM params) AND (SELECT validation_end_date FROM params)
),
recent_governed AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    CAST(recent_awp_kills_per_opportunity_prev_maps AS DOUBLE) AS recent_awp_kills_per_opportunity_prev_maps,
    CAST(awp_kills_prev_maps AS DOUBLE) AS awp_kills_prev_maps,
    CAST(awp_opportunity_rounds_prev_maps AS DOUBLE) AS awp_opportunity_rounds_prev_maps
  FROM main.gold_ml.gold_sniper_recent_form_l5_maps
  WHERE match_date BETWEEN (SELECT validation_start_date FROM params) AND (SELECT validation_end_date FROM params)
),
recent_counts AS (
  SELECT
    CAST((SELECT COUNT(*) FROM recent_legacy) AS BIGINT) AS legacy_row_count,
    CAST((SELECT COUNT(*) FROM recent_governed) AS BIGINT) AS governed_row_count
),
recent_joined AS (
  SELECT
    CASE WHEN l.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_legacy,
    CASE WHEN g.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_governed,
    CASE
      WHEN l.match_id IS NULL OR g.match_id IS NULL THEN NULL
      ELSE GREATEST(
        ABS(COALESCE(l.recent_awp_kills_per_opportunity_prev_maps, 0.0) - COALESCE(g.recent_awp_kills_per_opportunity_prev_maps, 0.0)),
        ABS(COALESCE(l.awp_kills_prev_maps, 0.0) - COALESCE(g.awp_kills_prev_maps, 0.0)),
        ABS(COALESCE(l.awp_opportunity_rounds_prev_maps, 0.0) - COALESCE(g.awp_opportunity_rounds_prev_maps, 0.0))
      )
    END AS max_abs_delta
  FROM recent_legacy l
  FULL OUTER JOIN recent_governed g
    ON l.match_id = g.match_id
   AND l.map_partition = g.map_partition
   AND l.player_steam_id = g.player_steam_id
),
recent_metrics AS (
  SELECT
    SUM(CASE WHEN missing_in_legacy = 1 THEN 1 ELSE 0 END) AS missing_in_legacy,
    SUM(CASE WHEN missing_in_governed = 1 THEN 1 ELSE 0 END) AS missing_in_governed,
    MAX(COALESCE(max_abs_delta, 0.0)) AS max_abs_delta
  FROM recent_joined
),
map_legacy AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    CAST(global_awp_kpo_prev_maps AS DOUBLE) AS global_awp_kpo_prev_maps,
    CAST(player_awp_kpo_same_map_prev_maps AS DOUBLE) AS player_awp_kpo_same_map_prev_maps,
    CAST(effective_map_specific_awp_kpo_prev_maps AS DOUBLE) AS effective_map_specific_awp_kpo_prev_maps
  FROM main.silver.gold_sniper_map_specific_form_prev_maps
  WHERE match_date BETWEEN (SELECT validation_start_date FROM params) AND (SELECT validation_end_date FROM params)
),
map_governed AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    CAST(global_awp_kpo_prev_maps AS DOUBLE) AS global_awp_kpo_prev_maps,
    CAST(player_awp_kpo_same_map_prev_maps AS DOUBLE) AS player_awp_kpo_same_map_prev_maps,
    CAST(effective_map_specific_awp_kpo_prev_maps AS DOUBLE) AS effective_map_specific_awp_kpo_prev_maps
  FROM main.gold_ml.gold_sniper_map_specific_form_prev_maps
  WHERE match_date BETWEEN (SELECT validation_start_date FROM params) AND (SELECT validation_end_date FROM params)
),
map_counts AS (
  SELECT
    CAST((SELECT COUNT(*) FROM map_legacy) AS BIGINT) AS legacy_row_count,
    CAST((SELECT COUNT(*) FROM map_governed) AS BIGINT) AS governed_row_count
),
map_joined AS (
  SELECT
    CASE WHEN l.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_legacy,
    CASE WHEN g.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_governed,
    CASE
      WHEN l.match_id IS NULL OR g.match_id IS NULL THEN NULL
      ELSE GREATEST(
        ABS(COALESCE(l.global_awp_kpo_prev_maps, 0.0) - COALESCE(g.global_awp_kpo_prev_maps, 0.0)),
        ABS(COALESCE(l.player_awp_kpo_same_map_prev_maps, 0.0) - COALESCE(g.player_awp_kpo_same_map_prev_maps, 0.0)),
        ABS(COALESCE(l.effective_map_specific_awp_kpo_prev_maps, 0.0) - COALESCE(g.effective_map_specific_awp_kpo_prev_maps, 0.0))
      )
    END AS max_abs_delta
  FROM map_legacy l
  FULL OUTER JOIN map_governed g
    ON l.match_id = g.match_id
   AND l.map_partition = g.map_partition
   AND l.player_steam_id = g.player_steam_id
),
map_metrics AS (
  SELECT
    SUM(CASE WHEN missing_in_legacy = 1 THEN 1 ELSE 0 END) AS missing_in_legacy,
    SUM(CASE WHEN missing_in_governed = 1 THEN 1 ELSE 0 END) AS missing_in_governed,
    MAX(COALESCE(max_abs_delta, 0.0)) AS max_abs_delta
  FROM map_joined
),
economy_legacy AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    CAST(avg_equipment_delta_prev_maps AS DOUBLE) AS avg_equipment_delta_prev_maps,
    CAST(own_full_buy_rate_prev_maps AS DOUBLE) AS own_full_buy_rate_prev_maps,
    CAST(enemy_full_buy_rate_prev_maps AS DOUBLE) AS enemy_full_buy_rate_prev_maps,
    CAST(econ_advantage_rate_prev_maps AS DOUBLE) AS econ_advantage_rate_prev_maps
  FROM main.silver.gold_sniper_team_economy_prev_maps
  WHERE match_date BETWEEN (SELECT validation_start_date FROM params) AND (SELECT validation_end_date FROM params)
),
economy_governed AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    CAST(avg_equipment_delta_prev_maps AS DOUBLE) AS avg_equipment_delta_prev_maps,
    CAST(own_full_buy_rate_prev_maps AS DOUBLE) AS own_full_buy_rate_prev_maps,
    CAST(enemy_full_buy_rate_prev_maps AS DOUBLE) AS enemy_full_buy_rate_prev_maps,
    CAST(econ_advantage_rate_prev_maps AS DOUBLE) AS econ_advantage_rate_prev_maps
  FROM main.gold_ml.gold_sniper_team_economy_prev_maps
  WHERE match_date BETWEEN (SELECT validation_start_date FROM params) AND (SELECT validation_end_date FROM params)
),
economy_counts AS (
  SELECT
    CAST((SELECT COUNT(*) FROM economy_legacy) AS BIGINT) AS legacy_row_count,
    CAST((SELECT COUNT(*) FROM economy_governed) AS BIGINT) AS governed_row_count
),
economy_joined AS (
  SELECT
    CASE WHEN l.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_legacy,
    CASE WHEN g.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_governed,
    CASE
      WHEN l.match_id IS NULL OR g.match_id IS NULL THEN NULL
      ELSE GREATEST(
        ABS(COALESCE(l.avg_equipment_delta_prev_maps, 0.0) - COALESCE(g.avg_equipment_delta_prev_maps, 0.0)),
        ABS(COALESCE(l.own_full_buy_rate_prev_maps, 0.0) - COALESCE(g.own_full_buy_rate_prev_maps, 0.0)),
        ABS(COALESCE(l.enemy_full_buy_rate_prev_maps, 0.0) - COALESCE(g.enemy_full_buy_rate_prev_maps, 0.0)),
        ABS(COALESCE(l.econ_advantage_rate_prev_maps, 0.0) - COALESCE(g.econ_advantage_rate_prev_maps, 0.0))
      )
    END AS max_abs_delta
  FROM economy_legacy l
  FULL OUTER JOIN economy_governed g
    ON l.match_id = g.match_id
   AND l.map_partition = g.map_partition
   AND l.player_steam_id = g.player_steam_id
),
economy_metrics AS (
  SELECT
    SUM(CASE WHEN missing_in_legacy = 1 THEN 1 ELSE 0 END) AS missing_in_legacy,
    SUM(CASE WHEN missing_in_governed = 1 THEN 1 ELSE 0 END) AS missing_in_governed,
    MAX(COALESCE(max_abs_delta, 0.0)) AS max_abs_delta
  FROM economy_joined
),
role_legacy AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    CAST(player_awp_opportunity_share_prev_maps AS DOUBLE) AS player_awp_opportunity_share_prev_maps,
    CAST(player_awp_kill_share_prev_maps AS DOUBLE) AS player_awp_kill_share_prev_maps
  FROM main.silver.gold_sniper_role_share_prev_maps
  WHERE match_date BETWEEN (SELECT validation_start_date FROM params) AND (SELECT validation_end_date FROM params)
),
role_governed AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    CAST(player_awp_opportunity_share_prev_maps AS DOUBLE) AS player_awp_opportunity_share_prev_maps,
    CAST(player_awp_kill_share_prev_maps AS DOUBLE) AS player_awp_kill_share_prev_maps
  FROM main.gold_ml.gold_sniper_role_share_prev_maps
  WHERE match_date BETWEEN (SELECT validation_start_date FROM params) AND (SELECT validation_end_date FROM params)
),
role_counts AS (
  SELECT
    CAST((SELECT COUNT(*) FROM role_legacy) AS BIGINT) AS legacy_row_count,
    CAST((SELECT COUNT(*) FROM role_governed) AS BIGINT) AS governed_row_count
),
role_joined AS (
  SELECT
    CASE WHEN l.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_legacy,
    CASE WHEN g.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_governed,
    CASE
      WHEN l.match_id IS NULL OR g.match_id IS NULL THEN NULL
      ELSE GREATEST(
        ABS(COALESCE(l.player_awp_opportunity_share_prev_maps, 0.0) - COALESCE(g.player_awp_opportunity_share_prev_maps, 0.0)),
        ABS(COALESCE(l.player_awp_kill_share_prev_maps, 0.0) - COALESCE(g.player_awp_kill_share_prev_maps, 0.0))
      )
    END AS max_abs_delta
  FROM role_legacy l
  FULL OUTER JOIN role_governed g
    ON l.match_id = g.match_id
   AND l.map_partition = g.map_partition
   AND l.player_steam_id = g.player_steam_id
),
role_metrics AS (
  SELECT
    SUM(CASE WHEN missing_in_legacy = 1 THEN 1 ELSE 0 END) AS missing_in_legacy,
    SUM(CASE WHEN missing_in_governed = 1 THEN 1 ELSE 0 END) AS missing_in_governed,
    MAX(COALESCE(max_abs_delta, 0.0)) AS max_abs_delta
  FROM role_joined
)
SELECT
  checks.view_name,
  checks.check_name,
  checks.metric_value,
  CASE
    WHEN checks.check_name = 'max_abs_metric_delta' AND checks.metric_value <= 0.000001 THEN 'pass'
    WHEN checks.check_name <> 'max_abs_metric_delta' AND checks.metric_value = 0 THEN 'pass'
    ELSE 'fail'
  END AS status,
  checks.details
FROM (
  SELECT
    'gold_sniper_recent_form_l5_maps' AS view_name,
    'row_count_delta' AS check_name,
    CAST(ABS(rc.legacy_row_count - rc.governed_row_count) AS DOUBLE) AS metric_value,
    'Absolute row-count delta between legacy and governed views.' AS details
  FROM recent_counts rc

  UNION ALL

  SELECT
    'gold_sniper_recent_form_l5_maps',
    'key_missing_in_legacy',
    CAST(rm.missing_in_legacy AS DOUBLE),
    'Joined keys present only in governed view.' AS details
  FROM recent_metrics rm

  UNION ALL

  SELECT
    'gold_sniper_recent_form_l5_maps',
    'key_missing_in_governed',
    CAST(rm.missing_in_governed AS DOUBLE),
    'Joined keys present only in legacy view.' AS details
  FROM recent_metrics rm

  UNION ALL

  SELECT
    'gold_sniper_recent_form_l5_maps',
    'max_abs_metric_delta',
    CAST(rm.max_abs_delta AS DOUBLE),
    'Maximum absolute value-level drift for tracked recent-form metrics.' AS details
  FROM recent_metrics rm

  UNION ALL

  SELECT
    'gold_sniper_map_specific_form_prev_maps',
    'row_count_delta',
    CAST(ABS(mc.legacy_row_count - mc.governed_row_count) AS DOUBLE),
    'Absolute row-count delta between legacy and governed views.' AS details
  FROM map_counts mc

  UNION ALL

  SELECT
    'gold_sniper_map_specific_form_prev_maps',
    'key_missing_in_legacy',
    CAST(mm.missing_in_legacy AS DOUBLE),
    'Joined keys present only in governed view.' AS details
  FROM map_metrics mm

  UNION ALL

  SELECT
    'gold_sniper_map_specific_form_prev_maps',
    'key_missing_in_governed',
    CAST(mm.missing_in_governed AS DOUBLE),
    'Joined keys present only in legacy view.' AS details
  FROM map_metrics mm

  UNION ALL

  SELECT
    'gold_sniper_map_specific_form_prev_maps',
    'max_abs_metric_delta',
    CAST(mm.max_abs_delta AS DOUBLE),
    'Maximum absolute value-level drift for tracked map-specific metrics.' AS details
  FROM map_metrics mm

  UNION ALL

  SELECT
    'gold_sniper_team_economy_prev_maps',
    'row_count_delta',
    CAST(ABS(ec.legacy_row_count - ec.governed_row_count) AS DOUBLE),
    'Absolute row-count delta between legacy and governed views.' AS details
  FROM economy_counts ec

  UNION ALL

  SELECT
    'gold_sniper_team_economy_prev_maps',
    'key_missing_in_legacy',
    CAST(em.missing_in_legacy AS DOUBLE),
    'Joined keys present only in governed view.' AS details
  FROM economy_metrics em

  UNION ALL

  SELECT
    'gold_sniper_team_economy_prev_maps',
    'key_missing_in_governed',
    CAST(em.missing_in_governed AS DOUBLE),
    'Joined keys present only in legacy view.' AS details
  FROM economy_metrics em

  UNION ALL

  SELECT
    'gold_sniper_team_economy_prev_maps',
    'max_abs_metric_delta',
    CAST(em.max_abs_delta AS DOUBLE),
    'Maximum absolute value-level drift for tracked team-economy metrics.' AS details
  FROM economy_metrics em

  UNION ALL

  SELECT
    'gold_sniper_role_share_prev_maps',
    'row_count_delta',
    CAST(ABS(rc2.legacy_row_count - rc2.governed_row_count) AS DOUBLE),
    'Absolute row-count delta between legacy and governed views.' AS details
  FROM role_counts rc2

  UNION ALL

  SELECT
    'gold_sniper_role_share_prev_maps',
    'key_missing_in_legacy',
    CAST(rm2.missing_in_legacy AS DOUBLE),
    'Joined keys present only in governed view.' AS details
  FROM role_metrics rm2

  UNION ALL

  SELECT
    'gold_sniper_role_share_prev_maps',
    'key_missing_in_governed',
    CAST(rm2.missing_in_governed AS DOUBLE),
    'Joined keys present only in legacy view.' AS details
  FROM role_metrics rm2

  UNION ALL

  SELECT
    'gold_sniper_role_share_prev_maps',
    'max_abs_metric_delta',
    CAST(rm2.max_abs_delta AS DOUBLE),
    'Maximum absolute value-level drift for tracked role-share metrics.' AS details
  FROM role_metrics rm2
) checks
;

CREATE OR REPLACE VIEW main.gold_ml.v_sniper_parity_validation_summary AS
SELECT
  'schema' AS check_group,
  view_name,
  check_name,
  metric_value,
  status,
  details
FROM main.gold_ml.v_sniper_schema_parity_checks
UNION ALL
SELECT
  'metric' AS check_group,
  view_name,
  check_name,
  metric_value,
  status,
  details
FROM main.gold_ml.v_sniper_metric_parity_checks
;

