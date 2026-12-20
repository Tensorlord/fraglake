-- =============================================================================
-- Gold Identity Quality Profiling
-- =============================================================================
-- Purpose:
--   Provide non-blocking audit visibility for canonical identity coverage, raw
--   clan/name blanks, alias fragmentation, and side-vs-clan misuse risk.
--
-- Notes:
--   * These views are audit-oriented. They return `ok` or `needs_review`; they
--     do not fail pipeline builds.
--   * Event/combat/utility marts are profiled for the raw role clan fields that
--     exist today. Canonical identity coverage is profiled where canonical or
--     HLTV ID fields are present.
-- =============================================================================

CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_quality_summary AS
WITH raw_field_rows AS (
  SELECT
    'gold_player_round_stats' AS table_name,
    'player' AS entity_type,
    'player_name' AS field_name,
    'raw_display' AS field_kind,
    CAST(match_id AS varchar) AS match_id,
    CAST(map_partition AS INT) AS map_partition,
    CAST(player_side AS varchar) AS side_value,
    CAST(player_name AS varchar) AS field_value
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_player_round_stats', 'player', 'player_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(player_clan_name AS varchar)
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_player_round_stats', 'player', 'clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(clan_name AS varchar)
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', 'player_name', 'raw_display',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(NULL AS varchar),
         CAST(player_name AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', 'player_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(NULL AS varchar),
         CAST(player_clan_name AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', 'clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(NULL AS varchar),
         CAST(clan_name AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_team_round_stats', 'team', 'team_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(team_side AS varchar),
         CAST(team_clan_name AS varchar)
  FROM main.gold.gold_team_round_stats

  UNION ALL
  SELECT 'gold_team_round_stats', 'team', 'clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(team_side AS varchar),
         CAST(clan_name AS varchar)
  FROM main.gold.gold_team_round_stats

  UNION ALL
  SELECT 'gold_match_team_summary', 'team', 'team_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(team_side AS varchar),
         CAST(team_clan_name AS varchar)
  FROM main.gold.gold_match_team_summary

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'planting_clan_name_when_plant_attempted', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(NULL AS varchar),
         CAST(planting_clan_name AS varchar)
  FROM main.gold.gold_objective_events
  WHERE COALESCE(plant_attempts, 0) > 0
     OR COALESCE(successful_plants, 0) > 0

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'defusing_clan_name_when_defuse_attempted', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(NULL AS varchar),
         CAST(defusing_clan_name AS varchar)
  FROM main.gold.gold_objective_events
  WHERE COALESCE(defuse_attempts, 0) > 0
     OR COALESCE(successful_defuses, 0) > 0

  UNION ALL
  SELECT 'gold_trades', 'player', 'traded_player_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(traded_player_side AS varchar),
         CAST(traded_player_clan_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'original_killer_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(original_killer_side AS varchar),
         CAST(original_killer_clan_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'trade_killer_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(trade_killer_side AS varchar),
         CAST(trade_killer_clan_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_killer_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(opening_killer_side AS varchar),
         CAST(opening_killer_clan_name AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_victim_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(opening_victim_side AS varchar),
         CAST(opening_victim_clan_name AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_damage_sources', 'player', 'player_name', 'raw_display',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(player_name AS varchar)
  FROM main.gold.gold_damage_sources

  UNION ALL
  SELECT 'gold_damage_sources', 'player', 'player_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(player_clan_name AS varchar)
  FROM main.gold.gold_damage_sources

  UNION ALL
  SELECT 'gold_utility_impact', 'player', 'player_name', 'raw_display',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(player_name AS varchar)
  FROM main.gold.gold_utility_impact

  UNION ALL
  SELECT 'gold_utility_impact', 'player', 'player_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(player_clan_name AS varchar)
  FROM main.gold.gold_utility_impact

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', 'player_name', 'raw_display',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(player_name AS varchar)
  FROM main.gold.gold_weapon_usage

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', 'player_clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(player_clan_name AS varchar)
  FROM main.gold.gold_weapon_usage

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', 'clan_name', 'raw_clan',
         CAST(match_id AS varchar), CAST(map_partition AS INT), CAST(player_side AS varchar),
         CAST(clan_name AS varchar)
  FROM main.gold.gold_weapon_usage
),
canonical_field_rows AS (
  SELECT 'gold_player_round_stats' AS table_name, 'player' AS entity_type,
         'player_hltv_id' AS field_name, CAST(player_hltv_id AS varchar) AS field_value
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_player_round_stats', 'player', 'player_canonical_name', CAST(player_canonical_name AS varchar)
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_player_round_stats', 'player', 'player_team_hltv_id', CAST(player_team_hltv_id AS varchar)
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_player_round_stats', 'player', 'player_identity_status', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', 'player_hltv_id', CAST(player_hltv_id AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', 'player_canonical_name', CAST(player_canonical_name AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', 'player_team_hltv_id', CAST(player_team_hltv_id AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', 'player_identity_status', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_team_round_stats', 'team', 'team_hltv_id', CAST(team_hltv_id AS varchar)
  FROM main.gold.gold_team_round_stats

  UNION ALL
  SELECT 'gold_team_round_stats', 'team', 'team_canonical_name', CAST(team_canonical_name AS varchar)
  FROM main.gold.gold_team_round_stats

  UNION ALL
  SELECT 'gold_team_round_stats', 'team', 'team_identity_status', CAST(team_identity_status AS varchar)
  FROM main.gold.gold_team_round_stats

  UNION ALL
  SELECT 'gold_match_team_summary', 'team', 'team_hltv_id', CAST(team_hltv_id AS varchar)
  FROM main.gold.gold_match_team_summary

  UNION ALL
  SELECT 'gold_match_team_summary', 'team', 'team_canonical_name', CAST(team_canonical_name AS varchar)
  FROM main.gold.gold_match_team_summary

  UNION ALL
  SELECT 'gold_match_team_summary', 'team', 'team_identity_status', CAST(team_identity_status AS varchar)
  FROM main.gold.gold_match_team_summary

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_killer_hltv_id', CAST(opening_killer_hltv_id AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_victim_hltv_id', CAST(opening_victim_hltv_id AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_damage_sources', 'player', 'player_hltv_id', CAST(player_hltv_id AS varchar)
  FROM main.gold.gold_damage_sources

  UNION ALL
  SELECT 'gold_utility_impact', 'player', 'player_hltv_id', CAST(player_hltv_id AS varchar)
  FROM main.gold.gold_utility_impact

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', 'player_hltv_id', CAST(player_hltv_id AS varchar)
  FROM main.gold.gold_weapon_usage

  UNION ALL
  SELECT 'gold_trades', 'player', 'traded_player_hltv_id', CAST(traded_player_hltv_id AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'original_killer_hltv_id', CAST(original_killer_hltv_id AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'trade_killer_hltv_id', CAST(trade_killer_hltv_id AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_clutch_events', 'player', 'player_hltv_id', CAST(player_hltv_id AS varchar)
  FROM main.gold.gold_clutch_events

  UNION ALL
  SELECT 'gold_clutch_events', 'player', 'player_team_hltv_id', CAST(player_team_hltv_id AS varchar)
  FROM main.gold.gold_clutch_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'planting_actor_hltv_id', CAST(planting_actor_hltv_id AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'defusing_actor_hltv_id', CAST(defusing_actor_hltv_id AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_killer_canonical_name', CAST(opening_killer_canonical_name AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_killer_identity_status', CAST(opening_killer_identity_status AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_victim_canonical_name', CAST(opening_victim_canonical_name AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_victim_identity_status', CAST(opening_victim_identity_status AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_utility_impact', 'player', 'player_canonical_name', CAST(player_canonical_name AS varchar)
  FROM main.gold.gold_utility_impact

  UNION ALL
  SELECT 'gold_utility_impact', 'player', 'player_identity_status', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_utility_impact

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', 'player_canonical_name', CAST(player_canonical_name AS varchar)
  FROM main.gold.gold_weapon_usage

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', 'player_identity_status', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_weapon_usage

  UNION ALL
  SELECT 'gold_trades', 'player', 'traded_player_canonical_name', CAST(traded_player_canonical_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'traded_player_identity_status', CAST(traded_player_identity_status AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'original_killer_canonical_name', CAST(original_killer_canonical_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'original_killer_identity_status', CAST(original_killer_identity_status AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'trade_killer_canonical_name', CAST(trade_killer_canonical_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'trade_killer_identity_status', CAST(trade_killer_identity_status AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_clutch_events', 'player', 'player_canonical_name', CAST(player_canonical_name AS varchar)
  FROM main.gold.gold_clutch_events

  UNION ALL
  SELECT 'gold_clutch_events', 'player', 'player_identity_status', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_clutch_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'planting_actor_canonical_name', CAST(planting_actor_canonical_name AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'planting_actor_identity_status', CAST(planting_actor_identity_status AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'defusing_actor_canonical_name', CAST(defusing_actor_canonical_name AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'defusing_actor_identity_status', CAST(defusing_actor_identity_status AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  -- Canonical team name fields, keyed on HLTV team ids (never name-matching).
  SELECT 'gold_player_round_stats', 'player', 'team_canonical_name', CAST(team_canonical_name AS varchar)
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', 'team_canonical_name', CAST(team_canonical_name AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_killer_team_hltv_id', CAST(opening_killer_team_hltv_id AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_killer_team_canonical_name', CAST(opening_killer_team_canonical_name AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_victim_team_hltv_id', CAST(opening_victim_team_hltv_id AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', 'opening_victim_team_canonical_name', CAST(opening_victim_team_canonical_name AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_trades', 'player', 'traded_player_team_hltv_id', CAST(traded_player_team_hltv_id AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'traded_player_team_canonical_name', CAST(traded_player_team_canonical_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'original_killer_team_hltv_id', CAST(original_killer_team_hltv_id AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'original_killer_team_canonical_name', CAST(original_killer_team_canonical_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'trade_killer_team_hltv_id', CAST(trade_killer_team_hltv_id AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', 'trade_killer_team_canonical_name', CAST(trade_killer_team_canonical_name AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_clutch_events', 'player', 'team_canonical_name', CAST(team_canonical_name AS varchar)
  FROM main.gold.gold_clutch_events

  UNION ALL
  SELECT 'gold_utility_impact', 'player', 'player_team_hltv_id', CAST(player_team_hltv_id AS varchar)
  FROM main.gold.gold_utility_impact

  UNION ALL
  SELECT 'gold_utility_impact', 'player', 'team_canonical_name', CAST(team_canonical_name AS varchar)
  FROM main.gold.gold_utility_impact

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', 'player_team_hltv_id', CAST(player_team_hltv_id AS varchar)
  FROM main.gold.gold_weapon_usage

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', 'team_canonical_name', CAST(team_canonical_name AS varchar)
  FROM main.gold.gold_weapon_usage

  UNION ALL
  SELECT 'gold_economy_round', 'team', 'team_hltv_id', CAST(team_hltv_id AS varchar)
  FROM main.gold.gold_economy_round

  UNION ALL
  SELECT 'gold_economy_round', 'team', 'team_canonical_name', CAST(team_canonical_name AS varchar)
  FROM main.gold.gold_economy_round

  UNION ALL
  SELECT 'gold_economy_round', 'team', 'team_identity_status', CAST(team_identity_status AS varchar)
  FROM main.gold.gold_economy_round

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'planting_actor_team_hltv_id', CAST(planting_actor_team_hltv_id AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'planting_actor_team_canonical_name', CAST(planting_actor_team_canonical_name AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'defusing_actor_team_hltv_id', CAST(defusing_actor_team_hltv_id AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', 'defusing_actor_team_canonical_name', CAST(defusing_actor_team_canonical_name AS varchar)
  FROM main.gold.gold_objective_events
),
raw_field_metrics AS (
  SELECT
    table_name,
    entity_type,
    CONCAT(field_name, '_blank_or_null') AS metric_name,
    COUNT(*) AS row_count,
    SUM(CASE WHEN TRIM(COALESCE(field_value, '')) = '' THEN 1 ELSE 0 END) AS issue_count
  FROM raw_field_rows
  GROUP BY table_name, entity_type, field_name
),
side_label_metrics AS (
  SELECT
    table_name,
    entity_type,
    CONCAT(field_name, '_contains_side_label') AS metric_name,
    COUNT(*) AS row_count,
    SUM(
      CASE
        WHEN UPPER(TRIM(COALESCE(field_value, ''))) IN (
          'T',
          'CT',
          'TERRORIST',
          'TERRORISTS',
          'COUNTERTERRORIST',
          'COUNTER-TERRORIST',
          'COUNTER-TERRORISTS'
        )
          THEN 1
        ELSE 0
      END
    ) AS issue_count
  FROM raw_field_rows
  WHERE field_kind = 'raw_clan'
  GROUP BY table_name, entity_type, field_name
),
side_clan_groups AS (
  SELECT
    table_name,
    entity_type,
    field_name,
    match_id,
    map_partition,
    side_value,
    COUNT(DISTINCT NULLIF(TRIM(field_value), '')) AS distinct_clan_names
  FROM raw_field_rows
  WHERE field_kind = 'raw_clan'
    AND TRIM(COALESCE(side_value, '')) <> ''
  GROUP BY table_name, entity_type, field_name, match_id, map_partition, side_value
),
side_clan_metrics AS (
  SELECT
    table_name,
    entity_type,
    CONCAT(field_name, '_side_has_multiple_clans_per_map') AS metric_name,
    COUNT(*) AS row_count,
    SUM(CASE WHEN distinct_clan_names > 1 THEN 1 ELSE 0 END) AS issue_count
  FROM side_clan_groups
  GROUP BY table_name, entity_type, field_name
),
canonical_field_metrics AS (
  SELECT
    table_name,
    entity_type,
    CONCAT(field_name, '_missing') AS metric_name,
    COUNT(*) AS row_count,
    SUM(CASE WHEN TRIM(COALESCE(field_value, '')) = '' THEN 1 ELSE 0 END) AS issue_count
  FROM canonical_field_rows
  GROUP BY table_name, entity_type, field_name
),
all_metrics AS (
  SELECT table_name, entity_type, metric_name, row_count, issue_count FROM raw_field_metrics
  UNION ALL
  SELECT table_name, entity_type, metric_name, row_count, issue_count FROM side_label_metrics
  UNION ALL
  SELECT table_name, entity_type, metric_name, row_count, issue_count FROM side_clan_metrics
  UNION ALL
  SELECT table_name, entity_type, metric_name, row_count, issue_count FROM canonical_field_metrics
)
SELECT
  table_name,
  entity_type,
  metric_name,
  row_count,
  issue_count,
  CASE
    WHEN row_count = 0 THEN 0.0
    ELSE CAST(issue_count AS DOUBLE) / CAST(row_count AS DOUBLE)
  END AS issue_rate,
  CASE
    WHEN issue_count = 0 THEN 'ok'
    ELSE 'needs_review'
  END AS status,
  'audit' AS check_mode
FROM all_metrics;

CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_alias_fragmentation AS
WITH alias_rows AS (
  SELECT
    'gold_player_round_stats' AS table_name,
    'player' AS entity_type,
    CAST(player_hltv_id AS varchar) AS canonical_id,
    CAST(player_canonical_name AS varchar) AS canonical_name,
    CAST(player_name AS varchar) AS raw_name,
    CAST(player_clan_name AS varchar) AS raw_clan_name
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_match_player_summary', 'player',
         CAST(player_hltv_id AS varchar), CAST(player_canonical_name AS varchar),
         CAST(player_name AS varchar), CAST(player_clan_name AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_team_round_stats', 'team',
         CAST(team_hltv_id AS varchar), CAST(team_canonical_name AS varchar),
         CAST(team_clan_name AS varchar), CAST(clan_name AS varchar)
  FROM main.gold.gold_team_round_stats

  UNION ALL
  SELECT 'gold_match_team_summary', 'team',
         CAST(team_hltv_id AS varchar), CAST(team_canonical_name AS varchar),
         CAST(team_clan_name AS varchar), CAST(team_clan_name AS varchar)
  FROM main.gold.gold_match_team_summary
),
normalized_alias_rows AS (
  SELECT
    table_name,
    entity_type,
    NULLIF(TRIM(canonical_id), '') AS canonical_id,
    NULLIF(TRIM(canonical_name), '') AS canonical_name,
    NULLIF(TRIM(raw_name), '') AS raw_name,
    NULLIF(TRIM(raw_clan_name), '') AS raw_clan_name
  FROM alias_rows
),
alias_rollup AS (
  SELECT
    table_name,
    entity_type,
    canonical_id,
    MAX(canonical_name) AS canonical_name,
    COUNT(*) AS row_count,
    SUM(CASE WHEN canonical_id IS NULL THEN 1 ELSE 0 END) AS unresolved_rows,
    COUNT(DISTINCT raw_name) AS raw_name_alias_count,
    COUNT(DISTINCT raw_clan_name) AS raw_clan_alias_count,
    MIN(raw_name) AS raw_name_example_min,
    MAX(raw_name) AS raw_name_example_max,
    MIN(raw_clan_name) AS raw_clan_example_min,
    MAX(raw_clan_name) AS raw_clan_example_max
  FROM normalized_alias_rows
  GROUP BY table_name, entity_type, canonical_id
)
SELECT
  table_name,
  entity_type,
  canonical_id,
  canonical_name,
  row_count,
  unresolved_rows,
  raw_name_alias_count,
  raw_clan_alias_count,
  raw_name_example_min,
  raw_name_example_max,
  raw_clan_example_min,
  raw_clan_example_max,
  CASE
    WHEN canonical_id IS NULL THEN 'needs_resolution'
    WHEN raw_name_alias_count > 1 OR raw_clan_alias_count > 1 THEN 'needs_review'
    ELSE 'ok'
  END AS fragmentation_status
FROM alias_rollup;

CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_status_distribution AS
WITH status_rows AS (
  SELECT
    'gold_player_round_stats' AS table_name,
    'player' AS entity_type,
    CAST(player_identity_status AS varchar) AS identity_status
  FROM main.gold.gold_player_round_stats

  UNION ALL
  SELECT 'gold_match_player_summary', 'player', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_match_player_summary

  UNION ALL
  SELECT 'gold_team_round_stats', 'team', CAST(team_identity_status AS varchar)
  FROM main.gold.gold_team_round_stats

  UNION ALL
  SELECT 'gold_match_team_summary', 'team', CAST(team_identity_status AS varchar)
  FROM main.gold.gold_match_team_summary

  UNION ALL
  SELECT 'gold_opening_duels', 'player', CAST(opening_killer_identity_status AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_opening_duels', 'player', CAST(opening_victim_identity_status AS varchar)
  FROM main.gold.gold_opening_duels

  UNION ALL
  SELECT 'gold_utility_impact', 'player', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_utility_impact

  UNION ALL
  SELECT 'gold_weapon_usage', 'player', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_weapon_usage

  UNION ALL
  SELECT 'gold_trades', 'player', CAST(traded_player_identity_status AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', CAST(original_killer_identity_status AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_trades', 'player', CAST(trade_killer_identity_status AS varchar)
  FROM main.gold.gold_trades

  UNION ALL
  SELECT 'gold_clutch_events', 'player', CAST(player_identity_status AS varchar)
  FROM main.gold.gold_clutch_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', CAST(planting_actor_identity_status AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  SELECT 'gold_objective_events', 'objective', CAST(defusing_actor_identity_status AS varchar)
  FROM main.gold.gold_objective_events

  UNION ALL
  -- Per-round team identity status from silver team_states.
  SELECT 'gold_economy_round', 'team', CAST(team_identity_status AS varchar)
  FROM main.gold.gold_economy_round
),
status_counts AS (
  SELECT
    table_name,
    entity_type,
    COALESCE(NULLIF(TRIM(identity_status), ''), 'missing_identity_status') AS identity_status,
    COUNT(*) AS row_count
  FROM status_rows
  GROUP BY
    table_name,
    entity_type,
    COALESCE(NULLIF(TRIM(identity_status), ''), 'missing_identity_status')
),
status_totals AS (
  SELECT
    table_name,
    entity_type,
    SUM(row_count) AS total_rows
  FROM status_counts
  GROUP BY table_name, entity_type
)
SELECT
  sc.table_name,
  sc.entity_type,
  sc.identity_status,
  sc.row_count,
  st.total_rows,
  CASE
    WHEN st.total_rows = 0 THEN 0.0
    ELSE CAST(sc.row_count AS DOUBLE) / CAST(st.total_rows AS DOUBLE)
  END AS status_rate
FROM status_counts AS sc
INNER JOIN status_totals AS st
  ON sc.table_name = st.table_name
  AND sc.entity_type = st.entity_type;
