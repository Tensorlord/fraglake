-- =============================================================================
-- player_second_half_kills_contact_history_rollups.sql
-- -----------------------------------------------------------------------------
-- Refreshes the reusable contact-history rollup cache for
-- player_second_half_kills_v1.
--
-- Final relation:
--   hltv_ml.player_second_half_kills_contact_history_rollups
--
-- Grain:
--   one row per (match_id, map_partition, player_steam_id, rollup_type,
--   place_name/contact_site), where rollup_type is one of:
--     - match_depth: prior player/opponent match counts at the final grain
--     - place: prior player/opponent event and damage counts by place
--     - site: prior player/opponent event counts by inferred bombsite
--
-- Leakage policy:
--   historical contact windows exclude the current match_id and require
--   historical match_datetime to be strictly earlier than the current map.
--
-- This cache is the only SQL path that scans silver kill/damage contact events
-- for player_second_half_kills_v1 contact features. The public contact view
-- reads this relation so final dataset/profile/cache queries do not repeatedly
-- recompute the heavy silver event and gold team-round history join.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE TABLE hltv_ml.player_second_half_kills_contact_history_rollups__refresh AS
WITH current_player_maps AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    MAX(prs.match_key) AS match_key,
    MAX(prs.match_date) AS match_date,
    MAX(prs.match_datetime) AS match_datetime,
    LOWER(TRIM(MAX(prs.map_name))) AS map_name,
    MAX(prs.team1_hltv_id) AS team1_hltv_id,
    MAX(prs.team2_hltv_id) AS team2_hltv_id,
    MAX_BY(prs.player_team_hltv_id, prs.round_num) AS player_team_hltv_id,
    MAX_BY(UPPER(TRIM(prs.player_side)), prs.round_num) AS player_first_half_final_side,
    COUNT(DISTINCT prs.round_num) AS player_first_half_rounds_observed
  FROM main.gold.gold_player_round_stats prs
  WHERE prs.round_num BETWEEN 1 AND 12
    AND prs.player_steam_id IS NOT NULL
    AND prs.match_datetime IS NOT NULL
    AND prs.map_name IS NOT NULL
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
current_context AS (
  SELECT
    c.*,
    CASE
      WHEN c.player_team_hltv_id = c.team1_hltv_id THEN c.team2_hltv_id
      WHEN c.player_team_hltv_id = c.team2_hltv_id THEN c.team1_hltv_id
      ELSE NULL
    END AS opponent_team_hltv_id,
    CASE
      WHEN c.player_first_half_final_side = 'T' THEN 'CT'
      WHEN c.player_first_half_final_side = 'CT' THEN 'T'
      ELSE NULL
    END AS player_second_half_side
  FROM current_player_maps c
),
event_contacts AS (
  SELECT
    ke.match_id,
    ke.map_partition,
    ke.round_num,
    ke.killer_steam_id AS player_steam_id,
    UPPER(TRIM(ke.killer_team)) AS player_side,
    NULLIF(LOWER(TRIM(ke.killer_last_place_name)), '') AS place_name,
    'attack' AS contact_role,
    1.0 AS event_weight,
    0.0 AS damage_weight
  FROM main.silver.kill_events ke
  WHERE ke.killer_steam_id IS NOT NULL
    AND ke.killer_last_place_name IS NOT NULL
    AND COALESCE(ke.is_suicide, false) = false
    AND COALESCE(ke.is_team_kill, false) = false

  UNION ALL

  SELECT
    ke.match_id,
    ke.map_partition,
    ke.round_num,
    ke.victim_steam_id AS player_steam_id,
    UPPER(TRIM(ke.victim_team)) AS player_side,
    NULLIF(LOWER(TRIM(ke.victim_last_place_name)), '') AS place_name,
    'victim' AS contact_role,
    1.0 AS event_weight,
    0.0 AS damage_weight
  FROM main.silver.kill_events ke
  WHERE ke.victim_steam_id IS NOT NULL
    AND ke.victim_last_place_name IS NOT NULL
    AND COALESCE(ke.is_suicide, false) = false
    AND COALESCE(ke.is_team_kill, false) = false

  UNION ALL

  SELECT
    de.match_id,
    de.map_partition,
    de.round_num,
    de.attacker_steam_id AS player_steam_id,
    UPPER(TRIM(de.attacker_team)) AS player_side,
    NULLIF(LOWER(TRIM(de.attacker_last_place_name)), '') AS place_name,
    'attack' AS contact_role,
    1.0 AS event_weight,
    CAST(GREATEST(COALESCE(de.health_damage, 0) + COALESCE(de.armor_damage, 0), 0) AS DOUBLE) AS damage_weight
  FROM main.silver.damage_events de
  WHERE de.attacker_steam_id IS NOT NULL
    AND de.attacker_last_place_name IS NOT NULL
    AND COALESCE(de.is_self_damage, false) = false
    AND COALESCE(de.is_team_damage, false) = false

  UNION ALL

  SELECT
    de.match_id,
    de.map_partition,
    de.round_num,
    de.victim_steam_id AS player_steam_id,
    UPPER(TRIM(de.victim_team)) AS player_side,
    NULLIF(LOWER(TRIM(de.victim_last_place_name)), '') AS place_name,
    'victim' AS contact_role,
    1.0 AS event_weight,
    CAST(GREATEST(COALESCE(de.health_damage, 0) + COALESCE(de.armor_damage, 0), 0) AS DOUBLE) AS damage_weight
  FROM main.silver.damage_events de
  WHERE de.victim_steam_id IS NOT NULL
    AND de.victim_last_place_name IS NOT NULL
    AND COALESCE(de.is_self_damage, false) = false
    AND COALESCE(de.is_team_damage, false) = false
),
historical_contacts AS (
  SELECT
    ec.match_id,
    ec.map_partition,
    MAX(trs.match_datetime) AS match_datetime,
    LOWER(TRIM(MAX(trs.map_name))) AS map_name,
    ec.player_steam_id,
    ec.player_side,
    trs.team_hltv_id,
    ec.place_name,
    CASE
      WHEN REGEXP_LIKE(ec.place_name, '(^|[^a-z0-9])(a site|site a|bombsite a|a bombsite|bombsitea)([^a-z0-9]|$)') THEN 'A'
      WHEN REGEXP_LIKE(ec.place_name, '(^|[^a-z0-9])(b site|site b|bombsite b|b bombsite|bombsiteb)([^a-z0-9]|$)') THEN 'B'
      ELSE NULL
    END AS contact_site,
    SUM(ec.event_weight) AS event_count,
    SUM(CASE WHEN ec.contact_role = 'attack' THEN ec.event_weight ELSE 0.0 END) AS attack_event_count,
    SUM(ec.damage_weight) AS damage_sum
  FROM event_contacts ec
  INNER JOIN main.gold.gold_team_round_stats trs
    ON trs.match_id = ec.match_id
   AND trs.map_partition = ec.map_partition
   AND trs.round_num = ec.round_num
   AND UPPER(TRIM(trs.team_side)) = ec.player_side
  WHERE ec.place_name IS NOT NULL
    AND trs.match_datetime IS NOT NULL
    AND trs.map_name IS NOT NULL
    AND ec.player_side IN ('T', 'CT')
  GROUP BY
    ec.match_id,
    ec.map_partition,
    ec.player_steam_id,
    ec.player_side,
    trs.team_hltv_id,
    ec.place_name,
    CASE
      WHEN REGEXP_LIKE(ec.place_name, '(^|[^a-z0-9])(a site|site a|bombsite a|a bombsite|bombsitea)([^a-z0-9]|$)') THEN 'A'
      WHEN REGEXP_LIKE(ec.place_name, '(^|[^a-z0-9])(b site|site b|bombsite b|b bombsite|bombsiteb)([^a-z0-9]|$)') THEN 'B'
      ELSE NULL
    END
),
current_historical_contacts AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.match_id AS hist_match_id,
    hist.place_name,
    hist.contact_site,
    hist.event_count,
    hist.attack_event_count,
    hist.damage_sum,
    CASE
      WHEN hist.player_steam_id = c.player_steam_id
       AND hist.player_side = c.player_second_half_side
      THEN 1
      ELSE 0
    END AS is_player_contact,
    CASE
      WHEN hist.team_hltv_id = c.opponent_team_hltv_id
       AND hist.player_side = 'T'
      THEN 1
      ELSE 0
    END AS is_opponent_t_contact
  FROM current_context c
  INNER JOIN historical_contacts hist
    ON hist.map_name = c.map_name
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
   AND (
     (
       hist.player_steam_id = c.player_steam_id
       AND hist.player_side = c.player_second_half_side
     )
     OR (
       hist.team_hltv_id = c.opponent_team_hltv_id
       AND hist.player_side = 'T'
     )
   )
)
SELECT
  chc.match_id,
  chc.map_partition,
  chc.player_steam_id,
  CASE
    WHEN GROUPING(chc.place_name) = 1 AND GROUPING(chc.contact_site) = 1 THEN 'match_depth'
    WHEN GROUPING(chc.place_name) = 0 THEN 'place'
    ELSE 'site'
  END AS rollup_type,
  CASE WHEN GROUPING(chc.place_name) = 0 THEN chc.place_name ELSE NULL END AS place_name,
  CASE WHEN GROUPING(chc.contact_site) = 0 THEN chc.contact_site ELSE NULL END AS contact_site,
  SUM(CASE WHEN chc.is_player_contact = 1 THEN chc.event_count ELSE 0.0 END) AS player_event_count,
  SUM(CASE WHEN chc.is_player_contact = 1 THEN chc.damage_sum ELSE 0.0 END) AS player_damage_sum,
  COUNT(DISTINCT CASE WHEN chc.is_player_contact = 1 THEN chc.hist_match_id ELSE NULL END) AS player_match_count,
  SUM(CASE WHEN chc.is_opponent_t_contact = 1 THEN chc.event_count ELSE 0.0 END) AS opponent_t_event_count,
  SUM(CASE WHEN chc.is_opponent_t_contact = 1 THEN chc.attack_event_count ELSE 0.0 END) AS opponent_t_attack_event_count,
  SUM(CASE WHEN chc.is_opponent_t_contact = 1 THEN chc.damage_sum ELSE 0.0 END) AS opponent_t_damage_sum,
  COUNT(DISTINCT CASE WHEN chc.is_opponent_t_contact = 1 THEN chc.hist_match_id ELSE NULL END) AS opponent_t_match_count
FROM current_historical_contacts chc
GROUP BY GROUPING SETS (
  (chc.match_id, chc.map_partition, chc.player_steam_id),
  (chc.match_id, chc.map_partition, chc.player_steam_id, chc.place_name),
  (chc.match_id, chc.map_partition, chc.player_steam_id, chc.contact_site)
);

CREATE OR REPLACE TABLE hltv_ml.player_second_half_kills_contact_history_rollups AS
SELECT *
FROM hltv_ml.player_second_half_kills_contact_history_rollups__refresh;

DROP TABLE IF EXISTS hltv_ml.player_second_half_kills_contact_history_rollups__refresh;
