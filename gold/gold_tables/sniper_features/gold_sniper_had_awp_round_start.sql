CREATE OR REPLACE VIEW main.gold_ml.gold_sniper_had_awp_round_start AS
WITH first_state AS (
  SELECT
    match_id,
    map_partition,
    round_num,
    steam_id_64 AS player_steam_id,
    MAX(player_hltv_id) AS player_hltv_id,
    MAX(player_name) AS player_name,
    MAX(team_id) AS player_team_id,
    MAX(team) AS player_team,
    MAX(clan_name) AS clan_name,
    MAX(match_key) AS match_key,
    MAX(match_date_key) AS match_date_key,
    MAX(match_datetime) AS match_datetime,
    MAX(match_date) AS match_date,
    MAX(map_name) AS map_name,
    MAX(event_key) AS event_key,
    MAX(event_name) AS event_name,
    MAX(team1_key) AS team1_key,
    MAX(team2_key) AS team2_key,
    MAX(team1_name) AS team1_name,
    MAX(team2_name) AS team2_name,
    MAX(team1_hltv_id) AS team1_hltv_id,
    MAX(team2_hltv_id) AS team2_hltv_id,
    MAX(CASE WHEN rn = 1 THEN active_weapon END) AS active_weapon_round_start,
    MAX(CASE WHEN rn = 1 THEN inventory END) AS inventory_round_start
  FROM (
    SELECT
      ps.*,
      ROW_NUMBER() OVER (
        PARTITION BY ps.match_id, ps.map_partition, ps.round_num, ps.steam_id_64
        ORDER BY ps.tick ASC
      ) AS rn
    FROM main.silver.player_states ps
    WHERE ps.steam_id_64 IS NOT NULL
  ) ranked
  GROUP BY
    match_id,
    map_partition,
    round_num,
    steam_id_64
)
SELECT
  match_id,
  map_partition,
  round_num,
  match_key,
  match_date_key,
  match_datetime,
  match_date,
  map_name,
  event_key,
  event_name,
  team1_key,
  team2_key,
  team1_name,
  team2_name,
  team1_hltv_id,
  team2_hltv_id,
  player_steam_id,
  player_hltv_id,
  player_name,
  player_team_id,
  player_team,
  clan_name,
  active_weapon_round_start,
  inventory_round_start,
  CASE
    WHEN upper(coalesce(active_weapon_round_start, '')) = 'AWP'
      OR lower(coalesce(inventory_round_start, '')) LIKE '%awp%'
    THEN 1 ELSE 0
  END AS had_awp_round_start
FROM first_state;
