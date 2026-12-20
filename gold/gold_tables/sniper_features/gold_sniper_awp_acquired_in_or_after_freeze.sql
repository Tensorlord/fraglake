CREATE OR REPLACE VIEW main.gold_ml.gold_sniper_awp_acquired_in_or_after_freeze AS
WITH freeze_window AS (
  SELECT
    match_id,
    map_partition,
    round_num,
    MIN(CASE WHEN old_is_freezetime = false AND new_is_freezetime = true THEN tick END) AS freeze_start_tick,
    MIN(CASE WHEN old_is_freezetime = true AND new_is_freezetime = false THEN tick END) AS freeze_end_tick
  FROM main.silver.freeze_events
  GROUP BY match_id, map_partition, round_num
),
awp_economy AS (
  SELECT
    ev.match_id,
    ev.map_partition,
    ev.round_num,
    ev.player_steam_id,
    MAX(ev.player_hltv_id) AS player_hltv_id,
    MAX(ev.player_name) AS player_name,
    MAX(ev.player_team_id) AS player_team_id,
    MAX(ev.player_team) AS player_team,
    MAX(ev.player_clan_name) AS clan_name,
    MAX(ev.match_key) AS match_key,
    MAX(ev.match_date_key) AS match_date_key,
    MAX(ev.match_datetime) AS match_datetime,
    MAX(ev.match_date) AS match_date,
    MAX(ev.map_name) AS map_name,
    MAX(ev.event_key) AS event_key,
    MAX(ev.event_name) AS event_name,
    MAX(ev.team1_key) AS team1_key,
    MAX(ev.team2_key) AS team2_key,
    MAX(ev.team1_name) AS team1_name,
    MAX(ev.team2_name) AS team2_name,
    MAX(ev.team1_hltv_id) AS team1_hltv_id,
    MAX(ev.team2_hltv_id) AS team2_hltv_id,
    ev.tick
  FROM main.silver.economy_events ev
  WHERE ev.player_steam_id IS NOT NULL
    AND upper(coalesce(ev.item_name, '')) = 'AWP'
  GROUP BY ev.match_id, ev.map_partition, ev.round_num, ev.player_steam_id, ev.tick
)
SELECT
  a.match_id,
  a.map_partition,
  a.round_num,
  a.match_key,
  a.match_date_key,
  a.match_datetime,
  a.match_date,
  a.map_name,
  a.event_key,
  a.event_name,
  a.team1_key,
  a.team2_key,
  a.team1_name,
  a.team2_name,
  a.team1_hltv_id,
  a.team2_hltv_id,
  a.player_steam_id,
  a.player_hltv_id,
  a.player_name,
  a.player_team_id,
  a.player_team,
  a.clan_name,
  MAX(CASE WHEN a.tick >= fw.freeze_start_tick AND a.tick < fw.freeze_end_tick THEN 1 ELSE 0 END) AS awp_acquired_in_freeze,
  MAX(CASE WHEN a.tick >= fw.freeze_end_tick THEN 1 ELSE 0 END) AS awp_acquired_after_freeze,
  MAX(CASE WHEN a.tick >= fw.freeze_start_tick THEN 1 ELSE 0 END) AS awp_acquired_in_or_after_freeze,
  MIN(CASE WHEN a.tick >= fw.freeze_start_tick THEN a.tick END) AS first_awp_tick_since_freeze_start,
  MAX(fw.freeze_start_tick) AS freeze_start_tick,
  MAX(fw.freeze_end_tick) AS freeze_end_tick
FROM awp_economy a
INNER JOIN freeze_window fw
  ON a.match_id = fw.match_id
 AND a.map_partition = fw.map_partition
 AND a.round_num = fw.round_num
GROUP BY
  a.match_id,
  a.map_partition,
  a.round_num,
  a.match_key,
  a.match_date_key,
  a.match_datetime,
  a.match_date,
  a.map_name,
  a.event_key,
  a.event_name,
  a.team1_key,
  a.team2_key,
  a.team1_name,
  a.team2_name,
  a.team1_hltv_id,
  a.team2_hltv_id,
  a.player_steam_id,
  a.player_hltv_id,
  a.player_name,
  a.player_team_id,
  a.player_team,
  a.clan_name;
