create schema if not exists evidence_views;

CREATE OR REPLACE VIEW evidence_views.v_player_pistol_followup AS
-- Verbatim export of the live Trino view, regenerate via SHOW CREATE VIEW. Do not hand-edit, the trailing SELECT * intentionally mirrors the live column contract.
WITH
  player_round AS (
   SELECT *
   FROM
     evidence_views.v_player_round_combat
)
, pistol_player_wins AS (
   SELECT
     match_id
   , match_key
   , map_partition
   , round_num pistol_round_num
   , half_number pistol_half_number
   , match_date
   , match_datetime
   , map_name
   , event_key
   , event_name
   , player_steam_id
   , player_hltv_id
   , player_name
   , team_id
   , team_hltv_id
   , COALESCE(team_canonical_name, team_name, concat('team_', team_hltv_id)) team_name
   , player_side pistol_side
   , opponent_hltv_id
   , opponent_name
   , kills pistol_player_kills
   , damage_dealt pistol_player_damage
   , buy_type pistol_buy_type
   FROM
     player_round
   WHERE ((round_num IN (1, 13)) AND (round_won = 1))
)
, followup AS (
   SELECT
     p.match_id
   , p.match_key
   , p.map_partition
   , p.pistol_round_num
   , p.pistol_half_number
   , p.match_date
   , p.match_datetime
   , p.map_name
   , p.event_key
   , p.event_name
   , p.player_steam_id
   , p.player_hltv_id
   , p.player_name
   , p.team_id
   , p.team_hltv_id
   , p.team_name
   , p.pistol_side
   , p.opponent_hltv_id
   , p.opponent_name
   , p.pistol_player_kills
   , p.pistol_player_damage
   , p.pistol_buy_type
   , count(n.round_num) followup_rounds_available
   , sum(n.kills) player_kills_next_3_total
   , avg(CAST(n.kills AS double)) player_kills_next_3_avg_per_round
   , sum(n.damage_dealt) player_damage_next_3_total
   , avg(CAST(n.damage_dealt AS double)) player_damage_next_3_avg_per_round
   , sum(n.round_won) team_wins_next_3_total
   , avg(CAST(n.round_won AS double)) team_win_rate_next_3
   , sum(n.has_multikill) player_multikill_rounds_next_3
   , avg(CAST(n.has_multikill AS double)) player_multikill_rate_next_3
   FROM
     (pistol_player_wins p
   LEFT JOIN player_round n ON ((n.match_id = p.match_id) AND (n.map_partition = p.map_partition) AND (n.player_steam_id = p.player_steam_id) AND (n.round_num BETWEEN (p.pistol_round_num + 1) AND (p.pistol_round_num + 3))))
   GROUP BY p.match_id, p.match_key, p.map_partition, p.pistol_round_num, p.pistol_half_number, p.match_date, p.match_datetime, p.map_name, p.event_key, p.event_name, p.player_steam_id, p.player_hltv_id, p.player_name, p.team_id, p.team_hltv_id, p.team_name, p.pistol_side, p.opponent_hltv_id, p.opponent_name, p.pistol_player_kills, p.pistol_player_damage, p.pistol_buy_type
)
SELECT
  *
, (CASE WHEN (followup_rounds_available = 3) THEN 1 ELSE 0 END) has_full_next_3_window
FROM
  followup
