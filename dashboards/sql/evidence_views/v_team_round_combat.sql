create schema if not exists main.evidence_views;

CREATE OR REPLACE VIEW main.evidence_views.v_team_round_combat SECURITY DEFINER AS
-- Identity filter (shipped earlier): rows are pre-filtered to WHERE tr.team_hltv_id > 0 (resolved
-- HLTV teams only); no COALESCE(team_hltv_id, -abs(team_id)) synthetic-id fallback is applied here.
WITH
  player_team_round AS (
   SELECT
     match_id
   , map_partition
   , round_num
   , player_team_id team_id
   , count(*) player_round_rows
   , sum(kills) player_kills_sum
   , max((CASE WHEN ((kills >= 2) OR (multikill_class IN ('2k', '3k', '4k', '5k'))) THEN 1 ELSE 0 END)) has_multikill
   , sum((CASE WHEN ((kills >= 2) OR (multikill_class IN ('2k', '3k', '4k', '5k'))) THEN 1 ELSE 0 END)) multikill_players
   , max((CASE WHEN (opening_kill = 1) THEN 1 ELSE 0 END)) has_opening_kill_player
   , max((CASE WHEN (opening_death = 1) THEN 1 ELSE 0 END)) has_opening_death_player
   FROM
     main.gold.gold_player_round_stats
   GROUP BY 1, 2, 3, 4
) 
SELECT
  tr.match_id
, tr.match_key
, tr.map_partition
, tr.round_num
, (CASE WHEN (tr.round_num BETWEEN 1 AND 12) THEN 1 WHEN (tr.round_num BETWEEN 13 AND 24) THEN 2 WHEN (tr.round_num > 24) THEN 3 ELSE null END) half_number
, (CASE WHEN (tr.round_num BETWEEN 1 AND 12) THEN 'First half' WHEN (tr.round_num BETWEEN 13 AND 24) THEN 'Second half' WHEN (tr.round_num > 24) THEN 'Overtime' ELSE 'Unknown' END) half_label
, (CASE WHEN (tr.round_num IN (1, 13)) THEN 1 ELSE 0 END) is_pistol_round
, tr.match_date
, tr.match_datetime
, tr.map_name
, tr.event_key
, tr.event_name
, tr.team1_key
, tr.team2_key
, tr.team1_name
, tr.team2_name
, tr.team1_hltv_id
, tr.team2_hltv_id
, tr.team_id
, tr.team_hltv_id
, COALESCE(tr.team_canonical_name, tr.team_clan_name, tr.clan_name, concat('team_', CAST(tr.team_id AS varchar))) team_name
, tr.team_canonical_name
, tr.team_clan_name
, tr.team_identity_status
, tr.team_side
, (CASE WHEN (tr.team_hltv_id = tr.team1_hltv_id) THEN tr.team2_hltv_id WHEN (tr.team_hltv_id = tr.team2_hltv_id) THEN tr.team1_hltv_id ELSE null END) opponent_hltv_id
, (CASE WHEN (tr.team_hltv_id = tr.team1_hltv_id) THEN tr.team2_name WHEN (tr.team_hltv_id = tr.team2_hltv_id) THEN tr.team1_name ELSE null END) opponent_name
, tr.kills
, tr.deaths
, tr.trade_kills
, tr.damage_dealt
, tr.team_damage
, tr.plants
, tr.defuse_attempts
, tr.successful_defuses
, tr.winner_team_id
, tr.round_won
, (CASE WHEN (tr.round_won = 1) THEN 'Won' ELSE 'Lost' END) round_result
, tr.round_end_reason_name
, tr.objective
, tr.ct_score
, tr.t_score
, tr.opening_kill_team_id
, tr.opening_kill_for_team
, tr.buy_type
, (CASE WHEN (tr.kills > 0) THEN 1 ELSE 0 END) has_kill
, (CASE WHEN (tr.damage_dealt > 0) THEN 1 ELSE 0 END) has_damage
, COALESCE(ptr.has_multikill, 0) has_multikill
, COALESCE(ptr.multikill_players, 0) multikill_players
, COALESCE(ptr.player_round_rows, 0) player_round_rows
, COALESCE(ptr.player_kills_sum, 0) player_kills_sum
, COALESCE(ptr.has_opening_kill_player, 0) has_opening_kill_player
, COALESCE(ptr.has_opening_death_player, 0) has_opening_death_player
FROM
  (main.gold.gold_team_round_stats tr
LEFT JOIN player_team_round ptr ON ((ptr.match_id = tr.match_id) AND (ptr.map_partition = tr.map_partition) AND (ptr.round_num = tr.round_num) AND (ptr.team_id = tr.team_id)))
WHERE tr.team_hltv_id > 0
