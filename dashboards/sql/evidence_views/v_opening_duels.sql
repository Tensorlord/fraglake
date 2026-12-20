create schema if not exists main.evidence_views;

CREATE OR REPLACE VIEW main.evidence_views.v_opening_duels SECURITY DEFINER AS
-- Grain = one opening duel per (match,map,round). round_won = the KILLER team's result,
-- joined via gold_team_round_stats on team_id = opening_killer_team_id (small unmatched fraction -> null).
-- Map control is proxied by opening-duel outcomes (no positional data).
-- Team opening win% is built page-side by unioning each team's killer rows (win) and victim rows (loss).
SELECT
  od.match_id
, od.map_partition
, od.round_num
, (CASE WHEN od.round_num BETWEEN 1 AND 12 THEN 1 WHEN od.round_num BETWEEN 13 AND 24 THEN 2 WHEN od.round_num > 24 THEN 3 ELSE null END) half_number
, od.match_date
, od.match_datetime
, od.event_name
, od.map_name
, od.team1_hltv_id
, od.team2_hltv_id
, od.team1_name
, od.team2_name
, od.opening_killer_hltv_id
, od.opening_killer_name
, od.opening_killer_side
, COALESCE(tr.team_hltv_id, -ABS(od.opening_killer_team_id)) killer_team_hltv_id
, od.opening_killer_last_place_name
, od.opening_victim_hltv_id
, od.opening_victim_name
, od.opening_victim_side
, COALESCE( (CASE WHEN tr.team_hltv_id = od.team1_hltv_id THEN od.team2_hltv_id WHEN tr.team_hltv_id = od.team2_hltv_id THEN od.team1_hltv_id ELSE null END), -ABS(od.opening_victim_team_id) ) victim_team_hltv_id
, od.opening_weapon
, od.opening_weapon_class
, (CASE WHEN od.opening_is_headshot THEN 1 ELSE 0 END) opening_is_headshot
, (CASE WHEN od.opening_is_wallbang THEN 1 ELSE 0 END) opening_is_wallbang
, od.opening_kill_round_time_from_freeze_end
, tr.round_won
FROM
  main.gold.gold_opening_duels od
LEFT JOIN main.gold.gold_team_round_stats tr
  ON tr.match_id = od.match_id
 AND tr.map_partition = od.map_partition
 AND tr.round_num = od.round_num
 AND tr.team_id = od.opening_killer_team_id
