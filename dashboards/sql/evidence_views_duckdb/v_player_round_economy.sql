create schema if not exists evidence_views;

CREATE OR REPLACE VIEW evidence_views.v_player_round_economy AS
-- Grain = player x round, one row per gold_player_round_stats row.
-- own/opp = the two gold_team_round_stats rows of the round (opp join is 1:1,
-- ~28 single-team rounds -> null opp). buy_type/round_won come from
-- gold_team_round_stats (prs has neither). Coverage signal =
-- event_state_capture_status (own.buy_type is equipment-derived and never null
-- on a present row, so own_buy_type='unknown' only on a team-row join miss).
-- opp_buy_type is the opponent team's buy. opponent_hltv_id/opponent_name are
-- derived from prs own-row team1/team2 columns so they populate even on null-opp
-- rounds. Page scopes the date + computes the buy x opp-buy matrix.
SELECT
  prs.match_id
, prs.map_partition
, prs.round_num
, (CASE WHEN (prs.round_num BETWEEN 1 AND 12) THEN 1 WHEN (prs.round_num BETWEEN 13 AND 24) THEN 2 WHEN (prs.round_num > 24) THEN 3 ELSE null END) half_number
, (CASE WHEN (prs.round_num IN (1, 13)) THEN 1 ELSE 0 END) is_pistol_round
, prs.match_date
, prs.match_datetime
, prs.event_name
, prs.map_name
, prs.player_hltv_id
, prs.player_steam_id
, prs.player_side
, COALESCE(prs.player_canonical_name, prs.player_name, concat('steam_', prs.player_steam_id)) player_name
, COALESCE(prs.player_team_hltv_id, own.team_hltv_id, -ABS(prs.player_team_id)) team_hltv_id
, COALESCE(own.team_canonical_name, own.team_clan_name) team_name
, (CASE WHEN prs.player_team_hltv_id = prs.team1_hltv_id THEN prs.team2_hltv_id WHEN prs.player_team_hltv_id = prs.team2_hltv_id THEN prs.team1_hltv_id ELSE null END) opponent_hltv_id
, (CASE WHEN prs.player_team_hltv_id = prs.team1_hltv_id THEN COALESCE(opp.team_canonical_name, prs.team2_name, concat('team_', prs.team2_hltv_id)) WHEN prs.player_team_hltv_id = prs.team2_hltv_id THEN COALESCE(opp.team_canonical_name, prs.team1_name, concat('team_', prs.team1_hltv_id)) ELSE null END) opponent_name
, COALESCE(own.buy_type, 'unknown') own_buy_type
, COALESCE(opp.buy_type, 'unknown') opp_buy_type
, own.round_won
, prs.start_equipment_value
, prs.start_money
, prs.kills
, prs.deaths
, prs.assists
, prs.damage_dealt
, prs.grenade_damage
, prs.has_kill
, prs.survived
, prs.opening_kill
, prs.opening_death
, prs.kast_round
, prs.multikill_class
, own.event_state_capture_status
FROM gold.gold_player_round_stats prs
LEFT JOIN gold.gold_team_round_stats own
  ON own.match_id = prs.match_id AND own.map_partition = prs.map_partition AND own.round_num = prs.round_num AND own.team_id = prs.player_team_id
LEFT JOIN gold.gold_team_round_stats opp
  -- keyed off own.team_id (NOT prs.player_team_id) to stay 1:1 even when player_team_id
  -- matches neither team in the round (per-map identity flicker) -> prevents opponent fan-out
  ON opp.match_id = prs.match_id AND opp.map_partition = prs.map_partition AND opp.round_num = prs.round_num AND opp.team_id <> own.team_id
