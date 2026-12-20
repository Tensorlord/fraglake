create schema if not exists main.evidence_views;

CREATE OR REPLACE VIEW main.evidence_views.v_player_match_summary SECURITY DEFINER AS
-- Grain = player x map. Stable identity key = player_steam_id (per-map identity flicker — display via player_hltv_id/player_name). Window/percentile logic is page-side.
SELECT
  s.match_id
, s.map_partition
, s.match_key
, s.match_date
, s.match_datetime
, s.map_name
, s.event_name
, s.team1_hltv_id
, s.team2_hltv_id
, s.team1_name
, s.team2_name
, s.player_steam_id
, s.player_hltv_id
, s.player_team_hltv_id
, s.player_team_id
, s.player_identity_status
, COALESCE(s.player_canonical_name, s.player_name, concat('steam_', cast(s.player_steam_id as varchar))) player_name
, s.player_team_hltv_id source_player_team_hltv_id
, COALESCE(s.player_team_hltv_id, -ABS(s.player_team_id)) team_hltv_id
, COALESCE(s.player_clan_name, s.clan_name, concat('team_', CAST(s.player_team_id AS varchar))) team_name
-- opponent_* is NULL when player_team_hltv_id has no HLTV id (non-HLTV teams); same rows HLTV-keyed pages exclude
, (CASE WHEN (s.player_team_hltv_id = s.team1_hltv_id) THEN s.team2_hltv_id WHEN (s.player_team_hltv_id = s.team2_hltv_id) THEN s.team1_hltv_id ELSE null END) opponent_hltv_id
, (CASE WHEN (s.player_team_hltv_id = s.team1_hltv_id) THEN s.team2_name WHEN (s.player_team_hltv_id = s.team2_hltv_id) THEN s.team1_name ELSE null END) opponent_name
, s.rounds_played
, s.rounds_won
, s.kills
, s.deaths
, s.assists
, s.damage_dealt
, s.damage_taken
, s.kast_rounds
, s.survived_rounds
, s.got_traded_rounds
, s.opening_kills
, s.opening_deaths
, s.opening_duel_attempts
, s.grenade_damage
, s.flash_assists
, s.flashes_thrown
, s.enemy_flashes
, s.enemy_flash_duration_seconds
, s.total_utility_actions
, s.rounds_2k
, s.rounds_3k
, s.rounds_4k
, s.rounds_5k
, s.adr
, s.kast_rate
, s.kdr_ratio
, s.opening_duel_success_rate
, s.multikill_round_rate
FROM
  main.gold.gold_match_player_summary s
