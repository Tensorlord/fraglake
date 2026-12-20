create schema if not exists main.evidence_views;

CREATE OR REPLACE VIEW main.evidence_views.v_team_match_summary SECURITY DEFINER AS
-- Grain = team x map x side-stint. To roll up to MAP level, GROUP BY (match_id, map_partition, team_id)
-- — team_id is the only key with exactly 2 teams per map; the fallback team_hltv_id fractures ~885 maps
-- into 3-4 synthetic ids (per-map identity flicker). Attach a stable display team_hltv_id via
-- max_by(team_hltv_id, match_datetime) AFTER the team_id rollup.
-- Never GROUP BY the fallback team_hltv_id.
-- Identity filter (shipped earlier): rows are pre-filtered to WHERE team_hltv_id > 0 (resolved
-- HLTV teams only); unresolved teams are dropped entirely rather than assigned a synthetic
-- COALESCE(team_hltv_id, -abs(team_id)) fallback id. This is separate from the map-level ROLLUP
-- guidance above (team_id vs team_hltv_id for GROUP BY) — do not conflate the two.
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
, s.team_identity_key
, s.team_canonical_name
, s.team_identity_status
, s.team_id
, s.team_side
, s.team_clan_name
, s.side_stint_number
, s.start_round_num
, s.end_round_num
, s.team_hltv_id source_team_hltv_id
, s.team_hltv_id
, COALESCE(s.team_canonical_name, s.team_clan_name, concat('team_', CAST(s.team_id AS varchar))) team_name
, (CASE WHEN (s.team_hltv_id = s.team1_hltv_id) THEN s.team2_hltv_id WHEN (s.team_hltv_id = s.team2_hltv_id) THEN s.team1_hltv_id ELSE null END) opponent_hltv_id
, (CASE WHEN (s.team_hltv_id = s.team1_hltv_id) THEN s.team2_name WHEN (s.team_hltv_id = s.team2_hltv_id) THEN s.team1_name ELSE null END) opponent_name
, s.rounds_played
, s.rounds_won
, s.rounds_lost
, s.kills
, s.deaths
, s.trade_kills
, s.damage_dealt
, s.team_damage
, s.plants
, s.defuse_attempts
, s.successful_defuses
, s.opening_kills
, s.opening_kills_from_events
, s.rounds_won_after_opening_kill
, s.eco_rounds
, s.eco_round_wins
, s.force_rounds
, s.force_round_wins
, s.full_rounds
, s.full_round_wins
, s.round_win_rate
, s.trade_efficiency
, s.opening_kill_conversion_rate
, s.eco_round_win_rate
, s.force_round_win_rate
, s.full_round_win_rate
, s.defuse_success_rate
FROM
  main.gold.gold_match_team_summary s
WHERE s.team_hltv_id > 0
