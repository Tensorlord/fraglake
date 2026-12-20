create schema if not exists evidence_views;

CREATE OR REPLACE VIEW evidence_views.v_clutch_events AS
-- Grain = one clutch event (match,map,round,clutch_stage_number). player_hltv_id enriched from gold_player_round_stats, ~1.5% null on join miss -> fall back to player_steam_id. Player leaderboards MUST gate clutcher_player_resolved = 1.
SELECT
  ce.match_id
, ce.map_partition
, ce.round_num
, ce.clutch_stage_number
, (CASE WHEN (ce.round_num BETWEEN 1 AND 12) THEN 1 WHEN (ce.round_num BETWEEN 13 AND 24) THEN 2 WHEN (ce.round_num > 24) THEN 3 ELSE null END) half_number
, ce.match_date
, ce.match_datetime
, ce.event_name
, ce.map_name
, ce.player_steam_id
, prs.player_hltv_id
, COALESCE(prs.player_canonical_name, ce.player_name, concat('steam_', ce.player_steam_id)) player_name
, COALESCE(prs.player_team_hltv_id, -ABS(ce.player_team_id)) team_hltv_id -- fallback uses ce.player_team_id (present on every clutch row) so a synthetic id is produced even on the ~1.5% prs join-miss
, COALESCE(ce.team_canonical_name, ce.clan_name, ce.player_clan_name, concat('team_', ce.player_team_id)) team_name
, ce.clutch_team_side
, ce.opponents_alive
, ce.clutch_state_label
, ce.opponent_side
, ce.clutch_win
, ce.clutcher_player_resolved
, ce.clutch_start_round_time_from_freeze_end
, ce.winner_team_id
, ce.round_end_reason_name
FROM
  (gold.gold_clutch_events ce
LEFT JOIN gold.gold_player_round_stats prs
  ON prs.match_id = ce.match_id
 AND prs.map_partition = ce.map_partition
 AND prs.round_num = ce.round_num
 AND prs.player_steam_id = ce.player_steam_id)
