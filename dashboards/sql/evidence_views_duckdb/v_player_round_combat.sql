create schema if not exists evidence_views;

-- Own-team tier bridge. LEFT JOIN onto gold.agent_team_rank_asof
-- (as-of interval on the player's OWN team identity, valid_from <= match_date <
-- valid_to) adds team_tier / team_world_rank without ever dropping a row -- a
-- team with no HLTV identity or no ranking snapshot at all resolves to
-- team_tier = 'unranked' (COALESCE fallback) rather than being filtered out by
-- the join. Aliased `rnk` (not `rank`) since `rank` is a SQL window-function
-- keyword -- safe in DuckDB but avoided here for Trino portability.
CREATE OR REPLACE VIEW evidence_views.v_player_round_combat AS
SELECT
  prs.match_id
, prs.match_key
, prs.map_partition
, prs.round_num
, (CASE WHEN (prs.round_num BETWEEN 1 AND 12) THEN 1 WHEN (prs.round_num BETWEEN 13 AND 24) THEN 2 WHEN (prs.round_num > 24) THEN 3 ELSE null END) half_number
, (CASE WHEN (prs.round_num BETWEEN 1 AND 12) THEN 'First half' WHEN (prs.round_num BETWEEN 13 AND 24) THEN 'Second half' WHEN (prs.round_num > 24) THEN 'Overtime' ELSE 'Unknown' END) half_label
, (CASE WHEN (prs.round_num IN (1, 13)) THEN 1 ELSE 0 END) is_pistol_round
, prs.match_date
, prs.match_datetime
, prs.map_name
, prs.event_key
, prs.event_name
, prs.player_steam_id
, prs.player_hltv_id
, COALESCE(prs.player_canonical_name, prs.player_name, concat('steam_', prs.player_steam_id)) player_name
, prs.player_identity_status
, prs.player_team_id team_id
, COALESCE(prs.player_team_hltv_id, tr.team_hltv_id) team_hltv_id
, COALESCE(prs.team_canonical_name, prs.player_clan_name, prs.clan_name, tr.team_name, concat('team_', prs.player_team_id)) team_name
, COALESCE(prs.team_canonical_name, tr.team_canonical_name) team_canonical_name
, prs.player_side
, tr.opponent_hltv_id
, tr.opponent_name
, COALESCE(rnk.rank_tier, 'unranked') team_tier
, rnk.world_rank team_world_rank
, prs.kills
, prs.deaths
, prs.assists
, prs.damage_dealt
, prs.damage_taken
, prs.team_damage_dealt
, prs.team_damage_taken
, prs.grenade_damage
, prs.enemy_flashes
, prs.enemy_flash_duration_seconds
, prs.has_kill
, prs.has_assist
, prs.survived
, prs.got_traded
, prs.kast_round
, prs.opening_kill
, prs.opening_death
, prs.multikill_class
, (CASE WHEN ((prs.kills >= 2) OR (prs.multikill_class IN ('2k', '3k', '4k', '5k'))) THEN 1 ELSE 0 END) has_multikill
, tr.round_won
, tr.round_result
, tr.buy_type
, tr.round_end_reason_name
, tr.objective
FROM
  (gold.gold_player_round_stats prs
LEFT JOIN evidence_views.v_team_round_combat tr ON ((tr.match_id = prs.match_id) AND (tr.map_partition = prs.map_partition) AND (tr.round_num = prs.round_num) AND (tr.team_id = prs.player_team_id)))
LEFT JOIN gold.agent_team_rank_asof rnk
  ON COALESCE(prs.player_team_hltv_id, tr.team_hltv_id) = rnk.hltv_team_id
 AND rnk.valid_from <= prs.match_date
 AND prs.match_date < rnk.valid_to
