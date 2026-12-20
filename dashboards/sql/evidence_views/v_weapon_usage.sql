create schema if not exists main.evidence_views;

CREATE OR REPLACE VIEW main.evidence_views.v_weapon_usage SECURITY DEFINER AS
-- Grain = match x map x round x player x weapon. team_hltv_id enriched from gold_player_round_stats (null on miss -> -ABS(wu.player_team_id) fallback from gold_weapon_usage). NO accuracy/hits/damage column exists -> kills_per_shot is the lethality proxy. Pistol rounds via is_pistol_round.
SELECT
  wu.match_id
, wu.map_partition
, wu.round_num
, (CASE WHEN (wu.round_num BETWEEN 1 AND 12) THEN 1 WHEN (wu.round_num BETWEEN 13 AND 24) THEN 2 WHEN (wu.round_num > 24) THEN 3 ELSE null END) half_number
, (CASE WHEN (wu.round_num IN (1, 13)) THEN 1 ELSE 0 END) is_pistol_round
, wu.match_date
, wu.match_datetime
, wu.event_name
, wu.map_name
, wu.player_steam_id
, wu.player_hltv_id
, COALESCE(prs.player_canonical_name, wu.player_name, concat('steam_', CAST(wu.player_steam_id AS varchar))) player_name
, COALESCE(prs.player_team_hltv_id, -ABS(wu.player_team_id)) team_hltv_id
, (CASE WHEN prs.player_team_hltv_id IS NOT NULL THEN 'hltv' ELSE 'transient_team_id' END) team_identity_source
, wu.player_side
, wu.weapon
, wu.weapon_class_name
, wu.shots_fired
, wu.kills
, wu.headshot_kills
, wu.kills_per_shot
, wu.headshot_rate
FROM
  (main.gold.gold_weapon_usage wu
LEFT JOIN main.gold.gold_player_round_stats prs
  ON prs.match_id = wu.match_id AND prs.map_partition = wu.map_partition AND prs.round_num = wu.round_num AND prs.player_steam_id = wu.player_steam_id)
