create schema if not exists main.evidence_views;

CREATE OR REPLACE VIEW main.evidence_views.v_team_trades SECURITY DEFINER AS
-- Grain = one trade event; unique key = (match_id,map_partition,round_num,trade_event_key,death_event_key)
-- (trade_event_key alone is NOT unique — pages must count rows, not distinct trade_event_key).
-- team_hltv_id = the trade-killer team, joined via gold_team_round_stats on team_id = trade_killer_team_id.
-- Feeds the trade-speed (instant/fast/late) distribution; trade-kill share & refrag efficiency come from
-- v_team_round_combat, not here.
-- Identity filter (shipped earlier): rows are pre-filtered to WHERE tr.team_hltv_id > 0 (resolved
-- HLTV teams only); no COALESCE(team_hltv_id, -abs(...)) synthetic-id fallback is applied here.
SELECT
  gt.match_id
, gt.map_partition
, gt.round_num
, (CASE WHEN gt.round_num BETWEEN 1 AND 12 THEN 1 WHEN gt.round_num BETWEEN 13 AND 24 THEN 2 WHEN gt.round_num > 24 THEN 3 ELSE null END) half_number
, (CASE WHEN gt.round_num BETWEEN 1 AND 12 THEN 'First half' WHEN gt.round_num BETWEEN 13 AND 24 THEN 'Second half' WHEN gt.round_num > 24 THEN 'Overtime' ELSE 'Unknown' END) half_label
, (CASE WHEN gt.round_num IN (1, 13) THEN 1 ELSE 0 END) is_pistol_round
, gt.match_date
, gt.match_datetime
, gt.event_name
, gt.map_name
, gt.trade_event_key
, gt.death_event_key
, tr.team_hltv_id
, gt.trade_killer_side
, gt.trade_speed_bucket
, gt.time_to_trade_seconds
, gt.trade_weapon
, (CASE WHEN gt.trade_is_headshot THEN 1 ELSE 0 END) trade_is_headshot
FROM
  main.gold.gold_trades gt
LEFT JOIN main.gold.gold_team_round_stats tr
  ON tr.match_id = gt.match_id
  AND tr.map_partition = gt.map_partition
  AND tr.round_num = gt.round_num
  AND tr.team_id = gt.trade_killer_team_id
WHERE tr.team_hltv_id > 0
