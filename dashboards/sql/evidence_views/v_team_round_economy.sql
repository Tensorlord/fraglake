create schema if not exists main.evidence_views;

CREATE OR REPLACE VIEW main.evidence_views.v_team_round_economy SECURITY DEFINER AS
-- Grain = team x round (one per gold_economy_round row). round_won/team_hltv_id from gold_team_round_stats
-- (er<->tr is 1:1, verified). buy_type/opp_buy_type kept NULL (money-derived) so the page can compute a
-- coverage% tile; a known Apr-2026 buy-null window is being backfilled upstream.
-- opp = the other team's economy_round row (1:1, exactly 2 team rows per match/map/round).
-- tr_opp = gold_team_round_stats for the opponent row; both opponent identity AND opp_buy_type are
-- bound to the same opp row so they are always consistent. Single-team rounds: opp/tr_opp NULL → opponent_* NULL.
-- Identity filter (shipped earlier): rows are pre-filtered to WHERE tr.team_hltv_id > 0 (resolved
-- HLTV teams only); no COALESCE(team_hltv_id, -abs(team_id)) synthetic-id fallback is applied here.
SELECT
  er.match_id
, er.map_partition
, er.round_num
, (CASE WHEN (er.round_num BETWEEN 1 AND 12) THEN 1 WHEN (er.round_num BETWEEN 13 AND 24) THEN 2 WHEN (er.round_num > 24) THEN 3 ELSE null END) half_number
, (CASE WHEN (er.round_num IN (1, 13)) THEN 1 ELSE 0 END) is_pistol_round
, er.match_date
, er.match_datetime
, er.event_name
, er.map_name
, tr.team_hltv_id
, COALESCE(tr.team_canonical_name, tr.team_clan_name, er.clan_name, concat('team_', CAST(er.team_id AS varchar))) team_name
, tr.team_side
, tr_opp.team_hltv_id opponent_hltv_id
, COALESCE(tr_opp.team_canonical_name, tr_opp.team_clan_name, opp.clan_name, concat('team_', CAST(opp.team_id AS varchar))) opponent_name
, er.buy_type
, opp.buy_type opp_buy_type
, tr.round_won
, er.freeze_start_money
, er.freeze_end_money
, er.freeze_start_equipment_value
, er.freeze_end_equipment_value
, er.event_state_capture_status
FROM
  main.gold.gold_economy_round er
JOIN main.gold.gold_team_round_stats tr
  ON tr.match_id = er.match_id AND tr.map_partition = er.map_partition AND tr.round_num = er.round_num AND tr.team_id = er.team_id
LEFT JOIN main.gold.gold_economy_round opp
  ON opp.match_id = er.match_id AND opp.map_partition = er.map_partition AND opp.round_num = er.round_num AND opp.team_id <> er.team_id
LEFT JOIN main.gold.gold_team_round_stats tr_opp
  ON tr_opp.match_id = er.match_id AND tr_opp.map_partition = er.map_partition AND tr_opp.round_num = er.round_num AND tr_opp.team_id = opp.team_id
WHERE tr.team_hltv_id > 0
