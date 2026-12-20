create schema if not exists main.agent;

-- Opponent-tier bridge. LEFT JOIN onto agent_team_rank_asof
-- (as-of interval on opponent_hltv_id, valid_from <= match_date < valid_to)
-- adds opponent_tier / opponent_world_rank without ever dropping a row -- a
-- team with no HLTV opponent identity or no ranking snapshot at all resolves
-- to opponent_tier = 'unranked' (COALESCE fallback) rather than being
-- filtered out by the join. Aliased `rnk` (not `rank`) since `rank` is a SQL
-- window-function keyword -- safe in DuckDB but avoided here for Trino
-- portability.
CREATE OR REPLACE VIEW main.agent.agent_team_round SECURITY DEFINER AS
SELECT
  tr.*
, COALESCE(rnk.rank_tier, 'unranked') opponent_tier
, rnk.world_rank opponent_world_rank
FROM main.evidence_views.v_team_round_combat tr
LEFT JOIN main.gold.agent_team_rank_asof rnk
  ON tr.opponent_hltv_id = rnk.hltv_team_id
 AND rnk.valid_from <= tr.match_date
 AND tr.match_date < rnk.valid_to
