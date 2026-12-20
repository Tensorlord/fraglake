create schema if not exists main.agent;

-- Opponent-tier bridge. LEFT JOIN onto agent_team_rank_asof
-- (as-of interval on opponent_hltv_id, valid_from <= match_date < valid_to)
-- adds opponent_tier / opponent_world_rank without ever dropping a row -- a
-- team with no HLTV opponent identity (e.g. the ~8.65% team-identity-flicker
-- maps, where opponent_hltv_id is NULLed upstream) or no ranking snapshot at
-- all resolves to opponent_tier = 'unranked' (COALESCE fallback) rather than
-- being filtered out by the join. Aliased `rnk` (not `rank`) since `rank` is
-- a SQL window-function keyword -- safe in DuckDB but avoided here for
-- Trino portability.
CREATE OR REPLACE VIEW main.agent.agent_team_map SECURITY DEFINER AS
SELECT
  tm.*
, COALESCE(rnk.rank_tier, 'unranked') opponent_tier
, rnk.world_rank opponent_world_rank
FROM main.evidence_views.v_team_map_outcome tm
LEFT JOIN main.gold.agent_team_rank_asof rnk
  ON tm.opponent_hltv_id = rnk.hltv_team_id
 AND rnk.valid_from <= tm.match_date
 AND tm.match_date < rnk.valid_to
