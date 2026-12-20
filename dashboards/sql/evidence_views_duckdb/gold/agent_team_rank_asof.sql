create schema if not exists gold;

-- delta_scan layer view over the physical gold Delta table in OVH Object Storage.
-- Backs dashboards/sql/agent_views/agent_team_round.sql +
-- dashboards/sql/agent_views/agent_team_map.sql references to
-- gold.agent_team_rank_asof.
CREATE OR REPLACE VIEW gold.agent_team_rank_asof AS
SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold/agent_team_rank_asof');
