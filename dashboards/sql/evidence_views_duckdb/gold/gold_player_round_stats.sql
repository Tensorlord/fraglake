create schema if not exists gold;

-- delta_scan layer view over the physical gold Delta table in OVH Object Storage.
-- Backs dashboards/sql/evidence_views_duckdb/*.sql references to gold.gold_player_round_stats.
CREATE OR REPLACE VIEW gold.gold_player_round_stats AS
SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold/gold_player_round_stats');
