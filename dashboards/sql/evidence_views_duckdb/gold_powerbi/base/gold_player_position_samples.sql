create schema if not exists gold;

-- delta_scan layer view over the physical gold Delta table in OVH Object Storage.
-- Backs gold_powerbi + semantic-contract references to gold.gold_player_position_samples.
-- (Extends the gold delta_scan layer. Not referenced by the evidence_views
--  family, so it lives under the gold_powerbi port rather than the frozen gold/ layer.)
CREATE OR REPLACE VIEW gold.gold_player_position_samples AS
SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold/gold_player_position_samples');
