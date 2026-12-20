create schema if not exists gold;

-- delta_scan layer view over the physical gold Delta table in OVH Object Storage.
-- Backs gold_powerbi.v_objective_events reference to gold.gold_objective_events.
CREATE OR REPLACE VIEW gold.gold_objective_events AS
SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold/gold_objective_events');
