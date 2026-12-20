create schema if not exists gold_ml;

-- delta_scan layer view over the physical gold_ml Delta table in OVH Object Storage.
-- gold_ml-GATED: the sniper feature marts are NOT materialized in the OVH
-- Object Storage bucket (no warehouse/gold_ml/* prefix exists as of this port). This base view
-- and the two v_sniper_* consumers are excluded from the default health-check
-- bootstrap replay (see bootstrap_manifest.json "gold_ml_gated": true) and only
-- become live once the gold_ml sniper marts are published.
CREATE OR REPLACE VIEW gold_ml.gold_sniper_recent_form_l5_maps AS
SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold_ml/gold_sniper_recent_form_l5_maps');
