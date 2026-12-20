create schema if not exists gold_ml;

-- delta_scan layer view over the physical gold_ml Delta table in OVH Object Storage.
-- gold_ml-GATED (see gold_sniper_recent_form_l5_maps.sql): excluded from the
-- default health-check bootstrap until warehouse/gold_ml/* is materialized.
CREATE OR REPLACE VIEW gold_ml.gold_sniper_map_specific_form_prev_maps AS
SELECT * FROM delta_scan('s3://${OVH_S3_BUCKET}/warehouse/gold_ml/gold_sniper_map_specific_form_prev_maps');
