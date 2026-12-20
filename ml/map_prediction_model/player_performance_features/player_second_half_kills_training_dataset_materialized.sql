-- =============================================================================
-- player_second_half_kills_training_dataset_materialized.sql
-- -----------------------------------------------------------------------------
-- Refreshes the stable Trino cache table for player_second_half_kills_v1.
--
-- Final relation:
--   hltv_ml.player_second_half_kills_training_dataset_materialized
--
-- Source of truth:
--   hltv_ml.v_player_second_half_kills_training_dataset
--
-- Refresh strategy:
--   1. Build a staging CTAS table from the approved final view.
--   2. Drop the previous stable table.
--   3. Rename the staging table into the stable relation name.
--
-- The CTAS SELECT intentionally reads only the approved final view so the cache
-- relation preserves the public column contract and final player-map halftime
-- grain without duplicating the feature algorithm here.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE TABLE hltv_ml.player_second_half_kills_training_dataset_materialized__refresh AS
SELECT *
FROM hltv_ml.v_player_second_half_kills_training_dataset;

CREATE OR REPLACE TABLE hltv_ml.player_second_half_kills_training_dataset_materialized AS
SELECT *
FROM hltv_ml.player_second_half_kills_training_dataset_materialized__refresh;

DROP TABLE IF EXISTS hltv_ml.player_second_half_kills_training_dataset_materialized__refresh;
