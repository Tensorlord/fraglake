-- =============================================================================
-- player_strength_rating_history_materialized.sql
-- -----------------------------------------------------------------------------
-- Refreshes the stable published player strength rating history relation.
--
-- Final relation:
--   ${target_relation}
--
-- Publish input relation:
--   ${publish_input_relation}
--
-- Publish contract:
--   player_strength_rating.publish.prepare_published_player_strength_history(...)
--
-- Refresh strategy:
--   1. Build a staging CTAS table from the publish input relation emitted by the
--      Python rating-history publisher.
--   2. Replace the stable published relation from the staging table.
--   3. Drop the staging CTAS table.
--
-- The final published relation intentionally keeps only the scalar history
-- columns consumed by dashboard/current and ML as-of views so the Trino contract
-- remains stable and straightforward to materialize from Python-produced rows.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS ${schema_name};

CREATE OR REPLACE TABLE ${refresh_relation} AS
SELECT
    CAST(rating_version AS VARCHAR) AS rating_version,
    CAST(config_hash AS VARCHAR) AS config_hash,
    CAST(match_id AS VARCHAR) AS match_id,
    CAST(match_key AS VARCHAR) AS match_key,
    CAST(match_date AS DATE) AS match_date,
    CAST(match_datetime AS TIMESTAMP WITH TIME ZONE) AS match_datetime,
    CAST(event_key AS VARCHAR) AS event_key,
    CAST(event_name AS VARCHAR) AS event_name,
    CAST(player_steam_id AS VARCHAR) AS player_steam_id,
    CAST(player_hltv_id AS BIGINT) AS player_hltv_id,
    CAST(player_canonical_name AS VARCHAR) AS player_canonical_name,
    CAST(player_identity_status AS VARCHAR) AS player_identity_status,
    CAST(player_name AS VARCHAR) AS player_name,
    CAST(component AS VARCHAR) AS component,
    CAST(mu AS DOUBLE) AS mu,
    CAST(sigma AS DOUBLE) AS sigma,
    CAST(dashboard_rating AS DOUBLE) AS dashboard_rating,
    CAST(dashboard_uncertainty AS DOUBLE) AS dashboard_uncertainty,
    CAST(conservative_rating AS DOUBLE) AS conservative_rating,
    CAST(history_depth AS BIGINT) AS history_depth,
    CAST(observation_count AS DOUBLE) AS observation_count,
    CAST(days_since_update AS DOUBLE) AS days_since_update,
    CAST(is_provisional AS BOOLEAN) AS is_provisional,
    CAST(last_update_match_datetime AS TIMESTAMP WITH TIME ZONE) AS last_update_match_datetime,
    CAST(source_map_count AS BIGINT) AS source_map_count,
    CAST(source_snapshot_row_count AS BIGINT) AS source_snapshot_row_count
FROM ${publish_input_relation};

CREATE OR REPLACE TABLE ${target_relation} AS
SELECT *
FROM ${refresh_relation};

DROP TABLE IF EXISTS ${refresh_relation};
