-- bridge_team_coaches.is_benched
-- ==============================================================================
-- Marks a coach membership period during which the coach is benched, as
-- bridge_team_players.is_benched does for players. The coach features of
-- ml/map_prediction_model/02_map1_training_features.sql leave such periods out,
-- so apply this file before that one.
--
-- Apply with psql at deploy time, as the owner of the table:
--   psql "postgresql://<user>@<host>:<port>/cs_platform" -v ON_ERROR_STOP=1 -f 2026-12-17_coach_bench_status.sql
--
-- Additive and idempotent/re-runnable: ADD COLUMN IF NOT EXISTS with a constant
-- default, so existing rows are not rewritten and read FALSE. The fresh-install
-- DDL in silver/postgres_schema.sql declares the same column.

BEGIN;

ALTER TABLE hltv_metadata_bronze.bridge_team_coaches
    ADD COLUMN IF NOT EXISTS is_benched BOOLEAN NOT NULL DEFAULT FALSE;

COMMIT;
