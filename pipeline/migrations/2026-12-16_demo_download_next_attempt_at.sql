-- fact_demo_download_status.next_attempt_at
-- ==============================================================================
-- Earliest time at which a downloader may try a match's demo archive again, so
-- that a retry after a transient failure can wait. NULL: no wait is set.
--
-- Apply with psql at deploy time:
--   psql "postgresql://<user>@<host>:<port>/cs_platform" -v ON_ERROR_STOP=1 -f 2026-12-16_demo_download_next_attempt_at.sql
--
-- Additive and idempotent/re-runnable: ADD COLUMN IF NOT EXISTS of a nullable
-- column without a default, so existing rows are not rewritten and get NULL.
-- The fresh-install DDL in silver/postgres_schema.sql declares the same column.

BEGIN;

ALTER TABLE hltv_metadata_bronze.fact_demo_download_status
    ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ;

COMMIT;
