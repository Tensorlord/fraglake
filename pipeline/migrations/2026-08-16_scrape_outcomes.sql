-- Persistent scrape_outcomes tracking table (HLTV matches pipeline)
-- ==============================================================================
-- Part of the HLTV matches pipeline robustness work: a persistent table that
-- records the outcome of every match scrape attempt so later tasks can:
--   * skip matches that are terminal-FAILURE permanents (no_demo | forfeited |
--     failed_permanent; success rows are permanent but must NOT be skipped --
--     a success row without a dim_matches row re-scrapes and self-heals), and
--   * retry transient failures (failed_transient) on a day ladder
--     (HLTV_RETRY_LADDER_DAYS, default [1, 2, 4]).
--
-- Apply with psql at deploy time:
--   psql "postgresql://<user>@<host>:<port>/cs_platform" -v ON_ERROR_STOP=1 -f 2026-08-16_scrape_outcomes.sql
--
-- Idempotent/re-runnable by construction (plan C1, approved):
--   * CREATE TABLE IF NOT EXISTS / CREATE INDEX IF NOT EXISTS are no-ops on a
--     re-run, and the fresh-install DDL in silver/postgres_schema.sql is
--     identical, so the two can never drift.

BEGIN;

CREATE TABLE IF NOT EXISTS hltv_metadata_bronze.scrape_outcomes (
    hltv_match_id    INTEGER PRIMARY KEY,
    outcome          TEXT NOT NULL,              -- success | no_demo | forfeited | failed_transient | failed_permanent
    attempts         INT NOT NULL DEFAULT 0,
    match_date       DATE,
    match_datetime   TIMESTAMP,                  -- matches dim_matches.match_datetime (timestamp without tz)
    permanent        BOOLEAN NOT NULL DEFAULT FALSE,
    next_attempt_at  TIMESTAMPTZ,
    last_error       TEXT,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS ix_scrape_outcomes_due
    ON hltv_metadata_bronze.scrape_outcomes (permanent, next_attempt_at);
CREATE INDEX IF NOT EXISTS ix_scrape_outcomes_ladder
    ON hltv_metadata_bronze.scrape_outcomes (outcome, next_attempt_at);

COMMIT;
