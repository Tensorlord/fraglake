-- upcoming_matches table (upcoming-match feed)
-- ==============================================================================
-- HLTV scheduled matches with both teams' HLTV ids, written by
-- cs_data_pipeline.upcoming_matches (CLI, and the hltv_upcoming_matches_postgres DAG).
-- One row per hltv_match_id; each run upserts the matches it read.
--
-- Apply with psql at deploy time:
--   psql "postgresql://<user>@<host>:<port>/cs_platform" -v ON_ERROR_STOP=1 -f 2026-12-10_upcoming_matches.sql
--
-- Idempotent/re-runnable: CREATE ... IF NOT EXISTS only. The fresh-install DDL in
-- silver/postgres_schema.sql is identical.

BEGIN;

CREATE TABLE IF NOT EXISTS hltv_metadata_bronze.upcoming_matches (
    hltv_match_id    INTEGER PRIMARY KEY,
    team1_hltv_id    INTEGER,
    team2_hltv_id    INTEGER,
    team1_name       TEXT NOT NULL,
    team2_name       TEXT NOT NULL,
    team1_id_source  TEXT CHECK (team1_id_source IN ('match_page_link', 'dim_teams_exact_name')),
    team2_id_source  TEXT CHECK (team2_id_source IN ('match_page_link', 'dim_teams_exact_name')),
    start_time       TIMESTAMPTZ NOT NULL,
    best_of          SMALLINT CHECK (best_of > 0),
    event_id         INTEGER,
    event_name       TEXT,
    match_url        TEXT NOT NULL,
    scraped_at       TIMESTAMPTZ NOT NULL,
    CHECK ((team1_hltv_id IS NULL) = (team1_id_source IS NULL)),
    CHECK ((team2_hltv_id IS NULL) = (team2_id_source IS NULL))
);
CREATE INDEX IF NOT EXISTS ix_upcoming_matches_start_time
    ON hltv_metadata_bronze.upcoming_matches (start_time);

COMMIT;
