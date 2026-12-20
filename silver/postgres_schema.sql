-- =============================================================================
-- HLTV Metadata Bronze Schema (PostgreSQL, platform database cs_platform)
-- Based on hltv_metadata_bronze, aligned with agreed refactor decisions.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_metadata_bronze;
SET search_path TO hltv_metadata_bronze;

-- =============================================================================
-- DIMENSIONS
-- =============================================================================

-- -----------------------------------------------------------------------------
-- dim_date (unchanged)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL,

    year SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name VARCHAR(20) NOT NULL,
    week_of_year SMALLINT NOT NULL,
    day_of_month SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    day_name VARCHAR(20) NOT NULL,

    is_weekend BOOLEAN NOT NULL,

    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE dim_date IS 'Date dimension for time-based analysis';
COMMENT ON COLUMN dim_date.date_key IS 'YYYYMMDD format, e.g., 20240315';
COMMENT ON COLUMN dim_date.day_of_week IS '1=Monday, 7=Sunday';

-- -----------------------------------------------------------------------------
-- dim_teams (REFAC: SCD Type 1; no roster/coaches here)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_teams (
    team_key BIGSERIAL PRIMARY KEY,
    hltv_team_id INTEGER NOT NULL UNIQUE,

    team_name VARCHAR(200) NOT NULL,

    country_name VARCHAR(100),
    region VARCHAR(50),

    twitter_url TEXT,
    facebook_url TEXT,
    instagram_url TEXT,
    hltv_team_url TEXT,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE dim_teams IS 'HLTV team profile dimension (SCD Type 1). No roster/coaches. Membership history lives in bridge tables.';
COMMENT ON COLUMN dim_teams.hltv_team_id IS 'Natural key from HLTV - identifies the team entity';

CREATE INDEX IF NOT EXISTS idx_dim_teams_hltv_team_id ON dim_teams(hltv_team_id);

-- -----------------------------------------------------------------------------
-- dim_players (REFAC: SCD Type 1; no team/status here)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_players (
    player_key BIGSERIAL PRIMARY KEY,
    hltv_player_id INTEGER NOT NULL UNIQUE,

    nickname VARCHAR(100) NOT NULL,
    first_name VARCHAR(100),
    last_name VARCHAR(100),

    country_name VARCHAR(100),

    twitter_url TEXT,
    twitch_url TEXT,
    instagram_url TEXT,
    youtube_url TEXT,
    faceit_url TEXT,
    hltv_player_url TEXT,

    -- Non-analytical profile flag (Type 1)
    is_retired BOOLEAN NOT NULL DEFAULT FALSE,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE dim_players IS 'HLTV player profile dimension (SCD Type 1). Team membership and bench/loan status live in bridge_team_players.';
COMMENT ON COLUMN dim_players.hltv_player_id IS 'Natural key from HLTV - identifies the player entity';

CREATE INDEX IF NOT EXISTS idx_dim_players_hltv_player_id ON dim_players(hltv_player_id);

-- -----------------------------------------------------------------------------
-- dim_coaches (REFAC: SCD Type 1; no current team here)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_coaches (
    coach_key BIGSERIAL PRIMARY KEY,
    hltv_coach_id INTEGER NOT NULL UNIQUE,

    coach_name VARCHAR(200) NOT NULL,
    country_name VARCHAR(100),

    hltv_coach_url TEXT,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE dim_coaches IS 'HLTV coach profile dimension (SCD Type 1). Coach-team history lives in bridge_team_coaches.';
COMMENT ON COLUMN dim_coaches.hltv_coach_id IS 'Natural key from HLTV - identifies the coach entity';

CREATE INDEX IF NOT EXISTS idx_dim_coaches_hltv_coach_id ON dim_coaches(hltv_coach_id);

-- -----------------------------------------------------------------------------
-- dim_events (mostly unchanged)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_events (
    event_key BIGSERIAL PRIMARY KEY,
    hltv_event_id INTEGER NOT NULL UNIQUE,
    event_name VARCHAR(300) NOT NULL,
    start_date DATE,
    end_date DATE,
    hltv_event_url TEXT,
    prize_pool_text VARCHAR(100),
    prize_pool_usd NUMERIC(12,2),
    prize_currency VARCHAR(10),
    teams_count INTEGER,
    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE dim_events IS 'HLTV events/tournaments dimension';

-- -----------------------------------------------------------------------------
-- dim_event_stages (unchanged)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_event_stages (
    event_stage_key BIGSERIAL PRIMARY KEY,

    event_key BIGINT NOT NULL REFERENCES dim_events(event_key),
    hltv_event_id INTEGER NOT NULL,
    event_name VARCHAR(300),

    stage_name VARCHAR(500) NOT NULL,
    stage_order INTEGER,
    format_text VARCHAR(500),

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE dim_event_stages IS 'Event stages - Group Stage, Playoffs, etc.';

-- -----------------------------------------------------------------------------
-- dim_matches (kept, but you can later harden FKs to dim_teams if desired)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_matches (
    match_key BIGSERIAL PRIMARY KEY,
    hltv_match_id INTEGER NOT NULL UNIQUE,

    match_date_key INTEGER NOT NULL,
    match_datetime TIMESTAMP NOT NULL,

    event_key BIGINT REFERENCES dim_events(event_key),
    event_name VARCHAR(300),

    best_of INTEGER,
    match_format VARCHAR(20),

    -- Teams (denormalized snapshot at match time)
    team1_key BIGINT,
    team2_key BIGINT,
    team1_name VARCHAR(200),
    team2_name VARCHAR(200),
    team1_hltv_id INTEGER,
    team2_hltv_id INTEGER,

    winner_team_key BIGINT,
    winner_team_hltv_id INTEGER,
    team1_score INTEGER,
    team2_score INTEGER,

    maps_played TEXT[],

    hltv_match_url TEXT,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE dim_matches IS 'HLTV match metadata (bronze schema). Team membership history is handled via bridge tables.';
COMMENT ON COLUMN dim_matches.hltv_match_id IS 'Use this to join demo-related facts';

CREATE INDEX IF NOT EXISTS idx_dim_matches_date ON dim_matches(match_datetime);
CREATE INDEX IF NOT EXISTS idx_dim_matches_event ON dim_matches(event_key);

-- =============================================================================
-- BRIDGE / EVENT TABLES (SOURCE OF TRUTH FOR MEMBERSHIP)
-- =============================================================================

-- -----------------------------------------------------------------------------
-- bridge_team_players (REFAC: membership + bench/loan status)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bridge_team_players (
    team_player_key BIGSERIAL PRIMARY KEY,

    team_key BIGINT,
    player_key BIGINT NOT NULL,

    -- Natural keys (denormalized, useful for idempotency/debug)
    hltv_team_id INTEGER,
    hltv_player_id INTEGER NOT NULL,
    team_name VARCHAR(200),
    player_nickname VARCHAR(100),

    -- Membership period
    start_date DATE NOT NULL,
    end_date DATE,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,

    -- Membership statuses
    is_on_loan BOOLEAN NOT NULL DEFAULT FALSE,
    is_benched BOOLEAN NOT NULL DEFAULT FALSE,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uk_bridge_team_players UNIQUE (team_key, player_key, start_date),
    CONSTRAINT ck_bridge_team_players_dates CHECK (end_date IS NULL OR end_date >= start_date)
);

COMMENT ON TABLE bridge_team_players IS 'Player-team membership history (event/period table). Source of truth for roster membership and bench/loan status.';

CREATE INDEX IF NOT EXISTS idx_bridge_team_players_team_active
    ON bridge_team_players(hltv_team_id, is_active) WHERE is_active = TRUE;

CREATE INDEX IF NOT EXISTS idx_bridge_team_players_player_dates
    ON bridge_team_players(player_key, start_date, end_date);

-- Optional, but recommended if you want to enforce at most one active membership per player:
CREATE UNIQUE INDEX IF NOT EXISTS uk_bridge_team_players_one_active_per_player
    ON bridge_team_players(player_key) WHERE is_active = TRUE;

ALTER TABLE hltv_metadata_bronze.bridge_team_players
    DROP CONSTRAINT IF EXISTS uk_bridge_team_players;

-- 3) replace it with a unique index that treats a NULL team as a single value (sentinel),
--    i.e. one entry per (player_key, start_date, team) even when team is NULL
CREATE UNIQUE INDEX IF NOT EXISTS uk_bridge_team_players_player_start_team
ON hltv_metadata_bronze.bridge_team_players (
    player_key,
    start_date,
    COALESCE(hltv_team_id, -1)
);

-- 4) (optional) keep the existing "one active per player" index; it is still correct with a NULL team.
--    Create it if it does not exist yet:
CREATE UNIQUE INDEX IF NOT EXISTS uk_bridge_team_players_one_active_per_player
    ON hltv_metadata_bronze.bridge_team_players(player_key)
    WHERE is_active = TRUE;

-- -----------------------------------------------------------------------------
-- bridge_team_coaches (REFAC: allow NULL team for "no team" periods)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bridge_team_coaches (
    team_coach_key BIGSERIAL PRIMARY KEY,

    team_key BIGINT,
    coach_key BIGINT NOT NULL,

    hltv_team_id INTEGER,
    hltv_coach_id INTEGER NOT NULL,
    team_name VARCHAR(200),
    coach_name VARCHAR(200),

    start_date DATE NOT NULL,
    end_date DATE,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,

    -- Membership statuses
    is_benched BOOLEAN NOT NULL DEFAULT FALSE,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uk_bridge_team_coaches UNIQUE (team_key, coach_key, start_date),
    CONSTRAINT ck_bridge_team_coaches_dates CHECK (end_date IS NULL OR end_date >= start_date)
);

COMMENT ON TABLE bridge_team_coaches IS 'Coach-team membership history (event/period table). Source of truth for coach assignment over time and bench status.';

CREATE INDEX IF NOT EXISTS idx_bridge_team_coaches_team_active
    ON bridge_team_coaches(hltv_team_id, is_active) WHERE is_active = TRUE;

CREATE INDEX IF NOT EXISTS idx_bridge_team_coaches_coach_dates
    ON bridge_team_coaches(coach_key, start_date, end_date);

-- Allow NULL team while keeping idempotency with a NULL-safe unique index
ALTER TABLE hltv_metadata_bronze.bridge_team_coaches
    DROP CONSTRAINT IF EXISTS uk_bridge_team_coaches;

CREATE UNIQUE INDEX IF NOT EXISTS uk_bridge_team_coaches_coach_start_team
ON hltv_metadata_bronze.bridge_team_coaches (
    coach_key,
    start_date,
    COALESCE(hltv_team_id, -1)
);

-- =============================================================================
-- FACT TABLES
-- =============================================================================

-- -----------------------------------------------------------------------------
-- fact_transfers (unchanged)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_transfers (
    transfer_key BIGSERIAL PRIMARY KEY,

    transfer_date_key INTEGER NOT NULL,
    transfer_date DATE NOT NULL,
    transfer_timestamp TIMESTAMP,

    player_key BIGINT,
    hltv_player_id INTEGER,
    player_nickname VARCHAR(100),
    player_full_name TEXT,
    player_first_name VARCHAR(100),
    player_last_name VARCHAR(100),

    source_team_key BIGINT,
    source_team_hltv_id INTEGER,
    source_team_name VARCHAR(200),
    source_team_status VARCHAR(50),

    destination_team_key BIGINT,
    destination_team_hltv_id INTEGER,
    destination_team_name VARCHAR(200),
    destination_team_status VARCHAR(50),

    transfer_type VARCHAR(50),
    movement_description TEXT,
    is_grouped_transfer BOOLEAN DEFAULT FALSE,
    group_transfer_id TEXT,

    is_loan BOOLEAN DEFAULT FALSE,
    is_bench_move BOOLEAN DEFAULT FALSE,
    is_coach_move BOOLEAN DEFAULT FALSE,

    data_source VARCHAR(50) DEFAULT 'hltv_transfers_scraper',
    scraped_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE fact_transfers IS 'Historical player transfers from HLTV';

CREATE INDEX IF NOT EXISTS idx_fact_transfers_date ON fact_transfers(transfer_date);
CREATE INDEX IF NOT EXISTS idx_fact_transfers_player ON fact_transfers(hltv_player_id, transfer_date);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'uk_fact_transfers_natural_key'
          AND conrelid = 'fact_transfers'::regclass
    ) THEN
        ALTER TABLE fact_transfers
            ADD CONSTRAINT uk_fact_transfers_natural_key
            UNIQUE NULLS NOT DISTINCT (
                hltv_player_id,
                transfer_date,
                source_team_hltv_id,
                destination_team_hltv_id,
                transfer_type,
                group_transfer_id
            );
    END IF;
END $$;

-- -----------------------------------------------------------------------------
-- player_team_mismatch_log (kept as operational log; consider updating field names later)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS player_team_mismatch_log (
    mismatch_key BIGSERIAL PRIMARY KEY,
    validation_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    hltv_match_id INTEGER,
    match_url TEXT,

    team_hltv_id INTEGER,
    team_name VARCHAR(200),

    player_hltv_id INTEGER,
    player_nickname VARCHAR(100),

    -- Legacy fields retained for compatibility (you may rename later):
    dim_current_team_hltv_id INTEGER,
    dim_current_team_name VARCHAR(200),

    raw_payload JSONB
);

CREATE INDEX IF NOT EXISTS idx_mismatch_match ON player_team_mismatch_log(hltv_match_id);
CREATE INDEX IF NOT EXISTS idx_mismatch_player ON player_team_mismatch_log(player_hltv_id);

-- -----------------------------------------------------------------------------
-- player_match_performances (kept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS player_match_performances (
    player_match_key BIGSERIAL PRIMARY KEY,

    match_key BIGINT,
    match_hltv_id INTEGER,
    match_url TEXT,

    team_key BIGINT,
    team_hltv_id INTEGER,
    team_name VARCHAR(200),

    player_key BIGINT,
    player_hltv_id INTEGER,
    player_nickname VARCHAR(100),

    rating_version VARCHAR(10),
    kd TEXT,
    rating NUMERIC(5,3),
    swing VARCHAR(20)
);

CREATE INDEX IF NOT EXISTS idx_player_match_perf_match ON player_match_performances(match_key);
CREATE INDEX IF NOT EXISTS idx_player_match_perf_player ON player_match_performances(player_hltv_id);

-- -----------------------------------------------------------------------------
-- player_map_performances (new: per-map player stats)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS player_map_performances (
    player_map_key BIGSERIAL PRIMARY KEY,

    match_key BIGINT,
    match_hltv_id INTEGER,
    match_url TEXT,

    map_name VARCHAR(50),
    map_order SMALLINT,
    map_stats_id INTEGER,

    team_key BIGINT,
    team_hltv_id INTEGER,
    team_name VARCHAR(200),

    player_key BIGINT,
    player_hltv_id INTEGER,
    player_nickname VARCHAR(100),

    rating_version VARCHAR(10),
    kd TEXT,
    rating NUMERIC(5,3),
    swing VARCHAR(20)
);

CREATE INDEX IF NOT EXISTS idx_player_map_perf_match_map ON player_map_performances(match_key, map_order);
CREATE INDEX IF NOT EXISTS idx_player_map_perf_player ON player_map_performances(player_hltv_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_player_map_perf_match_map_player
    ON player_map_performances(match_key, map_order, player_hltv_id);

-- -----------------------------------------------------------------------------
-- match_player_count_anomalies (kept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS match_player_count_anomalies (
    anomaly_key BIGSERIAL PRIMARY KEY,
    logged_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    hltv_match_id INTEGER,
    match_key BIGINT,
    dem_file_s3_key TEXT,
    map_partition INTEGER,
    map_name VARCHAR(50),

    source_table VARCHAR(50) NOT NULL DEFAULT 'player_states',
    distinct_player_count INTEGER NOT NULL,
    player_nicknames TEXT[]
);

CREATE INDEX IF NOT EXISTS idx_match_player_anomalies_match ON match_player_count_anomalies(hltv_match_id);
CREATE INDEX IF NOT EXISTS idx_match_player_anomalies_count ON match_player_count_anomalies(distinct_player_count);

-- -----------------------------------------------------------------------------
-- fact_team_rankings (REFAC: roster kept, clarified semantics + helper fields)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_team_rankings (
    ranking_key BIGSERIAL PRIMARY KEY,

    snapshot_date_key INTEGER NOT NULL,
    snapshot_date DATE NOT NULL,

    team_key BIGINT NOT NULL,
    hltv_team_id INTEGER NOT NULL,
    team_name VARCHAR(200) NOT NULL,

    hltv_world_rank INTEGER NOT NULL,
    hltv_points INTEGER,
    valve_ranking INTEGER,

    vrs_region VARCHAR(50),

    -- Published roster snapshot (as shown on HLTV rankings page)
    player_hltv_ids INTEGER[] NOT NULL,
    player_nicknames TEXT[] NOT NULL,

    -- Optional / best-effort mapping (may be NULL if you do not resolve players)
    player_keys BIGINT[],

    -- Helper metadata (recommended)
    roster_player_count SMALLINT,
    roster_hash TEXT,
    roster_source VARCHAR(30) NOT NULL DEFAULT 'hltv_rankings_page',

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE fact_team_rankings IS 'HLTV team ranking snapshots. Roster arrays represent published roster on the ranking page (not formal membership truth).';

CREATE INDEX IF NOT EXISTS idx_fact_rankings_date ON fact_team_rankings(snapshot_date);
CREATE INDEX IF NOT EXISTS idx_fact_rankings_team ON fact_team_rankings(hltv_team_id, snapshot_date);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'uk_fact_team_rankings_snapshot'
          AND conrelid = 'fact_team_rankings'::regclass
    ) THEN
        ALTER TABLE fact_team_rankings
            ADD CONSTRAINT uk_fact_team_rankings_snapshot
            UNIQUE (snapshot_date, hltv_team_id);
    END IF;
END $$;

-- -----------------------------------------------------------------------------
-- fact_player_metrics_snapshot (REFAC: replaces fact_players)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_player_metrics_snapshot (
    player_metrics_snapshot_key BIGSERIAL PRIMARY KEY,

    snapshot_date_key INTEGER NOT NULL,
    snapshot_date DATE NOT NULL,

    player_key BIGINT NOT NULL,
    hltv_player_id INTEGER NOT NULL,
    player_nickname VARCHAR(100),

    -- Expensive profile-derived metrics (infrequently scraped)
    age_years INTEGER,
    career_prize_money_usd NUMERIC(12,2),
    last_3_months_hltv_rating NUMERIC(4,3),

    -- Role classification stats
    firepower INTEGER,
    entrying INTEGER,
    trading INTEGER,
    opening INTEGER,
    clutching INTEGER,
    sniping INTEGER,
    utility INTEGER,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_player_profile_scraper',
    scraped_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uk_fact_player_metrics_snapshot UNIQUE (player_key, snapshot_date)
);

COMMENT ON TABLE fact_player_metrics_snapshot IS 'Player profile metrics snapshots. Irregular frequency. Use as-of join for match-date analytics.';

CREATE INDEX IF NOT EXISTS idx_fact_player_metrics_snapshot_date
    ON fact_player_metrics_snapshot(snapshot_date);

CREATE INDEX IF NOT EXISTS idx_fact_player_metrics_snapshot_player_date
    ON fact_player_metrics_snapshot(hltv_player_id, snapshot_date);

-- -----------------------------------------------------------------------------
-- fact_match_veto_process (kept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_match_veto_process (
    match_key BIGINT NOT NULL,
    veto_sequence_number INTEGER NOT NULL,

    team_key BIGINT NOT NULL,
    hltv_team_id INTEGER NOT NULL,
    team_name VARCHAR(200) NOT NULL,

    action_type VARCHAR(20) NOT NULL,
    map_name VARCHAR(50),
    veto_step_full TEXT,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (match_key, veto_sequence_number)
);

COMMENT ON TABLE fact_match_veto_process IS 'Match veto process for tactical map selection analysis';

-- -----------------------------------------------------------------------------
-- fact_demo_availability (kept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_demo_availability (
    match_key BIGINT PRIMARY KEY,
    hltv_match_id INTEGER NOT NULL,

    demo_id INTEGER,
    demo_download_url TEXT,
    match_url TEXT,

    has_demo_on_hltv BOOLEAN NOT NULL,

    data_source VARCHAR(50) NOT NULL DEFAULT 'hltv_scraper',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE fact_demo_availability IS 'Static demo availability metadata from HLTV. One row per match.';

-- -----------------------------------------------------------------------------
-- fact_demo_download_status (kept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_demo_download_status (
    match_key BIGINT PRIMARY KEY,
    hltv_match_id INTEGER NOT NULL,

    demo_downloaded BOOLEAN NOT NULL,
    demo_archive_s3_path TEXT,
    download_status VARCHAR(50),
    demo_download_error TEXT,
    demo_downloaded_at TIMESTAMP,

    demo_processed BOOLEAN NOT NULL,
    processing_status VARCHAR(50),
    demo_processing_error TEXT,
    demo_processed_at TIMESTAMP,

    total_dem_files INTEGER,
    archive_size_bytes BIGINT,

    download_attempts INTEGER,
    last_download_attempt_at TIMESTAMP,
    -- Earliest time of the next download attempt; NULL: no wait is set. An existing table gets the column
    -- from the 2026-12-16_demo_download_next_attempt_at migration.
    next_attempt_at TIMESTAMPTZ,

    data_source VARCHAR(50) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE fact_demo_download_status IS 'Demo archive download and processing status. One row per match.';

-- -----------------------------------------------------------------------------
-- fact_demo_processing_ops (kept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_demo_processing_ops (
    demo_processing_key BIGSERIAL PRIMARY KEY,

    match_key BIGINT NOT NULL,
    hltv_match_id INTEGER NOT NULL,

    demo_id INTEGER,
    demo_archive_s3_path TEXT,

    dem_file_s3_key TEXT NOT NULL,
    demo_s3_path TEXT,
    dem_file_size_bytes BIGINT,

    map_name VARCHAR(50),
    map_number INTEGER,

    processing_status VARCHAR(50),
    demo_processing_error TEXT,
    demo_processed_at TIMESTAMP,

    parser_status VARCHAR(50),
    demo_parse_error TEXT,
    demo_parsed_at TIMESTAMP,
    parser_output_s3_path TEXT,
    parser_executor VARCHAR(50),
    parser_version TEXT NOT NULL DEFAULT 'unknown',
    parser_commit TEXT NOT NULL DEFAULT 'unknown',

    data_source VARCHAR(50) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE fact_demo_processing_ops IS 'Individual .dem file processing tracking. One row per .dem file.';

CREATE INDEX IF NOT EXISTS idx_demo_processing_match ON fact_demo_processing_ops(match_key);
CREATE INDEX IF NOT EXISTS idx_demo_processing_status ON fact_demo_processing_ops(processing_status, parser_status);

-- -----------------------------------------------------------------------------
-- fact_transfer_validation_log (kept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_transfer_validation_log (
    validation_log_key BIGSERIAL PRIMARY KEY,

    validation_date DATE NOT NULL,
    validation_timestamp TIMESTAMP NOT NULL,

    total_scraped INTEGER NOT NULL,
    valid_transfers INTEGER NOT NULL,
    skipped_transfers INTEGER NOT NULL,

    skipped_player_ids INTEGER[],
    skipped_details JSONB,

    dag_run_id VARCHAR(250),
    execution_date DATE,

    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE fact_transfer_validation_log IS 'Tracks skipped transfers due to missing players';
COMMENT ON COLUMN fact_transfer_validation_log.skipped_details IS 'Array of transfer details stored as JSONB';

-- -----------------------------------------------------------------------------
-- fact_transfer_processing_log (kept)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_transfer_processing_log (
    processing_log_key BIGSERIAL PRIMARY KEY,

    transfer_key TEXT NOT NULL,
    hltv_player_id INTEGER,
    transfer_date DATE,
    source_team_hltv_id INTEGER,
    destination_team_hltv_id INTEGER,
    transfer_type VARCHAR(50),
    group_transfer_id TEXT,

    status VARCHAR(50) NOT NULL,
    reason TEXT,

    dag_run_id VARCHAR(250),
    processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE fact_transfer_processing_log IS 'Per-transfer processing log for transfers DAG (idempotency + audit)';
COMMENT ON COLUMN fact_transfer_processing_log.transfer_key IS 'Deterministic hash of transfer natural key';

CREATE UNIQUE INDEX IF NOT EXISTS uk_fact_transfer_processing_log_key
    ON fact_transfer_processing_log(transfer_key);
CREATE INDEX IF NOT EXISTS idx_fact_transfer_processing_log_dag
    ON fact_transfer_processing_log(dag_run_id);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'uk_fact_transfer_validation_log_run'
          AND conrelid = 'fact_transfer_validation_log'::regclass
    ) THEN
        ALTER TABLE fact_transfer_validation_log
            ADD CONSTRAINT uk_fact_transfer_validation_log_run
            UNIQUE NULLS NOT DISTINCT (dag_run_id, execution_date);
    END IF;
END $$;

-- -----------------------------------------------------------------------------
-- scrape_outcomes — per-match scrape outcome tracking
-- -----------------------------------------------------------------------------
-- Persistent record of every HLTV match scrape attempt so the pipeline can
-- skip already-permanent matches (success | no_demo | forfeited |
-- failed_permanent) and retry transient failures (failed_transient) on the
-- day ladder (HLTV_RETRY_LADDER_DAYS, default [1, 2, 4]). One row per
-- hltv_match_id; same DDL as the 2026-08-16_scrape_outcomes migration (idempotent).
CREATE TABLE IF NOT EXISTS scrape_outcomes (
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

COMMENT ON TABLE scrape_outcomes IS 'Per-match scrape outcome tracking. One row per match; permanent outcomes are never re-scraped, transient failures retry on a day ladder.';
COMMENT ON COLUMN scrape_outcomes.match_datetime IS 'Matches dim_matches.match_datetime (timestamp without tz)';

CREATE INDEX IF NOT EXISTS ix_scrape_outcomes_due
    ON scrape_outcomes (permanent, next_attempt_at);
CREATE INDEX IF NOT EXISTS ix_scrape_outcomes_ladder
    ON scrape_outcomes (outcome, next_attempt_at);


-- -----------------------------------------------------------------------------
-- upcoming_matches — HLTV scheduled matches with team ids
-- -----------------------------------------------------------------------------
-- Written by the upcoming-match feed (cs_data_pipeline.upcoming_matches). Team ids
-- come from the match page's team links; a team without a link gets the id of the
-- single dim_teams row with exactly its name, else NULL (never a guessed id).
-- Same DDL as the 2026-12-10_upcoming_matches migration (idempotent).
CREATE TABLE IF NOT EXISTS upcoming_matches (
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

COMMENT ON TABLE upcoming_matches IS 'HLTV scheduled matches with both teams'' HLTV ids (upcoming-match feed). One row per match, upserted by each feed run.';
COMMENT ON COLUMN upcoming_matches.team1_id_source IS 'match_page_link: id from the match page /team/<id>/ link; dim_teams_exact_name: name fallback; NULL: no id';

CREATE INDEX IF NOT EXISTS ix_upcoming_matches_start_time
    ON upcoming_matches (start_time);
