-- =============================================================================
-- Identity coverage queries
-- =============================================================================
-- Purpose:
--   Per-mart unresolved-coverage measurement for the agent-read gold mart set
--   (10 marts). Results feed T5 (per-mart DQ thresholds) and T7 (view
--   fallback).
--
-- Round 1 (this file): tooling + skeletons. Round 2: the orchestrator executes
-- these against the live OVH gold dataset and fills the PENDING-OPS numbers in
-- gold/docs/reports/identity_coverage_report.md. NO numbers in this file are
-- measurements; every metric below is computed at execution time.
--
-- Semantics (read before executing):
--   * Section A — hltv id coverage, one output row per identity id column the
--     mart actually carries (verified against gold/models/marts/gold/*.py and
--     the schema contracts):
--       - null_pct     = 100 * rows with NULL id / total_rows
--       - dangling_pct = 100 * rows with non-NULL id that does NOT join the
--         corresponding dim / total_rows
--       - dims: dim_team (hltv_team_id), dim_players (hltv_player_id), same
--         S3 prefix (s3://example-lake-bucket/warehouse/gold/).
--       - id_entity: 'player' joins dim_players; 'team' joins dim_team.
--   * Section B — display-name (clan) coverage for the T7 fallback chain:
--       - blank_pct = 100 * rows with TRIM(COALESCE(col,'')) = '' / total_rows
--   * Marts with no per-row hltv player/team id emit no Section A row for it
--     (noted per query); the report marks these N/A. team1_hltv_id /
--     team2_hltv_id are match-level team ids and exist in every mart.
--   * Percentages are rounded to 2 decimals. Denominators are total rows of
--     the scanned mart (or the filtered subset documented in the query).
--   * Dim ids are unique per dim row (dims are built DISTINCT), so the
--     LEFT-JOIN dangling count does not multiply rows.
--   * These queries measure NULLs and dim-join failures only. They do NOT
--     detect wrong mappings (e.g., Team Nova->9000002) — see the report, §Team Nova.
--
-- Table pattern mirrors dashboards/sql/evidence_views_duckdb/gold/
-- gold_player_round_stats.sql (delta_scan over the OVH S3 Delta path).
-- =============================================================================

-- =============================================================================
-- SECTION A — hltv id coverage (null % + dangling % vs dim_team/dim_players)
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Q1 gold_player_round_stats
-- Identity columns carried:
--   player_hltv_id       (player, per-row)          -> dim_players
--   player_team_hltv_id  (team, per-row; player's team) -> dim_team
--   team1_hltv_id        (team, match-level)        -> dim_team
--   team2_hltv_id        (team, match-level)        -> dim_team
-- Output rows: 4 (one per id column above).
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_player_round_stats')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
dim_players_tbl AS (
    SELECT CAST(hltv_player_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_players')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_player_round_stats' AS table_name, 'player_hltv_id' AS id_column, 'player' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.player_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.player_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(d.id IS NULL AND s.player_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(d.id IS NULL AND s.player_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_players_tbl AS d ON d.id = CAST(s.player_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_player_round_stats', 'player_team_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.player_team_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.player_team_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.player_team_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.player_team_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.player_team_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_player_round_stats', 'team1_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team1_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_player_round_stats', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q2 gold_match_player_summary
-- Identity columns carried:
--   player_hltv_id       (player, per-row)          -> dim_players
--   player_team_hltv_id  (team, per-row; player's team) -> dim_team
--   team1_hltv_id        (team, match-level)        -> dim_team
--   team2_hltv_id        (team, match-level)        -> dim_team
-- Output rows: 4.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_match_player_summary')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
dim_players_tbl AS (
    SELECT CAST(hltv_player_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_players')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_match_player_summary' AS table_name, 'player_hltv_id' AS id_column, 'player' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.player_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.player_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(d.id IS NULL AND s.player_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(d.id IS NULL AND s.player_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_players_tbl AS d ON d.id = CAST(s.player_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_match_player_summary', 'player_team_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.player_team_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.player_team_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.player_team_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.player_team_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.player_team_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_match_player_summary', 'team1_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team1_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_match_player_summary', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q3 gold_opening_duels
-- Identity columns carried:
--   opening_killer_hltv_id  (player, per-row)  -> dim_players
--   opening_victim_hltv_id  (player, per-row)  -> dim_players
--   team1_hltv_id / team2_hltv_id (team, match-level) -> dim_team
-- NOTE: opening_killer_team_id / opening_victim_team_id are side ids (2/3),
-- not hltv ids — not measured here.
-- Output rows: 4.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_opening_duels')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
dim_players_tbl AS (
    SELECT CAST(hltv_player_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_players')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_opening_duels' AS table_name, 'opening_killer_hltv_id' AS id_column, 'player' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.opening_killer_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.opening_killer_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(d.id IS NULL AND s.opening_killer_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(d.id IS NULL AND s.opening_killer_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_players_tbl AS d ON d.id = CAST(s.opening_killer_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_opening_duels', 'opening_victim_hltv_id', 'player', MAX(t.n),
       COUNT_IF(s.opening_victim_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.opening_victim_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(d.id IS NULL AND s.opening_victim_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(d.id IS NULL AND s.opening_victim_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_players_tbl AS d ON d.id = CAST(s.opening_victim_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_opening_duels', 'team1_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team1_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_opening_duels', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q4 gold_trades
-- Identity columns carried:
--   traded_player_steam_id / original_killer_steam_id / trade_killer_steam_id
--     (player, per-row, STEAM ids only — no per-row player HLTV id column)
--   team1_hltv_id / team2_hltv_id (team, match-level) -> dim_team
-- Player hltv metric: N/A (no player hltv column in this mart). Steam-id
-- join coverage is out of scope here (dim_players is keyed by hltv id).
-- Output rows: 2.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_trades')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_trades' AS table_name, 'team1_hltv_id' AS id_column, 'team' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.team1_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_trades', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q5 gold_clutch_events
-- Identity columns carried:
--   player_steam_id (player, per-row, STEAM only — no player HLTV id column)
--   winner_team_id (side id 2/3, NOT hltv)
--   team1_hltv_id / team2_hltv_id (team, match-level) -> dim_team
-- Player hltv metric: N/A (no player hltv column in this mart).
-- Output rows: 2.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_clutch_events')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_clutch_events' AS table_name, 'team1_hltv_id' AS id_column, 'team' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.team1_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_clutch_events', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q6 gold_utility_impact
-- Identity columns carried:
--   player_hltv_id       (player, per-row)          -> dim_players
--   team1_hltv_id / team2_hltv_id (team, match-level) -> dim_team
-- Output rows: 3.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_utility_impact')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
dim_players_tbl AS (
    SELECT CAST(hltv_player_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_players')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_utility_impact' AS table_name, 'player_hltv_id' AS id_column, 'player' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.player_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.player_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(d.id IS NULL AND s.player_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(d.id IS NULL AND s.player_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_players_tbl AS d ON d.id = CAST(s.player_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_utility_impact', 'team1_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team1_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_utility_impact', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q7 gold_weapon_usage
-- Identity columns carried:
--   player_hltv_id       (player, per-row)          -> dim_players
--   team1_hltv_id / team2_hltv_id (team, match-level) -> dim_team
-- Output rows: 3.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_weapon_usage')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
dim_players_tbl AS (
    SELECT CAST(hltv_player_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_players')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_weapon_usage' AS table_name, 'player_hltv_id' AS id_column, 'player' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.player_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.player_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(d.id IS NULL AND s.player_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(d.id IS NULL AND s.player_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_players_tbl AS d ON d.id = CAST(s.player_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_weapon_usage', 'team1_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team1_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_weapon_usage', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q8 gold_economy_round
-- Identity columns carried:
--   team_id  (side id 2/3 — NOT hltv; not measured here)
--   team     (side label T/CT — display only)
--   clan_name (display clan — Section B)
--   team1_hltv_id / team2_hltv_id (team, match-level) -> dim_team
-- Team hltv metric: per-row hltv team id column does NOT exist in this mart;
-- only match-level team1/team2 hltv ids are measurable.
-- Output rows: 2.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_economy_round')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_economy_round' AS table_name, 'team1_hltv_id' AS id_column, 'team' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.team1_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_economy_round', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q9 gold_objective_events
-- Identity columns carried:
--   planting_clan_name / defusing_clan_name (display clan only — Section B)
--   team1_hltv_id / team2_hltv_id (team, match-level) -> dim_team
-- Player hltv metric: N/A (no player id columns in this mart at all).
-- Output rows: 2.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_objective_events')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_objective_events' AS table_name, 'team1_hltv_id' AS id_column, 'team' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.team1_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_objective_events', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- -----------------------------------------------------------------------------
-- Q10 gold_match_team_summary
-- Identity columns carried:
--   team_hltv_id       (team, per-row)             -> dim_team
--   team1_hltv_id / team2_hltv_id (team, match-level) -> dim_team
--   (team_identity_key, team_canonical_name, team_identity_status are
--    canonical-name/status columns, not ids — Section B covers team_clan_name)
-- Output rows: 3.
-- -----------------------------------------------------------------------------
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_match_team_summary')
),
dim_team_tbl AS (
    SELECT CAST(hltv_team_id AS BIGINT) AS id FROM delta_scan('s3://example-lake-bucket/warehouse/gold/dim_team')
),
tot AS (
    SELECT COUNT(*) AS n FROM src
)
SELECT 'gold_match_team_summary' AS table_name, 'team_hltv_id' AS id_column, 'team' AS id_entity,
       MAX(t.n) AS total_rows,
       COUNT_IF(s.team_hltv_id IS NULL) AS null_rows,
       ROUND(100.0 * COUNT_IF(s.team_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2) AS null_pct,
       COUNT_IF(dt.id IS NULL AND s.team_hltv_id IS NOT NULL) AS dangling_rows,
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2) AS dangling_pct
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_match_team_summary', 'team1_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team1_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team1_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team1_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team1_hltv_id AS BIGINT)
UNION ALL
SELECT 'gold_match_team_summary', 'team2_hltv_id', 'team', MAX(t.n),
       COUNT_IF(s.team2_hltv_id IS NULL),
       ROUND(100.0 * COUNT_IF(s.team2_hltv_id IS NULL) / NULLIF(MAX(t.n), 0), 2),
       COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL),
       ROUND(100.0 * COUNT_IF(dt.id IS NULL AND s.team2_hltv_id IS NOT NULL) / NULLIF(MAX(t.n), 0), 2)
FROM src AS s CROSS JOIN tot AS t
LEFT JOIN dim_team_tbl AS dt ON dt.id = CAST(s.team2_hltv_id AS BIGINT);

-- =============================================================================
-- SECTION B — display-name (clan) coverage, for the T7 view-fallback chain
-- (blank_pct = rows where TRIM(COALESCE(col,'')) = '' / total_rows; the deeper
-- the fallback has to go, the more often the display degrades below canonical).
-- =============================================================================

-- Q11 gold_player_round_stats — display columns: player_clan_name (= clan_name)
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_player_round_stats')
)
SELECT 'gold_player_round_stats' AS table_name, 'player_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src;

-- Q12 gold_match_player_summary — display columns: player_clan_name (= clan_name)
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_match_player_summary')
)
SELECT 'gold_match_player_summary' AS table_name, 'player_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src;

-- Q13 gold_opening_duels — display columns: opening_killer_clan_name,
--     opening_victim_clan_name
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_opening_duels')
)
SELECT 'gold_opening_duels' AS table_name, 'opening_killer_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(opening_killer_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(opening_killer_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src
UNION ALL
SELECT 'gold_opening_duels', 'opening_victim_clan_name',
       COUNT(*),
       COUNT_IF(TRIM(COALESCE(opening_victim_clan_name, '')) = ''),
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(opening_victim_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2)
FROM src;

-- Q14 gold_trades — display columns: traded_player_clan_name,
--     original_killer_clan_name, trade_killer_clan_name
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_trades')
)
SELECT 'gold_trades' AS table_name, 'traded_player_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(traded_player_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(traded_player_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src
UNION ALL
SELECT 'gold_trades', 'original_killer_clan_name',
       COUNT(*),
       COUNT_IF(TRIM(COALESCE(original_killer_clan_name, '')) = ''),
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(original_killer_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2)
FROM src
UNION ALL
SELECT 'gold_trades', 'trade_killer_clan_name',
       COUNT(*),
       COUNT_IF(TRIM(COALESCE(trade_killer_clan_name, '')) = ''),
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(trade_killer_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2)
FROM src;

-- Q15 gold_clutch_events — display columns: player_clan_name (= clan_name)
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_clutch_events')
)
SELECT 'gold_clutch_events' AS table_name, 'player_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src;

-- Q16 gold_utility_impact — display columns: player_clan_name
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_utility_impact')
)
SELECT 'gold_utility_impact' AS table_name, 'player_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src;

-- Q17 gold_weapon_usage — display columns: player_clan_name (= clan_name)
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_weapon_usage')
)
SELECT 'gold_weapon_usage' AS table_name, 'player_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(player_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src;

-- Q18 gold_economy_round — display columns: clan_name
-- (team_id/team are side ids/labels; clan_name is the only display identity)
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_economy_round')
)
SELECT 'gold_economy_round' AS table_name, 'clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src;

-- Q19 gold_objective_events — display columns: planting_clan_name (rows with a
--     plant attempt) and defusing_clan_name (rows with a defuse attempt)
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_objective_events')
)
SELECT 'gold_objective_events' AS table_name, 'planting_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(planting_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(planting_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src
WHERE COALESCE(plant_attempts, 0) > 0 OR COALESCE(successful_plants, 0) > 0
UNION ALL
SELECT 'gold_objective_events', 'defusing_clan_name',
       COUNT(*),
       COUNT_IF(TRIM(COALESCE(defusing_clan_name, '')) = ''),
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(defusing_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2)
FROM src
WHERE COALESCE(defuse_attempts, 0) > 0 OR COALESCE(successful_defuses, 0) > 0;

-- Q20 gold_match_team_summary — display columns: team_clan_name
WITH src AS (
    SELECT * FROM delta_scan('s3://example-lake-bucket/warehouse/gold/gold_match_team_summary')
)
SELECT 'gold_match_team_summary' AS table_name, 'team_clan_name' AS display_column,
       COUNT(*) AS total_rows,
       COUNT_IF(TRIM(COALESCE(team_clan_name, '')) = '') AS blank_rows,
       ROUND(100.0 * COUNT_IF(TRIM(COALESCE(team_clan_name, '')) = '') / NULLIF(COUNT(*), 0), 2) AS blank_pct
FROM src;
