-- =============================================================================
-- Gold Power BI Semantic Views (thin, contract-first)
-- =============================================================================
-- Design principles:
--   1) Core consumer-facing views read from governed main.gold marts only.
--      Optional sniper feature views live in gold_powerbi_sniper_views.sql.
--   2) Contracts are explicit: scalar-only columns, stable names, explicit casts.
--   3) Heavy transformations stay in materialized gold marts.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS main.gold_powerbi;

-- -----------------------------------------------------------------------------
-- Shared match-level filter dimension for report slicers.
-- Grain: (match_id, map_partition)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_dim_match AS
SELECT DISTINCT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(match_key AS varchar) AS match_key,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(event_key AS varchar) AS event_key,
  CAST(event_name AS varchar) AS event_name,
  CAST(team1_key AS varchar) AS team1_key,
  CAST(team2_key AS varchar) AS team2_key,
  CAST(team1_name AS varchar) AS team1_name,
  CAST(team2_name AS varchar) AS team2_name,
  CAST(team1_hltv_id AS INT) AS team1_hltv_id,
  CAST(team2_hltv_id AS INT) AS team2_hltv_id
FROM main.gold.gold_match_team_summary;

-- -----------------------------------------------------------------------------
-- Team match summary mart.
-- Grain: (match_id, map_partition, team_identity_key, side_stint_number, team_side)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_match_team_summary AS
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(match_key AS varchar) AS match_key,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(event_key AS varchar) AS event_key,
  CAST(event_name AS varchar) AS event_name,
  CAST(team_identity_key AS varchar) AS team_identity_key,
  CAST(team_hltv_id AS INT) AS team_hltv_id,
  CAST(team_canonical_name AS varchar) AS team_canonical_name,
  CAST(team_identity_status AS varchar) AS team_identity_status,
  CAST(COALESCE(team_canonical_name, team_clan_name) AS varchar) AS team_name,
  CAST(team_id AS INT) AS team_id,
  CAST(team_side AS varchar) AS team_side,
  CAST(team_clan_name AS varchar) AS team_clan_name,
  CAST(team_clan_name AS varchar) AS team_raw_clan_name,
  CAST(side_stint_number AS INT) AS side_stint_number,
  CAST(start_round_num AS INT) AS start_round_num,
  CAST(end_round_num AS INT) AS end_round_num,
  CAST(rounds_played AS INT) AS rounds_played,
  CAST(rounds_won AS INT) AS rounds_won,
  CAST(rounds_lost AS INT) AS rounds_lost,
  CAST(kills AS INT) AS kills,
  CAST(deaths AS INT) AS deaths,
  CAST(trade_kills AS INT) AS trade_kills,
  CAST(damage_dealt AS DOUBLE) AS damage_dealt,
  CAST(team_damage AS DOUBLE) AS team_damage,
  CAST(plants AS INT) AS plants,
  CAST(defuse_attempts AS INT) AS defuse_attempts,
  CAST(successful_defuses AS INT) AS successful_defuses,
  CAST(opening_kills AS INT) AS opening_kills,
  CAST(round_win_rate AS DOUBLE) AS round_win_rate,
  CAST(opening_kill_conversion_rate AS DOUBLE) AS opening_kill_conversion_rate,
  CAST(eco_round_win_rate AS DOUBLE) AS eco_round_win_rate,
  CAST(force_round_win_rate AS DOUBLE) AS force_round_win_rate,
  CAST(full_round_win_rate AS DOUBLE) AS full_round_win_rate,
  CAST(defuse_success_rate AS DOUBLE) AS defuse_success_rate
FROM main.gold.gold_match_team_summary;

-- -----------------------------------------------------------------------------
-- Player match summary mart.
-- Grain: (match_id, map_partition, player_steam_id)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_match_player_summary AS
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(match_key AS varchar) AS match_key,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(event_key AS varchar) AS event_key,
  CAST(event_name AS varchar) AS event_name,
  CAST(player_steam_id AS varchar) AS player_steam_id,
  CAST(player_hltv_id AS INT) AS player_hltv_id,
  CAST(player_canonical_name AS varchar) AS player_canonical_name,
  CAST(player_team_hltv_id AS INT) AS player_team_hltv_id,
  CAST(player_identity_status AS varchar) AS player_identity_status,
  CAST(COALESCE(player_canonical_name, player_name) AS varchar) AS player_name,
  CAST(COALESCE(player_canonical_name, player_name) AS varchar) AS player_display_name,
  CAST(player_name AS varchar) AS player_raw_name,
  CAST(player_team_id AS INT) AS player_team_id,
  CAST(NULL AS varchar) AS player_team,
  CAST(player_clan_name AS varchar) AS clan_name,
  CAST(rounds_played AS INT) AS rounds_played,
  CAST(rounds_won AS INT) AS rounds_won,
  CAST(kills AS INT) AS kills,
  CAST(deaths AS INT) AS deaths,
  CAST(assists AS INT) AS assists,
  CAST(damage_dealt AS DOUBLE) AS damage_dealt,
  CAST(grenade_damage AS DOUBLE) AS grenade_damage,
  CAST(flash_assists AS INT) AS flash_assists,
  CAST(adr AS DOUBLE) AS adr,
  CAST(kast_rate AS DOUBLE) AS kast_rate,
  CAST(kdr_ratio AS DOUBLE) AS kdr_ratio,
  CAST(opening_duel_attempts AS INT) AS opening_duel_attempts,
  CAST(opening_duel_success_rate AS DOUBLE) AS opening_duel_success_rate,
  CAST(multikill_round_rate AS DOUBLE) AS multikill_round_rate
FROM main.gold.gold_match_player_summary;

-- -----------------------------------------------------------------------------
-- Team round mart.
-- Grain: (match_id, map_partition, round_num, team_id)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_team_round_stats AS
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(round_num AS INT) AS round_num,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(team_id AS INT) AS team_id,
  CAST(team_side AS varchar) AS team_side,
  CAST(team_hltv_id AS INT) AS team_hltv_id,
  CAST(team_canonical_name AS varchar) AS team_canonical_name,
  CAST(team_identity_status AS varchar) AS team_identity_status,
  CAST(COALESCE(team_canonical_name, team_clan_name) AS varchar) AS team_name,
  CAST(clan_name AS varchar) AS clan_name,
  CAST(team_clan_name AS varchar) AS team_clan_name,
  CAST(team_clan_name AS varchar) AS team_raw_clan_name,
  CAST(kills AS INT) AS kills,
  CAST(deaths AS INT) AS deaths,
  CAST(trade_kills AS INT) AS trade_kills,
  CAST(damage_dealt AS DOUBLE) AS damage_dealt,
  CAST(team_damage AS DOUBLE) AS team_damage,
  CAST(plants AS INT) AS plants,
  CAST(defuse_attempts AS INT) AS defuse_attempts,
  CAST(successful_defuses AS INT) AS successful_defuses,
  CAST(round_won AS INT) AS round_won,
  CAST(round_end_reason_name AS varchar) AS round_end_reason_name,
  CAST(objective AS varchar) AS objective,
  CAST(ct_score AS INT) AS ct_score,
  CAST(t_score AS INT) AS t_score,
  CAST(buy_type AS varchar) AS buy_type
FROM main.gold.gold_team_round_stats;

-- -----------------------------------------------------------------------------
-- Player round mart.
-- Grain: (match_id, map_partition, round_num, player_steam_id)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_player_round_stats AS
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(round_num AS INT) AS round_num,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(player_steam_id AS varchar) AS player_steam_id,
  CAST(player_hltv_id AS INT) AS player_hltv_id,
  CAST(player_canonical_name AS varchar) AS player_canonical_name,
  CAST(player_team_hltv_id AS INT) AS player_team_hltv_id,
  CAST(player_identity_status AS varchar) AS player_identity_status,
  CAST(COALESCE(player_canonical_name, player_name) AS varchar) AS player_name,
  CAST(COALESCE(player_canonical_name, player_name) AS varchar) AS player_display_name,
  CAST(player_name AS varchar) AS player_raw_name,
  CAST(player_team_id AS INT) AS player_team_id,
  CAST(player_side AS varchar) AS player_team,
  CAST(player_clan_name AS varchar) AS clan_name,
  CAST(kills AS INT) AS kills,
  CAST(deaths AS INT) AS deaths,
  CAST(assists AS INT) AS assists,
  CAST(damage_dealt AS DOUBLE) AS damage_dealt,
  CAST(damage_taken AS DOUBLE) AS damage_taken,
  CAST(team_damage_dealt AS DOUBLE) AS team_damage_dealt,
  CAST(flashes_thrown AS INT) AS flashes_thrown,
  CAST(enemy_flashes AS INT) AS enemy_flashes,
  CAST(enemy_flash_duration_seconds AS DOUBLE) AS enemy_flash_duration_seconds,
  CAST(grenade_damage AS DOUBLE) AS grenade_damage,
  CAST(opening_kill AS INT) AS opening_kill,
  CAST(opening_death AS INT) AS opening_death,
  CAST(kast_round AS INT) AS kast_round,
  CAST(survived AS INT) AS survived,
  CAST(got_traded AS INT) AS got_traded,
  CAST(multikill_class AS varchar) AS multikill_class
FROM main.gold.gold_player_round_stats;

-- -----------------------------------------------------------------------------
-- Player position samples joined to round/player/team context.
-- Grain: (match_id, map_partition, round_num, player_steam_id, sample_offset_seconds)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_player_position_samples AS
SELECT
  CAST(pos.match_id AS varchar) AS match_id,
  CAST(pos.map_partition AS INT) AS map_partition,
  CAST(pos.round_num AS INT) AS round_num,
  CAST(COALESCE(prs.match_date, trs.match_date, pos.match_date) AS DATE) AS match_date,
  CAST(COALESCE(prs.match_datetime, trs.match_datetime) AS TIMESTAMP) AS match_datetime,
  CAST(COALESCE(prs.map_name, trs.map_name) AS varchar) AS map_name,
  CAST(pos.player_steam_id AS varchar) AS player_steam_id,
  CAST(prs.player_hltv_id AS INT) AS player_hltv_id,
  CAST(prs.player_canonical_name AS varchar) AS player_canonical_name,
  CAST(prs.player_team_hltv_id AS INT) AS player_team_hltv_id,
  CAST(prs.player_identity_status AS varchar) AS player_identity_status,
  CAST(COALESCE(prs.player_canonical_name, prs.player_name) AS varchar) AS player_name,
  CAST(COALESCE(prs.player_canonical_name, prs.player_name) AS varchar) AS player_display_name,
  CAST(prs.player_name AS varchar) AS player_raw_name,
  CAST(COALESCE(prs.player_team_id, pos.player_team_id) AS INT) AS player_team_id,
  CAST(COALESCE(prs.player_side, pos.player_side) AS varchar) AS player_team,
  CAST(prs.player_clan_name AS varchar) AS clan_name,
  CAST(trs.team_hltv_id AS INT) AS team_hltv_id,
  CAST(trs.team_canonical_name AS varchar) AS team_canonical_name,
  CAST(trs.team_identity_status AS varchar) AS team_identity_status,
  CAST(COALESCE(trs.team_canonical_name, trs.team_clan_name) AS varchar) AS team_name,
  CAST(trs.team_clan_name AS varchar) AS team_clan_name,
  CAST(trs.team_clan_name AS varchar) AS team_raw_clan_name,
  CAST(trs.buy_type AS varchar) AS buy_type,
  CAST(trs.round_won AS INT) AS round_won,
  CAST(trs.round_end_reason_name AS varchar) AS round_end_reason_name,
  CAST(trs.objective AS varchar) AS objective,
  CAST(trs.ct_score AS INT) AS ct_score,
  CAST(trs.t_score AS INT) AS t_score,
  CAST(prs.kills AS INT) AS kills,
  CAST(prs.deaths AS INT) AS deaths,
  CAST(prs.assists AS INT) AS assists,
  CAST(prs.opening_kill AS INT) AS opening_kill,
  CAST(prs.opening_death AS INT) AS opening_death,
  CAST(prs.kast_round AS INT) AS kast_round,
  CAST(prs.survived AS INT) AS survived,
  CAST(prs.got_traded AS INT) AS got_traded,
  CAST(prs.multikill_class AS varchar) AS multikill_class,
  CAST(pos.sample_offset_seconds AS INT) AS sample_offset_seconds,
  CAST(pos.target_round_time_from_freeze_end AS DOUBLE) AS target_round_time_from_freeze_end,
  CAST(pos.sampled_tick AS BIGINT) AS sampled_tick,
  CAST(pos.sampled_game_time AS DOUBLE) AS sampled_game_time,
  CAST(pos.sampled_round_time_from_freeze_end AS DOUBLE) AS sampled_round_time_from_freeze_end,
  CAST(pos.sample_time_delta_seconds AS DOUBLE) AS sample_time_delta_seconds,
  CAST(pos.sample_selection_method AS varchar) AS sample_selection_method,
  CAST(pos.player_last_place_name AS varchar) AS player_last_place_name
FROM main.gold.gold_player_position_samples pos
LEFT JOIN main.gold.gold_player_round_stats prs
  ON pos.match_id = prs.match_id
 AND pos.map_partition = prs.map_partition
 AND pos.round_num = prs.round_num
 AND pos.player_steam_id = prs.player_steam_id
LEFT JOIN main.gold.gold_team_round_stats trs
  ON pos.match_id = trs.match_id
 AND pos.map_partition = trs.map_partition
 AND pos.round_num = trs.round_num
 AND COALESCE(prs.player_team_id, pos.player_team_id) = trs.team_id;

-- -----------------------------------------------------------------------------
-- Player position samples pivoted into fixed 10s/25s/40s path columns.
-- Grain: (match_id, map_partition, round_num, player_steam_id)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_player_position_samples_wide AS
WITH pivoted AS (
  SELECT
    match_id,
    map_partition,
    round_num,
    match_date,
    match_datetime,
    map_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_team_hltv_id,
    player_identity_status,
    player_name,
    player_display_name,
    player_raw_name,
    player_team_id,
    player_team,
    clan_name,
    team_hltv_id,
    team_canonical_name,
    team_identity_status,
    team_name,
    team_clan_name,
    team_raw_clan_name,
    buy_type,
    round_won,
    round_end_reason_name,
    objective,
    opening_kill,
    opening_death,
    kast_round,
    survived,
    got_traded,
    multikill_class,
    MAX(CASE WHEN sample_offset_seconds = 10 THEN player_last_place_name END) AS place_10s,
    MAX(CASE WHEN sample_offset_seconds = 25 THEN player_last_place_name END) AS place_25s,
    MAX(CASE WHEN sample_offset_seconds = 40 THEN player_last_place_name END) AS place_40s,
    MAX(CASE WHEN sample_offset_seconds = 10 THEN sample_time_delta_seconds END) AS sample_time_delta_seconds_10s,
    MAX(CASE WHEN sample_offset_seconds = 25 THEN sample_time_delta_seconds END) AS sample_time_delta_seconds_25s,
    MAX(CASE WHEN sample_offset_seconds = 40 THEN sample_time_delta_seconds END) AS sample_time_delta_seconds_40s,
    MAX(CASE WHEN sample_offset_seconds = 10 THEN sampled_round_time_from_freeze_end END) AS sampled_round_time_from_freeze_end_10s,
    MAX(CASE WHEN sample_offset_seconds = 25 THEN sampled_round_time_from_freeze_end END) AS sampled_round_time_from_freeze_end_25s,
    MAX(CASE WHEN sample_offset_seconds = 40 THEN sampled_round_time_from_freeze_end END) AS sampled_round_time_from_freeze_end_40s
  FROM main.gold_powerbi.v_player_position_samples
  GROUP BY
    match_id,
    map_partition,
    round_num,
    match_date,
    match_datetime,
    map_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_team_hltv_id,
    player_identity_status,
    player_name,
    player_display_name,
    player_raw_name,
    player_team_id,
    player_team,
    clan_name,
    team_hltv_id,
    team_canonical_name,
    team_identity_status,
    team_name,
    team_clan_name,
    team_raw_clan_name,
    buy_type,
    round_won,
    round_end_reason_name,
    objective,
    opening_kill,
    opening_death,
    kast_round,
    survived,
    got_traded,
    multikill_class
)
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(round_num AS INT) AS round_num,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(player_steam_id AS varchar) AS player_steam_id,
  CAST(player_hltv_id AS INT) AS player_hltv_id,
  CAST(player_canonical_name AS varchar) AS player_canonical_name,
  CAST(player_team_hltv_id AS INT) AS player_team_hltv_id,
  CAST(player_identity_status AS varchar) AS player_identity_status,
  CAST(player_name AS varchar) AS player_name,
  CAST(player_display_name AS varchar) AS player_display_name,
  CAST(player_raw_name AS varchar) AS player_raw_name,
  CAST(player_team_id AS INT) AS player_team_id,
  CAST(player_team AS varchar) AS player_team,
  CAST(clan_name AS varchar) AS clan_name,
  CAST(team_hltv_id AS INT) AS team_hltv_id,
  CAST(team_canonical_name AS varchar) AS team_canonical_name,
  CAST(team_identity_status AS varchar) AS team_identity_status,
  CAST(team_name AS varchar) AS team_name,
  CAST(team_clan_name AS varchar) AS team_clan_name,
  CAST(team_raw_clan_name AS varchar) AS team_raw_clan_name,
  CAST(buy_type AS varchar) AS buy_type,
  CAST(round_won AS INT) AS round_won,
  CAST(round_end_reason_name AS varchar) AS round_end_reason_name,
  CAST(objective AS varchar) AS objective,
  CAST(opening_kill AS INT) AS opening_kill,
  CAST(opening_death AS INT) AS opening_death,
  CAST(kast_round AS INT) AS kast_round,
  CAST(survived AS INT) AS survived,
  CAST(got_traded AS INT) AS got_traded,
  CAST(multikill_class AS varchar) AS multikill_class,
  CAST(place_10s AS varchar) AS place_10s,
  CAST(place_25s AS varchar) AS place_25s,
  CAST(place_40s AS varchar) AS place_40s,
  CAST(sample_time_delta_seconds_10s AS DOUBLE) AS sample_time_delta_seconds_10s,
  CAST(sample_time_delta_seconds_25s AS DOUBLE) AS sample_time_delta_seconds_25s,
  CAST(sample_time_delta_seconds_40s AS DOUBLE) AS sample_time_delta_seconds_40s,
  CAST(sampled_round_time_from_freeze_end_10s AS DOUBLE) AS sampled_round_time_from_freeze_end_10s,
  CAST(sampled_round_time_from_freeze_end_25s AS DOUBLE) AS sampled_round_time_from_freeze_end_25s,
  CAST(sampled_round_time_from_freeze_end_40s AS DOUBLE) AS sampled_round_time_from_freeze_end_40s,
  CAST(CONCAT(
    COALESCE(place_10s, 'UNKNOWN'),
    ' -> ',
    COALESCE(place_25s, 'UNKNOWN'),
    ' -> ',
    COALESCE(place_40s, 'UNKNOWN')
  ) AS varchar) AS path_label
FROM pivoted;

-- -----------------------------------------------------------------------------
-- Player position tendency aggregate for Power BI occupancy analysis.
-- Grain: (map_name, player_steam_id, player_team, sample_offset_seconds, player_last_place_name)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_player_position_tendencies AS
WITH grouped AS (
  SELECT
    COALESCE(prs.map_name, trs.map_name) AS map_name,
    pos.player_steam_id,
    prs.player_hltv_id,
    prs.player_canonical_name,
    prs.player_team_hltv_id,
    prs.player_identity_status,
    COALESCE(prs.player_canonical_name, prs.player_name) AS player_name,
    COALESCE(prs.player_canonical_name, prs.player_name) AS player_display_name,
    prs.player_name AS player_raw_name,
    COALESCE(prs.player_team_id, pos.player_team_id) AS player_team_id,
    COALESCE(prs.player_side, pos.player_side) AS player_team,
    prs.player_clan_name AS clan_name,
    trs.team_hltv_id,
    trs.team_canonical_name,
    trs.team_identity_status,
    COALESCE(trs.team_canonical_name, trs.team_clan_name) AS team_name,
    trs.team_clan_name,
    pos.sample_offset_seconds,
    pos.player_last_place_name,
    COUNT(*) AS sample_count
  FROM main.gold.gold_player_position_samples pos
  LEFT JOIN main.gold.gold_player_round_stats prs
    ON pos.match_id = prs.match_id
   AND pos.map_partition = prs.map_partition
   AND pos.round_num = prs.round_num
   AND pos.player_steam_id = prs.player_steam_id
  LEFT JOIN main.gold.gold_team_round_stats trs
    ON pos.match_id = trs.match_id
   AND pos.map_partition = trs.map_partition
   AND pos.round_num = trs.round_num
   AND COALESCE(prs.player_team_id, pos.player_team_id) = trs.team_id
  GROUP BY
    COALESCE(prs.map_name, trs.map_name),
    pos.player_steam_id,
    prs.player_hltv_id,
    prs.player_canonical_name,
    prs.player_team_hltv_id,
    prs.player_identity_status,
    COALESCE(prs.player_canonical_name, prs.player_name),
    prs.player_name,
    COALESCE(prs.player_team_id, pos.player_team_id),
    COALESCE(prs.player_side, pos.player_side),
    prs.player_clan_name,
    trs.team_hltv_id,
    trs.team_canonical_name,
    trs.team_identity_status,
    COALESCE(trs.team_canonical_name, trs.team_clan_name),
    trs.team_clan_name,
    pos.sample_offset_seconds,
    pos.player_last_place_name
),
with_totals AS (
  SELECT
    map_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_team_hltv_id,
    player_identity_status,
    player_name,
    player_display_name,
    player_raw_name,
    player_team_id,
    player_team,
    clan_name,
    team_hltv_id,
    team_canonical_name,
    team_identity_status,
    team_name,
    team_clan_name,
    sample_offset_seconds,
    player_last_place_name,
    sample_count,
    SUM(sample_count) OVER (
      PARTITION BY map_name, player_steam_id, player_team, sample_offset_seconds
    ) AS total_samples
  FROM grouped
)
SELECT
  CAST(map_name AS varchar) AS map_name,
  CAST(player_steam_id AS varchar) AS player_steam_id,
  CAST(player_hltv_id AS INT) AS player_hltv_id,
  CAST(player_canonical_name AS varchar) AS player_canonical_name,
  CAST(player_team_hltv_id AS INT) AS player_team_hltv_id,
  CAST(player_identity_status AS varchar) AS player_identity_status,
  CAST(player_name AS varchar) AS player_name,
  CAST(player_display_name AS varchar) AS player_display_name,
  CAST(player_raw_name AS varchar) AS player_raw_name,
  CAST(player_team_id AS INT) AS player_team_id,
  CAST(player_team AS varchar) AS player_team,
  CAST(clan_name AS varchar) AS clan_name,
  CAST(team_hltv_id AS INT) AS team_hltv_id,
  CAST(team_canonical_name AS varchar) AS team_canonical_name,
  CAST(team_identity_status AS varchar) AS team_identity_status,
  CAST(team_name AS varchar) AS team_name,
  CAST(team_clan_name AS varchar) AS team_clan_name,
  CAST(team_clan_name AS varchar) AS team_raw_clan_name,
  CAST(sample_offset_seconds AS INT) AS sample_offset_seconds,
  CAST(player_last_place_name AS varchar) AS player_last_place_name,
  CAST(sample_count AS BIGINT) AS sample_count,
  CAST(total_samples AS BIGINT) AS total_samples,
  CAST(
    CASE
      WHEN total_samples > 0 THEN CAST(sample_count AS DOUBLE) / CAST(total_samples AS DOUBLE)
      ELSE NULL
    END AS DOUBLE
  ) AS place_sample_share
FROM with_totals;

-- -----------------------------------------------------------------------------
-- Opening duel mart.
-- Grain: (match_id, map_partition, round_num)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_opening_duels AS
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(round_num AS INT) AS round_num,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(opening_kill_tick AS BIGINT) AS opening_kill_tick,
  CAST(opening_killer_steam_id AS varchar) AS opening_killer_steam_id,
  CAST(opening_killer_name AS varchar) AS opening_killer_name,
  CAST(opening_killer_team_id AS INT) AS opening_killer_team_id,
  CAST(opening_killer_side AS varchar) AS opening_killer_side,
  CAST(opening_killer_last_place_name AS varchar) AS opening_killer_last_place_name,
  CAST(opening_victim_steam_id AS varchar) AS opening_victim_steam_id,
  CAST(opening_victim_name AS varchar) AS opening_victim_name,
  CAST(opening_victim_team_id AS INT) AS opening_victim_team_id,
  CAST(opening_victim_side AS varchar) AS opening_victim_side,
  CAST(opening_victim_last_place_name AS varchar) AS opening_victim_last_place_name,
  CAST(opening_weapon AS varchar) AS opening_weapon,
  CAST(opening_weapon_class AS varchar) AS opening_weapon_class,
  CAST(opening_is_headshot AS BOOLEAN) AS opening_is_headshot,
  CAST(opening_is_wallbang AS BOOLEAN) AS opening_is_wallbang
FROM main.gold.gold_opening_duels;

-- -----------------------------------------------------------------------------
-- Objective mart.
-- Grain: (match_id, map_partition, round_num)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_objective_events AS
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(round_num AS INT) AS round_num,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(plant_attempts AS INT) AS plant_attempts,
  CAST(successful_plants AS INT) AS successful_plants,
  CAST(bomb_site AS varchar) AS bomb_site,
  CAST(planting_clan_name AS varchar) AS planting_clan_name,
  CAST(defuse_attempts AS INT) AS defuse_attempts,
  CAST(successful_defuses AS INT) AS successful_defuses,
  CAST(defusing_clan_name AS varchar) AS defusing_clan_name,
  CAST(seconds_from_plant_to_successful_defuse AS DOUBLE) AS seconds_from_plant_to_successful_defuse,
  CAST(objective_outcome AS varchar) AS objective_outcome,
  CAST(round_end_reason_name AS varchar) AS round_end_reason_name
FROM main.gold.gold_objective_events;

-- -----------------------------------------------------------------------------
-- Economy mart.
-- Grain: (match_id, map_partition, round_num, team_id)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_economy_round AS
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(round_num AS INT) AS round_num,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(team_id AS INT) AS team_id,
  CAST(team_side AS varchar) AS team,
  CAST(team_clan_name AS varchar) AS clan_name,
  CAST(freeze_start_money AS DOUBLE) AS freeze_start_money,
  CAST(freeze_start_equipment_value AS DOUBLE) AS freeze_start_equipment_value,
  CAST(freeze_end_money AS DOUBLE) AS freeze_end_money,
  CAST(freeze_end_equipment_value AS DOUBLE) AS freeze_end_equipment_value,
  CAST(freeze_start_money - freeze_end_money AS BIGINT) AS freeze_spend,
  CAST(buy_type AS varchar) AS buy_type
FROM main.gold.gold_economy_round;

-- -----------------------------------------------------------------------------
-- Utility impact mart.
-- Grain: (match_id, map_partition, round_num, player_steam_id)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW main.gold_powerbi.v_utility_impact AS
SELECT
  CAST(match_id AS varchar) AS match_id,
  CAST(map_partition AS INT) AS map_partition,
  CAST(round_num AS INT) AS round_num,
  CAST(match_date AS DATE) AS match_date,
  CAST(match_datetime AS TIMESTAMP) AS match_datetime,
  CAST(map_name AS varchar) AS map_name,
  CAST(player_steam_id AS varchar) AS player_steam_id,
  CAST(player_name AS varchar) AS player_name,
  CAST(player_team_id AS INT) AS player_team_id,
  CAST(player_side AS varchar) AS player_team,
  CAST(player_hltv_id AS INT) AS player_hltv_id,
  CAST(flashes_thrown AS INT) AS flashes_thrown,
  CAST(enemy_flashes AS INT) AS enemy_flashes,
  CAST(enemy_flash_duration_seconds AS DOUBLE) AS enemy_flash_duration_seconds,
  CAST(flash_assists AS INT) AS flash_assists,
  CAST(grenades_thrown AS INT) AS grenades_thrown,
  CAST(flash_grenades_thrown AS INT) AS flash_grenades_thrown,
  CAST(he_grenades_thrown AS INT) AS he_grenades_thrown,
  CAST(smokes_thrown AS INT) AS smokes_thrown,
  CAST(grenade_damage AS DOUBLE) AS grenade_damage,
  CAST(total_utility_actions AS INT) AS total_utility_actions
FROM main.gold.gold_utility_impact;
