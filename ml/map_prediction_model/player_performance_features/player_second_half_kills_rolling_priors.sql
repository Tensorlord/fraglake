-- =============================================================================
-- player_second_half_kills_rolling_priors.sql
-- -----------------------------------------------------------------------------
-- Leakage-safe historical player, team, opponent, and pace priors for
-- player_second_half_kills_v1.
--
-- Grain:
--   one row per (match_id, map_partition, player_steam_id)
--
-- Leakage policy:
--   every historical window excludes the current match_id and requires
--   hist.match_datetime to be strictly earlier than the current map. Same-match,
--   same-timestamp, and future rows are therefore not eligible for any prior.
--
-- Feature policy:
--   priors use completed prior maps from gold player-round aggregates. They do
--   not depend on economy fields and do not use current-map second-half labels.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE VIEW hltv_ml.v_player_second_half_kills_rolling_priors AS
WITH player_map_team_context AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    MAX_BY(prs.player_team_hltv_id, prs.round_num) AS player_team_hltv_id
  FROM main.gold.gold_player_round_stats prs
  WHERE prs.round_num BETWEEN 1 AND 12
    AND prs.player_steam_id IS NOT NULL
    AND prs.player_team_hltv_id IS NOT NULL
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
current_context AS (
  SELECT
    gb.match_id,
    gb.map_partition,
    gb.player_steam_id,
    gb.match_key,
    gb.match_date,
    gb.match_datetime,
    gb.map_name,
    pmtc.player_team_hltv_id,
    gb.team1_hltv_id,
    gb.team2_hltv_id,
    gb.second_half_side,
    CASE
      WHEN pmtc.player_team_hltv_id = gb.team1_hltv_id THEN gb.team2_hltv_id
      WHEN pmtc.player_team_hltv_id = gb.team2_hltv_id THEN gb.team1_hltv_id
      ELSE NULL
    END AS opponent_team_hltv_id
  FROM hltv_ml.v_player_second_half_kills_gold_base gb
  INNER JOIN player_map_team_context pmtc
    ON pmtc.match_id = gb.match_id
   AND pmtc.map_partition = gb.map_partition
   AND pmtc.player_steam_id = gb.player_steam_id
  WHERE gb.match_datetime IS NOT NULL
    AND gb.player_steam_id IS NOT NULL
    AND pmtc.player_team_hltv_id IS NOT NULL
),
historical_player_deaths AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    SUM(COALESCE(prs.deaths, 0)) AS player_total_deaths
  FROM main.gold.gold_player_round_stats prs
  WHERE prs.round_num >= 1
    AND prs.player_steam_id IS NOT NULL
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
historical_player_maps AS (
  SELECT
    gb.match_id,
    gb.map_partition,
    gb.player_steam_id,
    gb.match_datetime,
    gb.map_name,
    pmtc.player_team_hltv_id,
    gb.second_half_side,
    CAST(gb.first_half_player_rounds + gb.player_future_round_count AS BIGINT) AS player_total_rounds,
    CAST(COALESCE(gb.first_half_kills, 0) + COALESCE(gb.future_kills_r13_plus, 0) AS BIGINT) AS player_total_kills,
    CAST(COALESCE(hpd.player_total_deaths, 0) AS BIGINT) AS player_total_deaths
  FROM hltv_ml.v_player_second_half_kills_gold_base gb
  INNER JOIN player_map_team_context pmtc
    ON pmtc.match_id = gb.match_id
   AND pmtc.map_partition = gb.map_partition
   AND pmtc.player_steam_id = gb.player_steam_id
  LEFT JOIN historical_player_deaths hpd
    ON hpd.match_id = gb.match_id
   AND hpd.map_partition = gb.map_partition
   AND hpd.player_steam_id = gb.player_steam_id
  WHERE gb.match_datetime IS NOT NULL
    AND gb.player_steam_id IS NOT NULL
    AND pmtc.player_team_hltv_id IS NOT NULL
    AND gb.first_half_player_rounds + gb.player_future_round_count > 0
),
historical_team_maps AS (
  SELECT
    hist.match_id,
    hist.map_partition,
    hist.match_datetime,
    hist.map_name,
    hist.player_team_hltv_id AS team_hltv_id,
    MAX(hist.player_total_rounds) AS team_rounds,
    SUM(hist.player_total_kills) AS team_total_kills,
    SUM(hist.player_total_deaths) AS team_total_deaths
  FROM historical_player_maps hist
  GROUP BY
    hist.match_id,
    hist.map_partition,
    hist.match_datetime,
    hist.map_name,
    hist.player_team_hltv_id
),
current_to_player_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.player_total_kills,
    hist.player_total_rounds,
    ROW_NUMBER() OVER (
      PARTITION BY c.match_id, c.map_partition, c.player_steam_id
      ORDER BY hist.match_datetime DESC, hist.match_id DESC, hist.map_partition DESC
    ) AS history_rank
  FROM current_context c
  INNER JOIN historical_player_maps hist
    ON hist.player_steam_id = c.player_steam_id
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
),
player_recent_priors AS (
  SELECT
    cph.match_id,
    cph.map_partition,
    cph.player_steam_id,
    COUNT(*) AS player_recent_prior_match_count,
    CAST(SUM(CASE WHEN cph.history_rank <= 3 THEN cph.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cph.history_rank <= 3 THEN cph.player_total_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS player_recent_kills_per_round_prior_3,
    CAST(SUM(CASE WHEN cph.history_rank <= 5 THEN cph.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cph.history_rank <= 5 THEN cph.player_total_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS player_recent_kills_per_round_prior_5,
    CAST(SUM(CASE WHEN cph.history_rank <= 10 THEN cph.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cph.history_rank <= 10 THEN cph.player_total_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS player_recent_kills_per_round_prior_10
  FROM current_to_player_history cph
  GROUP BY cph.match_id, cph.map_partition, cph.player_steam_id
),
current_to_player_map_side_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.player_total_kills,
    hist.player_total_rounds
  FROM current_context c
  INNER JOIN historical_player_maps hist
    ON hist.player_steam_id = c.player_steam_id
   AND hist.map_name = c.map_name
   AND hist.second_half_side = c.second_half_side
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
),
player_map_side_priors AS (
  SELECT
    cpms.match_id,
    cpms.map_partition,
    cpms.player_steam_id,
    COUNT(*) AS player_map_side_prior_match_count,
    CAST(SUM(cpms.player_total_kills) AS DOUBLE)
      / NULLIF(CAST(SUM(cpms.player_total_rounds) AS DOUBLE), 0.0)
      AS player_map_side_kills_per_round_prior
  FROM current_to_player_map_side_history cpms
  GROUP BY cpms.match_id, cpms.map_partition, cpms.player_steam_id
),
current_to_player_team_share_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.player_total_kills,
    htm.team_total_kills,
    ROW_NUMBER() OVER (
      PARTITION BY c.match_id, c.map_partition, c.player_steam_id
      ORDER BY hist.match_datetime DESC, hist.match_id DESC, hist.map_partition DESC
    ) AS history_rank
  FROM current_context c
  INNER JOIN historical_player_maps hist
    ON hist.player_steam_id = c.player_steam_id
   AND hist.player_team_hltv_id = c.player_team_hltv_id
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
  INNER JOIN historical_team_maps htm
    ON htm.match_id = hist.match_id
   AND htm.map_partition = hist.map_partition
   AND htm.team_hltv_id = hist.player_team_hltv_id
  WHERE htm.team_total_kills > 0
),
player_team_share_priors AS (
  SELECT
    cptsh.match_id,
    cptsh.map_partition,
    cptsh.player_steam_id,
    COUNT(*) AS player_team_share_prior_match_count,
    CAST(SUM(CASE WHEN cptsh.history_rank <= 5 THEN cptsh.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cptsh.history_rank <= 5 THEN cptsh.team_total_kills ELSE 0 END) AS DOUBLE), 0.0)
      AS player_team_kill_share_prior_5,
    CAST(SUM(CASE WHEN cptsh.history_rank <= 10 THEN cptsh.player_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cptsh.history_rank <= 10 THEN cptsh.team_total_kills ELSE 0 END) AS DOUBLE), 0.0)
      AS player_team_kill_share_prior_10
  FROM current_to_player_team_share_history cptsh
  GROUP BY cptsh.match_id, cptsh.map_partition, cptsh.player_steam_id
),
current_to_team_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.team_total_kills,
    hist.team_rounds,
    ROW_NUMBER() OVER (
      PARTITION BY c.match_id, c.map_partition, c.player_steam_id
      ORDER BY hist.match_datetime DESC, hist.match_id DESC, hist.map_partition DESC
    ) AS history_rank
  FROM current_context c
  INNER JOIN historical_team_maps hist
    ON hist.team_hltv_id = c.player_team_hltv_id
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
  WHERE hist.team_rounds > 0
),
team_pace_priors AS (
  SELECT
    cth.match_id,
    cth.map_partition,
    cth.player_steam_id,
    COUNT(*) AS team_pace_prior_match_count,
    CAST(SUM(CASE WHEN cth.history_rank <= 10 THEN cth.team_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cth.history_rank <= 10 THEN cth.team_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS team_kills_per_round_prior_10,
    CAST(SUM(CASE WHEN cth.history_rank <= 10 THEN cth.team_rounds ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN cth.history_rank <= 10 THEN 1 ELSE 0 END) AS DOUBLE), 0.0)
      AS team_rounds_per_map_prior_10
  FROM current_to_team_history cth
  GROUP BY cth.match_id, cth.map_partition, cth.player_steam_id
),
current_to_opponent_history AS (
  SELECT
    c.match_id,
    c.map_partition,
    c.player_steam_id,
    hist.team_total_deaths,
    hist.team_total_kills,
    hist.team_rounds,
    ROW_NUMBER() OVER (
      PARTITION BY c.match_id, c.map_partition, c.player_steam_id
      ORDER BY hist.match_datetime DESC, hist.match_id DESC, hist.map_partition DESC
    ) AS history_rank
  FROM current_context c
  INNER JOIN historical_team_maps hist
    ON hist.team_hltv_id = c.opponent_team_hltv_id
   AND hist.match_datetime < c.match_datetime
   AND hist.match_id <> c.match_id
  WHERE hist.team_rounds > 0
),
opponent_defense_priors AS (
  SELECT
    ctoh.match_id,
    ctoh.map_partition,
    ctoh.player_steam_id,
    COUNT(*) AS opponent_defense_prior_match_count,
    CAST(SUM(CASE WHEN ctoh.history_rank <= 10 THEN ctoh.team_total_deaths ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN ctoh.history_rank <= 10 THEN ctoh.team_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS opponent_deaths_allowed_per_round_prior_10,
    CAST(SUM(CASE WHEN ctoh.history_rank <= 10 THEN ctoh.team_total_kills ELSE 0 END) AS DOUBLE)
      / NULLIF(CAST(SUM(CASE WHEN ctoh.history_rank <= 10 THEN ctoh.team_rounds ELSE 0 END) AS DOUBLE), 0.0)
      AS opponent_kills_per_round_prior_10
  FROM current_to_opponent_history ctoh
  GROUP BY ctoh.match_id, ctoh.map_partition, ctoh.player_steam_id
)
SELECT
  c.match_id,
  c.map_partition,
  c.player_steam_id,
  c.match_key,
  c.match_date,
  c.match_datetime,
  c.map_name,
  c.player_team_hltv_id,
  c.opponent_team_hltv_id,
  c.second_half_side,
  CAST(COALESCE(prp.player_recent_prior_match_count, 0) AS BIGINT) AS player_recent_prior_match_count,
  CAST(prp.player_recent_kills_per_round_prior_3 AS DOUBLE) AS player_recent_kills_per_round_prior_3,
  CAST(prp.player_recent_kills_per_round_prior_5 AS DOUBLE) AS player_recent_kills_per_round_prior_5,
  CAST(prp.player_recent_kills_per_round_prior_10 AS DOUBLE) AS player_recent_kills_per_round_prior_10,
  CAST(COALESCE(pmsp.player_map_side_prior_match_count, 0) AS BIGINT) AS player_map_side_prior_match_count,
  CAST(pmsp.player_map_side_kills_per_round_prior AS DOUBLE) AS player_map_side_kills_per_round_prior,
  CAST(COALESCE(ptsp.player_team_share_prior_match_count, 0) AS BIGINT) AS player_team_share_prior_match_count,
  CAST(ptsp.player_team_kill_share_prior_5 AS DOUBLE) AS player_team_kill_share_prior_5,
  CAST(ptsp.player_team_kill_share_prior_10 AS DOUBLE) AS player_team_kill_share_prior_10,
  CAST(COALESCE(tpp.team_pace_prior_match_count, 0) AS BIGINT) AS team_pace_prior_match_count,
  CAST(tpp.team_kills_per_round_prior_10 AS DOUBLE) AS team_kills_per_round_prior_10,
  CAST(tpp.team_rounds_per_map_prior_10 AS DOUBLE) AS team_rounds_per_map_prior_10,
  CAST(COALESCE(odp.opponent_defense_prior_match_count, 0) AS BIGINT) AS opponent_defense_prior_match_count,
  CAST(odp.opponent_deaths_allowed_per_round_prior_10 AS DOUBLE) AS opponent_deaths_allowed_per_round_prior_10,
  CAST(odp.opponent_kills_per_round_prior_10 AS DOUBLE) AS opponent_kills_per_round_prior_10,
  CASE WHEN COALESCE(prp.player_recent_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS player_recent_history_missing,
  CASE WHEN COALESCE(pmsp.player_map_side_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS player_map_side_history_missing,
  CASE WHEN COALESCE(ptsp.player_team_share_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS player_team_share_history_missing,
  CASE WHEN COALESCE(tpp.team_pace_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS team_pace_history_missing,
  CASE WHEN COALESCE(odp.opponent_defense_prior_match_count, 0) = 0 THEN 1 ELSE 0 END AS opponent_defense_history_missing,
  LEAST(
    CAST(COALESCE(prp.player_recent_prior_match_count, 0) AS BIGINT),
    CAST(COALESCE(tpp.team_pace_prior_match_count, 0) AS BIGINT),
    CAST(COALESCE(odp.opponent_defense_prior_match_count, 0) AS BIGINT)
  ) AS prior_history_min_match_count,
  CASE
    WHEN LEAST(
      COALESCE(prp.player_recent_prior_match_count, 0),
      COALESCE(tpp.team_pace_prior_match_count, 0),
      COALESCE(odp.opponent_defense_prior_match_count, 0)
    ) = 0 THEN 'none'
    WHEN LEAST(
      COALESCE(prp.player_recent_prior_match_count, 0),
      COALESCE(tpp.team_pace_prior_match_count, 0),
      COALESCE(odp.opponent_defense_prior_match_count, 0)
    ) < 3 THEN 'low'
    WHEN LEAST(
      COALESCE(prp.player_recent_prior_match_count, 0),
      COALESCE(tpp.team_pace_prior_match_count, 0),
      COALESCE(odp.opponent_defense_prior_match_count, 0)
    ) < 10 THEN 'medium'
    ELSE 'high'
  END AS prior_history_depth_bucket
FROM current_context c
LEFT JOIN player_recent_priors prp
  ON prp.match_id = c.match_id
 AND prp.map_partition = c.map_partition
 AND prp.player_steam_id = c.player_steam_id
LEFT JOIN player_map_side_priors pmsp
  ON pmsp.match_id = c.match_id
 AND pmsp.map_partition = c.map_partition
 AND pmsp.player_steam_id = c.player_steam_id
LEFT JOIN player_team_share_priors ptsp
  ON ptsp.match_id = c.match_id
 AND ptsp.map_partition = c.map_partition
 AND ptsp.player_steam_id = c.player_steam_id
LEFT JOIN team_pace_priors tpp
  ON tpp.match_id = c.match_id
 AND tpp.map_partition = c.map_partition
 AND tpp.player_steam_id = c.player_steam_id
LEFT JOIN opponent_defense_priors odp
  ON odp.match_id = c.match_id
 AND odp.map_partition = c.map_partition
 AND odp.player_steam_id = c.player_steam_id;

-- Reviewer profiling helper, intentionally left commented for Trino execution:
-- EXPLAIN
-- SELECT *
-- FROM hltv_ml.v_player_second_half_kills_rolling_priors
-- WHERE match_datetime >= current_timestamp - INTERVAL '30' day
-- LIMIT 100;
--
-- SELECT
--   COUNT(*) AS rows,
--   COUNT(DISTINCT CAST(match_id AS VARCHAR) || ':' || CAST(map_partition AS VARCHAR) || ':' || CAST(player_steam_id AS VARCHAR)) AS distinct_grain,
--   SUM(player_recent_history_missing) AS player_recent_missing_rows,
--   SUM(team_pace_history_missing) AS team_pace_missing_rows,
--   SUM(opponent_defense_history_missing) AS opponent_defense_missing_rows
-- FROM hltv_ml.v_player_second_half_kills_rolling_priors
-- WHERE match_datetime >= current_timestamp - INTERVAL '30' day;
