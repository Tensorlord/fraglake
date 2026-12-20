-- =============================================================================
-- player_second_half_kills_contact_features.sql
-- -----------------------------------------------------------------------------
-- Silver-derived contact and route tendency features for player second-half kills.
--
-- Grain:
--   one row per (match_id, map_partition, player_steam_id)
--
-- Leakage policy:
--   historical contact windows exclude the current match_id and require
--   historical match_datetime to be strictly earlier than the current map.
--
-- Location/contact signal policy:
--   place and contact/site tendencies are read from
--   hltv_ml.player_second_half_kills_contact_history_rollups, which is refreshed
--   from main.silver.kill_events and main.silver.damage_events. This public
--   feature view avoids rescanning silver events or gold team-round history
--   during final dataset/materialized-relation reads.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE VIEW hltv_ml.v_player_second_half_kills_contact_features AS
WITH current_player_maps AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    MAX(prs.match_key) AS match_key,
    MAX(prs.match_date) AS match_date,
    MAX(prs.match_datetime) AS match_datetime,
    LOWER(TRIM(MAX(prs.map_name))) AS map_name,
    MAX(prs.team1_hltv_id) AS team1_hltv_id,
    MAX(prs.team2_hltv_id) AS team2_hltv_id,
    MAX_BY(prs.player_team_hltv_id, prs.round_num) AS player_team_hltv_id,
    MAX_BY(UPPER(TRIM(prs.player_side)), prs.round_num) AS player_first_half_final_side,
    COUNT(DISTINCT prs.round_num) AS player_first_half_rounds_observed
  FROM main.gold.gold_player_round_stats prs
  WHERE prs.round_num BETWEEN 1 AND 12
    AND prs.player_steam_id IS NOT NULL
    AND prs.match_datetime IS NOT NULL
    AND prs.map_name IS NOT NULL
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
current_context AS (
  SELECT
    c.*,
    CASE
      WHEN c.player_team_hltv_id = c.team1_hltv_id THEN c.team2_hltv_id
      WHEN c.player_team_hltv_id = c.team2_hltv_id THEN c.team1_hltv_id
      ELSE NULL
    END AS opponent_team_hltv_id,
    CASE
      WHEN c.player_first_half_final_side = 'T' THEN 'CT'
      WHEN c.player_first_half_final_side = 'CT' THEN 'T'
      ELSE NULL
    END AS player_second_half_side
  FROM current_player_maps c
),
contact_rollups AS (
  SELECT
    chr.match_id,
    chr.map_partition,
    chr.player_steam_id,
    chr.rollup_type,
    chr.place_name,
    chr.contact_site,
    chr.player_event_count,
    chr.player_damage_sum,
    chr.player_match_count,
    chr.opponent_t_event_count,
    chr.opponent_t_attack_event_count,
    chr.opponent_t_damage_sum,
    chr.opponent_t_match_count
  FROM hltv_ml.player_second_half_kills_contact_history_rollups chr
),
combined_contact_match_depth AS (
  SELECT
    cr.match_id,
    cr.map_partition,
    cr.player_steam_id,
    MAX(cr.player_match_count) AS player_contact_prior_match_count,
    MAX(cr.opponent_t_match_count) AS opponent_t_contact_prior_match_count
  FROM contact_rollups cr
  WHERE cr.rollup_type = 'match_depth'
  GROUP BY cr.match_id, cr.map_partition, cr.player_steam_id
),
combined_place_distribution AS (
  SELECT
    cr.match_id,
    cr.map_partition,
    cr.player_steam_id,
    cr.place_name,
    cr.player_event_count AS player_place_event_count,
    cr.player_damage_sum AS player_place_damage_sum,
    cr.player_match_count AS player_place_match_count,
    cr.opponent_t_event_count AS opponent_t_place_event_count,
    cr.opponent_t_attack_event_count AS opponent_t_place_attack_event_count,
    cr.opponent_t_damage_sum AS opponent_t_place_damage_sum,
    cr.opponent_t_match_count AS opponent_t_place_match_count
  FROM contact_rollups cr
  WHERE cr.rollup_type = 'place'
    AND (cr.player_event_count > 0.0 OR cr.opponent_t_event_count > 0.0)
),
player_contact_totals AS (
  SELECT
    cpd.match_id,
    cpd.map_partition,
    cpd.player_steam_id,
    SUM(cpd.player_place_event_count) AS player_contact_prior_event_count,
    SUM(cpd.player_place_damage_sum) AS player_contact_prior_damage_sum,
    SUM(cpd.player_place_match_count) AS player_contact_prior_match_place_count,
    SUM(CASE WHEN cpd.player_place_event_count > 0.0 THEN 1 ELSE 0 END) AS player_contact_prior_place_count
  FROM combined_place_distribution cpd
  GROUP BY cpd.match_id, cpd.map_partition, cpd.player_steam_id
),
player_place_shares AS (
  SELECT
    cpd.match_id,
    cpd.map_partition,
    cpd.player_steam_id,
    cpd.place_name,
    cpd.player_place_event_count,
    cpd.player_place_damage_sum,
    cpd.player_place_match_count,
    cpd.player_place_event_count / NULLIF(pct.player_contact_prior_event_count, 0) AS player_place_event_share
  FROM combined_place_distribution cpd
  INNER JOIN player_contact_totals pct
    ON pct.match_id = cpd.match_id
   AND pct.map_partition = cpd.map_partition
   AND pct.player_steam_id = cpd.player_steam_id
  WHERE cpd.player_place_event_count > 0.0
),
opponent_t_contact_totals AS (
  SELECT
    cpd.match_id,
    cpd.map_partition,
    cpd.player_steam_id,
    SUM(cpd.opponent_t_place_event_count) AS opponent_t_contact_prior_event_count,
    SUM(cpd.opponent_t_place_attack_event_count) AS opponent_t_attack_prior_event_count,
    SUM(cpd.opponent_t_place_damage_sum) AS opponent_t_contact_prior_damage_sum,
    SUM(cpd.opponent_t_place_match_count) AS opponent_t_contact_prior_match_place_count,
    SUM(CASE WHEN cpd.opponent_t_place_event_count > 0.0 THEN 1 ELSE 0 END) AS opponent_t_contact_prior_place_count
  FROM combined_place_distribution cpd
  GROUP BY cpd.match_id, cpd.map_partition, cpd.player_steam_id
),
opponent_t_place_shares AS (
  SELECT
    cpd.match_id,
    cpd.map_partition,
    cpd.player_steam_id,
    cpd.place_name,
    cpd.opponent_t_place_event_count,
    cpd.opponent_t_place_attack_event_count,
    cpd.opponent_t_place_damage_sum,
    cpd.opponent_t_place_match_count,
    cpd.opponent_t_place_event_count / NULLIF(otct.opponent_t_contact_prior_event_count, 0) AS opponent_t_place_event_share,
    cpd.opponent_t_place_attack_event_count / NULLIF(otct.opponent_t_attack_prior_event_count, 0) AS opponent_t_place_attack_share
  FROM combined_place_distribution cpd
  INNER JOIN opponent_t_contact_totals otct
    ON otct.match_id = cpd.match_id
   AND otct.map_partition = cpd.map_partition
   AND otct.player_steam_id = cpd.player_steam_id
  WHERE cpd.opponent_t_place_event_count > 0.0
),
place_overlap AS (
  SELECT
    pps.match_id,
    pps.map_partition,
    pps.player_steam_id,
    SUM(LEAST(pps.player_place_event_share, COALESCE(ots.opponent_t_place_event_share, 0.0))) AS player_opponent_t_place_overlap_score,
    SUM(CASE WHEN ots.place_name IS NOT NULL THEN pps.player_place_event_count ELSE 0.0 END)
      / NULLIF(MAX(pct.player_contact_prior_event_count), 0) AS player_contact_places_covered_by_opponent_t_rate
  FROM player_place_shares pps
  INNER JOIN player_contact_totals pct
    ON pct.match_id = pps.match_id
   AND pct.map_partition = pps.map_partition
   AND pct.player_steam_id = pps.player_steam_id
  LEFT JOIN opponent_t_place_shares ots
    ON ots.match_id = pps.match_id
   AND ots.map_partition = pps.map_partition
   AND ots.player_steam_id = pps.player_steam_id
   AND ots.place_name = pps.place_name
  GROUP BY pps.match_id, pps.map_partition, pps.player_steam_id
),
opponent_place_coverage AS (
  SELECT
    ots.match_id,
    ots.map_partition,
    ots.player_steam_id,
    SUM(CASE WHEN pps.place_name IS NOT NULL THEN ots.opponent_t_place_event_count ELSE 0.0 END)
      / NULLIF(MAX(otct.opponent_t_contact_prior_event_count), 0) AS opponent_t_places_covered_by_player_rate
  FROM opponent_t_place_shares ots
  INNER JOIN opponent_t_contact_totals otct
    ON otct.match_id = ots.match_id
   AND otct.map_partition = ots.map_partition
   AND otct.player_steam_id = ots.player_steam_id
  LEFT JOIN player_place_shares pps
    ON pps.match_id = ots.match_id
   AND pps.map_partition = ots.map_partition
   AND pps.player_steam_id = ots.player_steam_id
   AND pps.place_name = ots.place_name
  GROUP BY ots.match_id, ots.map_partition, ots.player_steam_id
),
combined_site_distribution AS (
  SELECT
    cr.match_id,
    cr.map_partition,
    cr.player_steam_id,
    cr.contact_site,
    cr.player_event_count AS player_site_event_count,
    cr.opponent_t_event_count AS opponent_t_site_event_count,
    cr.opponent_t_attack_event_count AS opponent_t_site_attack_event_count
  FROM contact_rollups cr
  WHERE cr.rollup_type = 'site'
    AND cr.contact_site IS NOT NULL
    AND (cr.player_event_count > 0.0 OR cr.opponent_t_event_count > 0.0)
),
player_site_totals AS (
  SELECT
    csd.match_id,
    csd.map_partition,
    csd.player_steam_id,
    SUM(csd.player_site_event_count) AS player_site_prior_event_count
  FROM combined_site_distribution csd
  GROUP BY csd.match_id, csd.map_partition, csd.player_steam_id
),
player_site_shares AS (
  SELECT
    csd.match_id,
    csd.map_partition,
    csd.player_steam_id,
    csd.contact_site,
    csd.player_site_event_count / NULLIF(pst.player_site_prior_event_count, 0) AS player_site_event_share
  FROM combined_site_distribution csd
  INNER JOIN player_site_totals pst
    ON pst.match_id = csd.match_id
   AND pst.map_partition = csd.map_partition
   AND pst.player_steam_id = csd.player_steam_id
  WHERE csd.player_site_event_count > 0.0
),
opponent_t_site_totals AS (
  SELECT
    csd.match_id,
    csd.map_partition,
    csd.player_steam_id,
    SUM(csd.opponent_t_site_event_count) AS opponent_t_site_prior_event_count,
    SUM(csd.opponent_t_site_attack_event_count) AS opponent_t_site_attack_prior_event_count
  FROM combined_site_distribution csd
  GROUP BY csd.match_id, csd.map_partition, csd.player_steam_id
),
opponent_t_site_shares AS (
  SELECT
    csd.match_id,
    csd.map_partition,
    csd.player_steam_id,
    csd.contact_site,
    csd.opponent_t_site_event_count / NULLIF(ost.opponent_t_site_prior_event_count, 0) AS opponent_t_site_event_share,
    csd.opponent_t_site_attack_event_count / NULLIF(ost.opponent_t_site_attack_prior_event_count, 0) AS opponent_t_site_attack_share
  FROM combined_site_distribution csd
  INNER JOIN opponent_t_site_totals ost
    ON ost.match_id = csd.match_id
   AND ost.map_partition = csd.map_partition
   AND ost.player_steam_id = csd.player_steam_id
  WHERE csd.opponent_t_site_event_count > 0.0
),
site_overlap AS (
  SELECT
    pss.match_id,
    pss.map_partition,
    pss.player_steam_id,
    SUM(LEAST(pss.player_site_event_share, COALESCE(oss.opponent_t_site_event_share, 0.0))) AS player_opponent_t_site_overlap_score
  FROM player_site_shares pss
  LEFT JOIN opponent_t_site_shares oss
    ON oss.match_id = pss.match_id
   AND oss.map_partition = pss.map_partition
   AND oss.player_steam_id = pss.player_steam_id
   AND oss.contact_site = pss.contact_site
  GROUP BY pss.match_id, pss.map_partition, pss.player_steam_id
),
opponent_t_site_pivot AS (
  SELECT
    oss.match_id,
    oss.map_partition,
    oss.player_steam_id,
    MAX(CASE WHEN oss.contact_site = 'A' THEN oss.opponent_t_site_event_share ELSE 0.0 END) AS opponent_t_a_site_contact_share,
    MAX(CASE WHEN oss.contact_site = 'B' THEN oss.opponent_t_site_event_share ELSE 0.0 END) AS opponent_t_b_site_contact_share,
    MAX(CASE WHEN oss.contact_site = 'A' THEN oss.opponent_t_site_attack_share ELSE 0.0 END) AS opponent_t_a_site_attack_share,
    MAX(CASE WHEN oss.contact_site = 'B' THEN oss.opponent_t_site_attack_share ELSE 0.0 END) AS opponent_t_b_site_attack_share
  FROM opponent_t_site_shares oss
  GROUP BY oss.match_id, oss.map_partition, oss.player_steam_id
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
  c.player_first_half_final_side,
  c.player_second_half_side,
  CAST(COALESCE(c.player_first_half_rounds_observed, 0) AS BIGINT) AS player_first_half_rounds_observed,
  CAST(COALESCE(pct.player_contact_prior_event_count, 0.0) AS DOUBLE) AS player_contact_prior_event_count,
  CAST(COALESCE(pct.player_contact_prior_damage_sum, 0.0) AS DOUBLE) AS player_contact_prior_damage_sum,
  CAST(COALESCE(ccmd.player_contact_prior_match_count, 0) AS BIGINT) AS player_contact_prior_match_count,
  CAST(COALESCE(pct.player_contact_prior_match_place_count, 0) AS BIGINT) AS player_contact_prior_match_place_count,
  CAST(COALESCE(pct.player_contact_prior_place_count, 0) AS BIGINT) AS player_contact_prior_place_count,
  CAST(COALESCE(otct.opponent_t_contact_prior_event_count, 0.0) AS DOUBLE) AS opponent_t_contact_prior_event_count,
  CAST(COALESCE(otct.opponent_t_attack_prior_event_count, 0.0) AS DOUBLE) AS opponent_t_attack_prior_event_count,
  CAST(COALESCE(otct.opponent_t_contact_prior_damage_sum, 0.0) AS DOUBLE) AS opponent_t_contact_prior_damage_sum,
  CAST(COALESCE(ccmd.opponent_t_contact_prior_match_count, 0) AS BIGINT) AS opponent_t_contact_prior_match_count,
  CAST(COALESCE(otct.opponent_t_contact_prior_match_place_count, 0) AS BIGINT) AS opponent_t_contact_prior_match_place_count,
  CAST(COALESCE(otct.opponent_t_contact_prior_place_count, 0) AS BIGINT) AS opponent_t_contact_prior_place_count,
  CAST(COALESCE(ost.opponent_t_site_prior_event_count, 0.0) AS DOUBLE) AS opponent_t_site_prior_event_count,
  CAST(COALESCE(ost.opponent_t_site_attack_prior_event_count, 0.0) AS DOUBLE) AS opponent_t_site_attack_prior_event_count,
  CAST(COALESCE(po.player_opponent_t_place_overlap_score, 0.0) AS DOUBLE) AS player_opponent_t_place_overlap_score,
  CAST(COALESCE(po.player_contact_places_covered_by_opponent_t_rate, 0.0) AS DOUBLE) AS player_contact_places_covered_by_opponent_t_rate,
  CAST(COALESCE(opc.opponent_t_places_covered_by_player_rate, 0.0) AS DOUBLE) AS opponent_t_places_covered_by_player_rate,
  CAST(COALESCE(so.player_opponent_t_site_overlap_score, 0.0) AS DOUBLE) AS player_opponent_t_site_overlap_score,
  CAST(COALESCE(osp.opponent_t_a_site_contact_share, 0.0) AS DOUBLE) AS opponent_t_a_site_contact_share,
  CAST(COALESCE(osp.opponent_t_b_site_contact_share, 0.0) AS DOUBLE) AS opponent_t_b_site_contact_share,
  CAST(COALESCE(osp.opponent_t_a_site_attack_share, 0.0) AS DOUBLE) AS opponent_t_a_site_attack_share,
  CAST(COALESCE(osp.opponent_t_b_site_attack_share, 0.0) AS DOUBLE) AS opponent_t_b_site_attack_share,
  CASE WHEN COALESCE(pct.player_contact_prior_event_count, 0.0) = 0.0 THEN 1 ELSE 0 END AS player_contact_history_missing,
  CASE WHEN COALESCE(otct.opponent_t_contact_prior_event_count, 0.0) = 0.0 THEN 1 ELSE 0 END AS opponent_t_contact_history_missing,
  CASE
    WHEN COALESCE(pct.player_contact_prior_event_count, 0.0) = 0.0
      OR COALESCE(otct.opponent_t_contact_prior_event_count, 0.0) = 0.0
    THEN 1
    ELSE 0
  END AS contact_overlap_fallback_used
FROM current_context c
LEFT JOIN player_contact_totals pct
  ON pct.match_id = c.match_id
 AND pct.map_partition = c.map_partition
 AND pct.player_steam_id = c.player_steam_id
LEFT JOIN combined_contact_match_depth ccmd
  ON ccmd.match_id = c.match_id
 AND ccmd.map_partition = c.map_partition
 AND ccmd.player_steam_id = c.player_steam_id
LEFT JOIN opponent_t_contact_totals otct
  ON otct.match_id = c.match_id
 AND otct.map_partition = c.map_partition
 AND otct.player_steam_id = c.player_steam_id
LEFT JOIN opponent_t_site_totals ost
  ON ost.match_id = c.match_id
 AND ost.map_partition = c.map_partition
 AND ost.player_steam_id = c.player_steam_id
LEFT JOIN place_overlap po
  ON po.match_id = c.match_id
 AND po.map_partition = c.map_partition
 AND po.player_steam_id = c.player_steam_id
LEFT JOIN opponent_place_coverage opc
  ON opc.match_id = c.match_id
 AND opc.map_partition = c.map_partition
 AND opc.player_steam_id = c.player_steam_id
LEFT JOIN site_overlap so
  ON so.match_id = c.match_id
 AND so.map_partition = c.map_partition
 AND so.player_steam_id = c.player_steam_id
LEFT JOIN opponent_t_site_pivot osp
  ON osp.match_id = c.match_id
 AND osp.map_partition = c.map_partition
 AND osp.player_steam_id = c.player_steam_id;

-- Reviewer profiling helper, intentionally left commented for Trino execution:
-- EXPLAIN
-- SELECT *
-- FROM hltv_ml.v_player_second_half_kills_contact_features
-- WHERE match_datetime >= current_timestamp - INTERVAL '30' day
-- LIMIT 100;
--
-- SELECT
--   COUNT(*) AS rows,
--   COUNT(DISTINCT CAST(match_id AS VARCHAR) || ':' || CAST(map_partition AS VARCHAR) || ':' || CAST(player_steam_id AS VARCHAR)) AS distinct_grain,
--   SUM(contact_overlap_fallback_used) AS fallback_rows
-- FROM hltv_ml.v_player_second_half_kills_contact_features
-- WHERE match_datetime >= current_timestamp - INTERVAL '30' day;
