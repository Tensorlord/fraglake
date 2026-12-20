-- =============================================================================
-- Power BI Representative Queries (gold-based semantic views)
-- =============================================================================
-- Purpose:
--   Smoke-test common report patterns while ensuring consumers stay on
--   main.gold_powerbi views (not direct silver/gold heavy logic).
-- Optimization notes:
--   * Apply explicit date predicates on every report query to reduce full scans.
--   * Pre-aggregate before joining round-grain marts where possible.
--   * Do not validate position analytics with unbounded silver player_states scans.
--     Use main.gold_powerbi views or main.gold gold marts with date/match filters.
--   * gold_player_position_samples is intentionally lean; kills, deaths, opening
--     flags, and round_won in position examples come from existing gold facts via
--     the semantic views, not from persisted columns in the base sample fact.
-- =============================================================================

-- 1) team_kpi_board: Team KPI board by event/map and date range.
SELECT
  mts.match_date,
  mts.event_name,
  mts.map_name,
  mts.team_clan_name,
  AVG(mts.round_win_rate) AS avg_round_win_rate,
  AVG(mts.opening_kill_conversion_rate) AS avg_opening_kill_conversion_rate,
  AVG(mts.defuse_success_rate) AS avg_defuse_success_rate
FROM main.gold_powerbi.v_match_team_summary mts
WHERE mts.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
GROUP BY mts.match_date, mts.event_name, mts.map_name, mts.team_clan_name
ORDER BY mts.match_date DESC, avg_round_win_rate DESC;

-- 2) player_performance_page: Player performance page with minimum sample-size guard.
SELECT
  mps.match_date,
  mps.event_name,
  mps.map_name,
  mps.player_name,
  mps.player_team,
  mps.kills,
  mps.deaths,
  mps.adr,
  mps.kast_rate,
  mps.opening_duel_success_rate
FROM main.gold_powerbi.v_match_player_summary mps
WHERE mps.rounds_played >= 12
  AND mps.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
ORDER BY mps.match_date DESC, mps.adr DESC
LIMIT 500;

-- 3) economy_outcome_trend: Economy-to-outcome trend by buy type.
-- Strategy:
--   Filter once via v_dim_match and aggregate each mart before joining.
WITH scoped_matches AS (
  SELECT
    dm.match_id,
    dm.map_partition,
    dm.match_date,
    dm.map_name
  FROM main.gold_powerbi.v_dim_match dm
  WHERE dm.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
),
team_round_agg AS (
  SELECT
    sm.match_date,
    sm.map_name,
    trs.buy_type,
    COUNT(*) AS round_count,
    AVG(CAST(trs.round_won AS DOUBLE)) AS win_rate
  FROM scoped_matches sm
  INNER JOIN main.gold_powerbi.v_team_round_stats trs
    ON sm.match_id = trs.match_id
   AND sm.map_partition = trs.map_partition
  GROUP BY sm.match_date, sm.map_name, trs.buy_type
),
economy_round_agg AS (
  SELECT
    sm.match_date,
    sm.map_name,
    er.buy_type,
    AVG(er.freeze_end_equipment_value) AS avg_freeze_end_equipment_value
  FROM scoped_matches sm
  INNER JOIN main.gold_powerbi.v_economy_round er
    ON sm.match_id = er.match_id
   AND sm.map_partition = er.map_partition
  GROUP BY sm.match_date, sm.map_name, er.buy_type
)
SELECT
  tra.match_date,
  tra.map_name,
  tra.buy_type,
  tra.round_count,
  tra.win_rate,
  er.avg_freeze_end_equipment_value
FROM team_round_agg tra
INNER JOIN economy_round_agg er
  ON tra.match_date = er.match_date
 AND tra.map_name = er.map_name
 AND tra.buy_type = er.buy_type
ORDER BY tra.match_date DESC, tra.map_name, tra.buy_type;

-- 4) opening_duel_impact: Opening duel impact by side and map.
SELECT
  od.match_date,
  od.map_name,
  od.opening_killer_side,
  od.opening_killer_last_place_name,
  od.opening_victim_last_place_name,
  COUNT(*) AS opening_duels,
  SUM(CASE WHEN od.opening_is_headshot THEN 1 ELSE 0 END) AS headshot_opening_duels,
  SUM(CASE WHEN od.opening_is_wallbang THEN 1 ELSE 0 END) AS wallbang_opening_duels
FROM main.gold_powerbi.v_opening_duels od
WHERE od.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
GROUP BY
  od.match_date,
  od.map_name,
  od.opening_killer_side,
  od.opening_killer_last_place_name,
  od.opening_victim_last_place_name
ORDER BY od.match_date DESC, opening_duels DESC;

-- 5) position_side_occupancy: CT/T occupancy by player, offset, and last-place callout.
SELECT
  pps.match_date,
  pps.map_name,
  pps.player_team,
  pps.player_name,
  pps.player_steam_id,
  pps.sample_offset_seconds,
  pps.player_last_place_name,
  COUNT(*) AS sample_count
FROM main.gold_powerbi.v_player_position_samples pps
WHERE pps.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
  AND pps.player_team IN ('CT', 'T')
  AND pps.sample_offset_seconds IN (10, 25, 40)
GROUP BY
  pps.match_date,
  pps.map_name,
  pps.player_team,
  pps.player_name,
  pps.player_steam_id,
  pps.sample_offset_seconds,
  pps.player_last_place_name
ORDER BY pps.match_date DESC, pps.map_name, pps.player_team, pps.sample_offset_seconds, sample_count DESC
LIMIT 500;

-- 6) position_path_strings: 10s -> 25s -> 40s player path labels for a bounded map/date subset.
SELECT
  ppsw.match_date,
  ppsw.map_name,
  ppsw.round_num,
  ppsw.player_name,
  ppsw.player_steam_id,
  ppsw.player_team,
  ppsw.place_10s,
  ppsw.place_25s,
  ppsw.place_40s,
  ppsw.path_label,
  ppsw.sample_time_delta_seconds_10s,
  ppsw.sample_time_delta_seconds_25s,
  ppsw.sample_time_delta_seconds_40s
FROM main.gold_powerbi.v_player_position_samples_wide ppsw
WHERE ppsw.match_date = DATE '2026-03-15'
  AND ppsw.map_name = 'dust'
ORDER BY ppsw.match_date DESC, ppsw.round_num, ppsw.player_name
LIMIT 500;

-- 7) objective_outcome_trend: Objective outcomes trend for post-plant analysis.
SELECT
  oe.match_date,
  oe.map_name,
  oe.objective_outcome,
  COUNT(*) AS rounds,
  AVG(oe.seconds_from_plant_to_successful_defuse) AS avg_seconds_from_plant_to_successful_defuse
FROM main.gold_powerbi.v_objective_events oe
WHERE oe.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
GROUP BY oe.match_date, oe.map_name, oe.objective_outcome
ORDER BY oe.match_date DESC, rounds DESC;

-- 8) Sniper feature consumption query (player card enrichment).
SELECT
  spmf.match_date,
  spmf.event_name,
  spmf.map_name,
  spmf.player_name,
  spmf.player_team,
  spmf.recent_awp_kills_per_opportunity_prev_maps,
  spmf.effective_map_specific_awp_kpo_prev_maps,
  spmf.player_awp_opportunity_share_prev_maps,
  spmf.avg_equipment_delta_prev_maps,
  spmf.econ_advantage_rate_prev_maps
FROM main.gold_powerbi.v_sniper_player_map_features spmf
WHERE spmf.match_date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
  AND spmf.has_recent_form_features = 1
ORDER BY spmf.match_date DESC, spmf.recent_awp_kills_per_opportunity_prev_maps DESC
LIMIT 500;

-- 9) Freshness monitor query for sniper semantic sources.
SELECT
  feature_view,
  max_match_datetime,
  max_match_date,
  row_count
FROM main.gold_powerbi.v_sniper_feature_freshness
ORDER BY feature_view;

-- 10) Rejected-map leakage monitor: analytical views should expose zero rows here.
SELECT
  view_name,
  COUNT(*) AS rejected_map_count,
  SUM(leaked_row_count) AS rejected_map_row_count
FROM main.gold_powerbi.v_semantic_rejected_map_leakage
GROUP BY view_name
ORDER BY rejected_map_row_count DESC, view_name;
