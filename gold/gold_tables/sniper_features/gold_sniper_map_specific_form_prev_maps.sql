CREATE OR REPLACE VIEW main.gold_ml.gold_sniper_map_specific_form_prev_maps AS
WITH params AS (
  SELECT
    5 AS lookback_maps,
    20 AS min_same_map_opportunity_rounds
),
awp_fired_round AS (
  SELECT
    wf.match_id,
    wf.map_partition,
    wf.round_num,
    wf.shooter_steam_id AS player_steam_id,
    COUNT(*) AS awp_shots_round
  FROM main.silver.weapon_fire_events wf
  WHERE wf.shooter_steam_id IS NOT NULL
    AND upper(coalesce(wf.weapon, '')) = 'AWP'
  GROUP BY wf.match_id, wf.map_partition, wf.round_num, wf.shooter_steam_id
),
awp_kills_round AS (
  SELECT
    ke.match_id,
    ke.map_partition,
    ke.round_num,
    ke.killer_steam_id AS player_steam_id,
    COUNT(*) AS awp_kills_round
  FROM main.silver.kill_events ke
  WHERE ke.killer_steam_id IS NOT NULL
    AND upper(coalesce(ke.weapon, '')) = 'AWP'
    AND ke.is_suicide = false
    AND ke.is_team_kill = false
  GROUP BY ke.match_id, ke.map_partition, ke.round_num, ke.killer_steam_id
),
player_round_base AS (
  SELECT
    e.match_id,
    e.map_partition,
    e.round_num,
    MAX(e.match_key) AS match_key,
    MAX(e.match_date_key) AS match_date_key,
    MAX(e.match_datetime) AS match_datetime,
    MAX(e.match_date) AS match_date,
    MAX(e.map_name) AS map_name,
    MAX(e.event_key) AS event_key,
    MAX(e.event_name) AS event_name,
    MAX(e.team1_key) AS team1_key,
    MAX(e.team2_key) AS team2_key,
    MAX(e.team1_name) AS team1_name,
    MAX(e.team2_name) AS team2_name,
    MAX(e.team1_hltv_id) AS team1_hltv_id,
    MAX(e.team2_hltv_id) AS team2_hltv_id,
    e.player_steam_id,
    MAX(e.player_hltv_id) AS player_hltv_id,
    MAX(e.player_name) AS player_name,
    MAX(e.player_team_id) AS player_team_id,
    MAX(e.player_team) AS player_team,
    MAX(e.clan_name) AS clan_name
  FROM (
    SELECT
      match_id, map_partition, round_num, match_key, match_date_key, match_datetime, match_date,
      map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name, team1_hltv_id, team2_hltv_id,
      player_steam_id AS player_steam_id, player_hltv_id AS player_hltv_id, player_name AS player_name,
      player_team_id AS player_team_id, player_team AS player_team, player_clan_name AS clan_name
    FROM main.silver.economy_events
    WHERE player_steam_id IS NOT NULL

    UNION ALL

    SELECT
      match_id, map_partition, round_num, match_key, match_date_key, match_datetime, match_date,
      map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name, team1_hltv_id, team2_hltv_id,
      shooter_steam_id AS player_steam_id, shooter_hltv_id AS player_hltv_id, shooter_name AS player_name,
      shooter_team_id AS player_team_id, shooter_team AS player_team, shooter_clan_name AS clan_name
    FROM main.silver.weapon_fire_events
    WHERE shooter_steam_id IS NOT NULL

    UNION ALL

    SELECT
      match_id, map_partition, round_num, match_key, match_date_key, match_datetime, match_date,
      map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name, team1_hltv_id, team2_hltv_id,
      killer_steam_id AS player_steam_id, killer_hltv_id AS player_hltv_id, killer_name AS player_name,
      killer_team_id AS player_team_id, killer_team AS player_team, killer_clan_name AS clan_name
    FROM main.silver.kill_events
    WHERE killer_steam_id IS NOT NULL

    UNION ALL

    SELECT
      match_id, map_partition, round_num, match_key, match_date_key, match_datetime, match_date,
      map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name, team1_hltv_id, team2_hltv_id,
      victim_steam_id AS player_steam_id, victim_hltv_id AS player_hltv_id, victim_name AS player_name,
      victim_team_id AS player_team_id, victim_team AS player_team, victim_clan_name AS clan_name
    FROM main.silver.kill_events
    WHERE victim_steam_id IS NOT NULL

    UNION ALL

    SELECT
      match_id, map_partition, round_num, match_key, match_date_key, match_datetime, match_date,
      map_name, event_key, event_name, team1_key, team2_key, team1_name, team2_name, team1_hltv_id, team2_hltv_id,
      assister_steam_id AS player_steam_id, assister_hltv_id AS player_hltv_id, assister_name AS player_name,
      killer_team_id AS player_team_id, killer_team AS player_team, killer_clan_name AS clan_name
    FROM main.silver.kill_events
    WHERE assister_steam_id IS NOT NULL
  ) e
  GROUP BY e.match_id, e.map_partition, e.round_num, e.player_steam_id
),
player_round_awp AS (
  SELECT
    prb.match_id,
    prb.map_partition,
    prb.round_num,
    prb.match_key,
    prb.match_date_key,
    prb.match_datetime,
    prb.match_date,
    prb.map_name,
    prb.event_key,
    prb.event_name,
    prb.team1_key,
    prb.team2_key,
    prb.team1_name,
    prb.team2_name,
    prb.team1_hltv_id,
    prb.team2_hltv_id,
    prb.player_steam_id,
    prb.player_hltv_id,
    prb.player_name,
    prb.player_team_id,
    prb.player_team,
    prb.clan_name,
    CAST(0 AS INT) AS had_awp_round_start,
    COALESCE(acq.awp_acquired_in_or_after_freeze, 0) AS awp_acquired_in_or_after_freeze,
    COALESCE(fr.awp_shots_round, 0) AS awp_shots_round,
    COALESCE(kr.awp_kills_round, 0) AS awp_kills_round,
    CASE
      WHEN COALESCE(acq.awp_acquired_in_or_after_freeze, 0) = 1
        OR COALESCE(fr.awp_shots_round, 0) > 0
        OR COALESCE(kr.awp_kills_round, 0) > 0
      THEN 1 ELSE 0
    END AS awp_opportunity_round
  FROM player_round_base prb
  LEFT JOIN main.gold_ml.gold_sniper_awp_acquired_in_or_after_freeze acq
    ON prb.match_id = acq.match_id
   AND prb.map_partition = acq.map_partition
   AND prb.round_num = acq.round_num
   AND prb.player_steam_id = acq.player_steam_id
  LEFT JOIN awp_fired_round fr
    ON prb.match_id = fr.match_id
   AND prb.map_partition = fr.map_partition
   AND prb.round_num = fr.round_num
   AND prb.player_steam_id = fr.player_steam_id
  LEFT JOIN awp_kills_round kr
    ON prb.match_id = kr.match_id
   AND prb.map_partition = kr.map_partition
   AND prb.round_num = kr.round_num
   AND prb.player_steam_id = kr.player_steam_id
),
player_map_stats AS (
  SELECT
    match_id,
    map_partition,
    MAX(match_key) AS match_key,
    MAX(match_date_key) AS match_date_key,
    MAX(match_datetime) AS match_datetime,
    MAX(match_date) AS match_date,
    MAX(map_name) AS map_name,
    MAX(event_key) AS event_key,
    MAX(event_name) AS event_name,
    MAX(team1_key) AS team1_key,
    MAX(team2_key) AS team2_key,
    MAX(team1_name) AS team1_name,
    MAX(team2_name) AS team2_name,
    MAX(team1_hltv_id) AS team1_hltv_id,
    MAX(team2_hltv_id) AS team2_hltv_id,
    player_steam_id,
    MAX(player_hltv_id) AS player_hltv_id,
    MAX(player_name) AS player_name,
    MAX(player_team_id) AS player_team_id,
    MAX(player_team) AS player_team,
    MAX(clan_name) AS clan_name,
    COUNT(*) AS rounds_played_map,
    SUM(awp_opportunity_round) AS awp_opportunity_rounds_map,
    SUM(awp_shots_round) AS awp_shots_map,
    SUM(awp_kills_round) AS awp_kills_map,
    CASE
      WHEN SUM(awp_opportunity_round) > 0
      THEN CAST(SUM(awp_kills_round) AS DOUBLE) / CAST(SUM(awp_opportunity_round) AS DOUBLE)
      ELSE 0.0
    END AS awp_kills_per_opportunity_map
  FROM player_round_awp
  GROUP BY match_id, map_partition, player_steam_id
),
player_map_ordered AS (
  SELECT
    pms.*,
    ROW_NUMBER() OVER (
      PARTITION BY pms.player_steam_id
      ORDER BY pms.match_datetime, pms.match_id, pms.map_partition
    ) AS map_seq
  FROM player_map_stats pms
),
global_history_agg AS (
  SELECT
    curr.player_steam_id,
    curr.map_seq,
    COUNT(hist.map_seq) AS global_history_maps_count,
    COALESCE(SUM(hist.awp_opportunity_rounds_map), 0) AS global_awp_opportunity_prev_maps,
    COALESCE(SUM(hist.awp_kills_map), 0) AS global_awp_kills_prev_maps
  FROM player_map_ordered curr
  CROSS JOIN params p
  LEFT JOIN player_map_ordered hist
    ON curr.player_steam_id = hist.player_steam_id
   AND hist.map_seq BETWEEN curr.map_seq - p.lookback_maps AND curr.map_seq - 1
  GROUP BY curr.player_steam_id, curr.map_seq
),
same_map_history_agg AS (
  SELECT
    curr.player_steam_id,
    curr.map_seq,
    COUNT(hist.map_seq) AS same_map_history_maps_count,
    COALESCE(SUM(hist.awp_opportunity_rounds_map), 0) AS same_map_awp_opportunity_prev_maps,
    COALESCE(SUM(hist.awp_kills_map), 0) AS same_map_awp_kills_prev_maps
  FROM player_map_ordered curr
  CROSS JOIN params p
  LEFT JOIN player_map_ordered hist
    ON curr.player_steam_id = hist.player_steam_id
   AND hist.map_name = curr.map_name
   AND hist.map_seq BETWEEN curr.map_seq - p.lookback_maps AND curr.map_seq - 1
  GROUP BY curr.player_steam_id, curr.map_seq
)
SELECT
  pmo.match_id,
  pmo.map_partition,
  pmo.match_key,
  pmo.match_date_key,
  pmo.match_datetime,
  pmo.match_date,
  pmo.map_name,
  pmo.event_key,
  pmo.event_name,
  pmo.team1_key,
  pmo.team2_key,
  pmo.team1_name,
  pmo.team2_name,
  pmo.team1_hltv_id,
  pmo.team2_hltv_id,
  pmo.player_steam_id,
  pmo.player_hltv_id,
  pmo.player_name,
  pmo.player_team_id,
  pmo.player_team,
  pmo.clan_name,
  pmo.rounds_played_map,
  pmo.awp_opportunity_rounds_map,
  pmo.awp_shots_map,
  pmo.awp_kills_map,
  pmo.awp_kills_per_opportunity_map,
  COALESCE(gha.global_history_maps_count, 0) AS global_history_maps_count,
  COALESCE(gha.global_awp_opportunity_prev_maps, 0) AS global_awp_opportunity_prev_maps,
  COALESCE(gha.global_awp_kills_prev_maps, 0) AS global_awp_kills_prev_maps,
  CASE
    WHEN COALESCE(gha.global_awp_opportunity_prev_maps, 0) > 0
    THEN CAST(gha.global_awp_kills_prev_maps AS DOUBLE) / CAST(gha.global_awp_opportunity_prev_maps AS DOUBLE)
    ELSE 0.0
  END AS global_awp_kpo_prev_maps,
  COALESCE(smha.same_map_history_maps_count, 0) AS same_map_history_maps_count,
  COALESCE(smha.same_map_awp_opportunity_prev_maps, 0) AS same_map_awp_opportunity_prev_maps,
  COALESCE(smha.same_map_awp_kills_prev_maps, 0) AS same_map_awp_kills_prev_maps,
  CASE
    WHEN COALESCE(smha.same_map_awp_opportunity_prev_maps, 0) > 0
    THEN CAST(smha.same_map_awp_kills_prev_maps AS DOUBLE) / CAST(smha.same_map_awp_opportunity_prev_maps AS DOUBLE)
    ELSE 0.0
  END AS player_awp_kpo_same_map_prev_maps,
  CASE
    WHEN COALESCE(smha.same_map_awp_opportunity_prev_maps, 0) >= p.min_same_map_opportunity_rounds
    THEN CAST(smha.same_map_awp_kills_prev_maps AS DOUBLE) / CAST(smha.same_map_awp_opportunity_prev_maps AS DOUBLE)
    WHEN COALESCE(gha.global_awp_opportunity_prev_maps, 0) > 0
    THEN CAST(gha.global_awp_kills_prev_maps AS DOUBLE) / CAST(gha.global_awp_opportunity_prev_maps AS DOUBLE)
    ELSE 0.0
  END AS effective_map_specific_awp_kpo_prev_maps,
  p.lookback_maps AS lookback_maps,
  p.min_same_map_opportunity_rounds AS min_same_map_opportunity_rounds
FROM player_map_ordered pmo
LEFT JOIN global_history_agg gha
  ON pmo.player_steam_id = gha.player_steam_id
 AND pmo.map_seq = gha.map_seq
LEFT JOIN same_map_history_agg smha
  ON pmo.player_steam_id = smha.player_steam_id
 AND pmo.map_seq = smha.map_seq
CROSS JOIN params p;
