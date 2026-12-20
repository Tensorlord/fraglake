CREATE OR REPLACE VIEW main.gold_ml.gold_sniper_team_economy_prev_maps AS
WITH params AS (
  SELECT
    5 AS lookback_maps,
    20000 AS full_buy_equipment_threshold
),
freeze_window AS (
  SELECT
    match_id,
    map_partition,
    round_num,
    MIN(CASE WHEN old_is_freezetime = false AND new_is_freezetime = true THEN tick END) AS freeze_start_tick,
    MIN(CASE WHEN old_is_freezetime = true AND new_is_freezetime = false THEN tick END) AS freeze_end_tick
  FROM main.silver.freeze_events
  GROUP BY match_id, map_partition, round_num
),
team_state_nearest AS (
  SELECT
    x.match_id,
    x.map_partition,
    x.round_num,
    x.team_id,
    x.team,
    x.clan_name,
    x.team_state_tick_used,
    x.team_state_tick_gap,
    x.team_state_is_pre_event,
    x.team_money_snapshot,
    x.team_equipment_snapshot
  FROM (
    SELECT
      ts.match_id,
      ts.map_partition,
      ts.round_num,
      ts.team_id,
      ts.team,
      ts.clan_name,
      ts.tick AS team_state_tick_used,
      ABS(ts.tick - fw.freeze_end_tick) AS team_state_tick_gap,
      CASE WHEN ts.tick <= fw.freeze_end_tick THEN 1 ELSE 0 END AS team_state_is_pre_event,
      ts.money AS team_money_snapshot,
      ts.equipment_value AS team_equipment_snapshot,
      ROW_NUMBER() OVER (
        PARTITION BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id
        ORDER BY
          CASE WHEN ts.tick <= fw.freeze_end_tick THEN 0 ELSE 1 END,
          ABS(ts.tick - fw.freeze_end_tick),
          ts.tick DESC
      ) AS rn
    FROM main.silver.team_states ts
    INNER JOIN freeze_window fw
      ON ts.match_id = fw.match_id
     AND ts.map_partition = fw.map_partition
     AND ts.round_num = fw.round_num
    WHERE ts.team_id IS NOT NULL
  ) x
  WHERE x.rn = 1
),
team_round_economy AS (
  SELECT
    tsn.match_id,
    tsn.map_partition,
    tsn.round_num,
    tsn.team_id,
    tsn.team,
    tsn.clan_name,
    tsn.team_state_tick_used,
    tsn.team_state_tick_gap,
    tsn.team_state_is_pre_event,
    tsn.team_money_snapshot,
    tsn.team_equipment_snapshot,
    CASE
      WHEN tsn.team_equipment_snapshot >= p.full_buy_equipment_threshold THEN 1 ELSE 0
    END AS team_full_buy_flag_round
  FROM team_state_nearest tsn
  CROSS JOIN params p
),
team_round_pairs AS (
  SELECT
    own.match_id,
    own.map_partition,
    own.round_num,
    own.team_id AS own_team_id,
    own.team AS own_team,
    own.clan_name AS own_clan_name,
    own.team_state_tick_used AS own_team_state_tick_used,
    own.team_state_tick_gap AS own_team_state_tick_gap,
    own.team_state_is_pre_event AS own_team_state_is_pre_event,
    own.team_money_snapshot AS own_team_start_money_round,
    own.team_equipment_snapshot AS own_team_start_equipment_round,
    own.team_full_buy_flag_round AS own_full_buy_flag_round,
    enemy.team_id AS enemy_team_id,
    enemy.team AS enemy_team,
    enemy.clan_name AS enemy_clan_name,
    enemy.team_state_tick_used AS enemy_team_state_tick_used,
    enemy.team_state_tick_gap AS enemy_team_state_tick_gap,
    enemy.team_state_is_pre_event AS enemy_team_state_is_pre_event,
    enemy.team_money_snapshot AS enemy_team_start_money_round,
    enemy.team_equipment_snapshot AS enemy_team_start_equipment_round,
    enemy.team_full_buy_flag_round AS enemy_full_buy_flag_round
  FROM team_round_economy own
  INNER JOIN team_round_economy enemy
    ON own.match_id = enemy.match_id
   AND own.map_partition = enemy.map_partition
   AND own.round_num = enemy.round_num
   AND own.team_id <> enemy.team_id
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
player_round_team_economy AS (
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
    CAST(0 AS DOUBLE) AS player_state_tick_gap,
    CAST(1 AS DOUBLE) AS player_state_is_pre_event,
    COALESCE(trp.own_team_start_money_round, 0) AS own_team_start_money_round,
    COALESCE(trp.own_team_start_equipment_round, 0) AS own_team_start_equipment_round,
    COALESCE(trp.own_full_buy_flag_round, 0) AS own_full_buy_flag_round,
    COALESCE(trp.enemy_team_start_money_round, 0) AS enemy_team_start_money_round,
    COALESCE(trp.enemy_team_start_equipment_round, 0) AS enemy_team_start_equipment_round,
    COALESCE(trp.enemy_full_buy_flag_round, 0) AS enemy_full_buy_flag_round,
    COALESCE(trp.own_team_start_equipment_round, 0) - COALESCE(trp.enemy_team_start_equipment_round, 0) AS equipment_delta_round,
    COALESCE(trp.own_team_start_money_round, 0) - COALESCE(trp.enemy_team_start_money_round, 0) AS money_delta_round,
    CASE
      WHEN COALESCE(trp.own_team_start_equipment_round, 0) > COALESCE(trp.enemy_team_start_equipment_round, 0)
      THEN 1 ELSE 0
    END AS econ_advantage_flag_round,
    COALESCE(trp.own_team_state_tick_gap, 0) AS own_team_state_tick_gap,
    COALESCE(trp.enemy_team_state_tick_gap, 0) AS enemy_team_state_tick_gap,
    COALESCE(trp.own_team_state_is_pre_event, 0) AS own_team_state_is_pre_event,
    COALESCE(trp.enemy_team_state_is_pre_event, 0) AS enemy_team_state_is_pre_event
  FROM player_round_base prb
  LEFT JOIN team_round_pairs trp
    ON prb.match_id = trp.match_id
   AND prb.map_partition = trp.map_partition
   AND prb.round_num = trp.round_num
   AND prb.player_team_id = trp.own_team_id
),
player_map_economy AS (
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
    AVG(CAST(own_team_start_money_round AS DOUBLE)) AS avg_own_team_start_money_map,
    AVG(CAST(enemy_team_start_money_round AS DOUBLE)) AS avg_enemy_team_start_money_map,
    AVG(CAST(own_team_start_equipment_round AS DOUBLE)) AS avg_own_team_start_equipment_map,
    AVG(CAST(enemy_team_start_equipment_round AS DOUBLE)) AS avg_enemy_team_start_equipment_map,
    AVG(CAST(money_delta_round AS DOUBLE)) AS avg_money_delta_map,
    AVG(CAST(equipment_delta_round AS DOUBLE)) AS avg_equipment_delta_map,
    AVG(CAST(own_full_buy_flag_round AS DOUBLE)) AS own_full_buy_rate_map,
    AVG(CAST(enemy_full_buy_flag_round AS DOUBLE)) AS enemy_full_buy_rate_map,
    AVG(CAST(econ_advantage_flag_round AS DOUBLE)) AS econ_advantage_rate_map,
    AVG(CAST(player_state_tick_gap AS DOUBLE)) AS avg_player_state_tick_gap_map,
    AVG(CAST(own_team_state_tick_gap AS DOUBLE)) AS avg_own_team_state_tick_gap_map,
    AVG(CAST(enemy_team_state_tick_gap AS DOUBLE)) AS avg_enemy_team_state_tick_gap_map,
    AVG(CAST(player_state_is_pre_event AS DOUBLE)) AS player_state_pre_event_rate_map,
    AVG(CAST(own_team_state_is_pre_event AS DOUBLE)) AS own_team_state_pre_event_rate_map,
    AVG(CAST(enemy_team_state_is_pre_event AS DOUBLE)) AS enemy_team_state_pre_event_rate_map
  FROM player_round_team_economy
  GROUP BY match_id, map_partition, player_steam_id
),
player_map_ordered AS (
  SELECT
    pme.*,
    ROW_NUMBER() OVER (
      PARTITION BY pme.player_steam_id
      ORDER BY pme.match_datetime, pme.match_id, pme.map_partition
    ) AS map_seq
  FROM player_map_economy pme
),
player_map_history_agg AS (
  SELECT
    curr.player_steam_id,
    curr.map_seq,
    COUNT(hist.map_seq) AS maps_in_prev_window,
    COALESCE(SUM(hist.rounds_played_map), 0) AS rounds_played_prev_maps,
    AVG(hist.avg_own_team_start_money_map) AS avg_own_team_start_money_prev_maps,
    AVG(hist.avg_enemy_team_start_money_map) AS avg_enemy_team_start_money_prev_maps,
    AVG(hist.avg_own_team_start_equipment_map) AS avg_own_team_start_equipment_prev_maps,
    AVG(hist.avg_enemy_team_start_equipment_map) AS avg_enemy_team_start_equipment_prev_maps,
    AVG(hist.avg_money_delta_map) AS avg_money_delta_prev_maps,
    AVG(hist.avg_equipment_delta_map) AS avg_equipment_delta_prev_maps,
    AVG(hist.own_full_buy_rate_map) AS own_full_buy_rate_prev_maps,
    AVG(hist.enemy_full_buy_rate_map) AS enemy_full_buy_rate_prev_maps,
    AVG(hist.econ_advantage_rate_map) AS econ_advantage_rate_prev_maps,
    AVG(hist.avg_player_state_tick_gap_map) AS avg_player_state_tick_gap_prev_maps,
    AVG(hist.avg_own_team_state_tick_gap_map) AS avg_own_team_state_tick_gap_prev_maps,
    AVG(hist.avg_enemy_team_state_tick_gap_map) AS avg_enemy_team_state_tick_gap_prev_maps,
    AVG(hist.player_state_pre_event_rate_map) AS player_state_pre_event_rate_prev_maps,
    AVG(hist.own_team_state_pre_event_rate_map) AS own_team_state_pre_event_rate_prev_maps,
    AVG(hist.enemy_team_state_pre_event_rate_map) AS enemy_team_state_pre_event_rate_prev_maps
  FROM player_map_ordered curr
  CROSS JOIN params p
  LEFT JOIN player_map_ordered hist
    ON curr.player_steam_id = hist.player_steam_id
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
  pmo.avg_own_team_start_money_map,
  pmo.avg_enemy_team_start_money_map,
  pmo.avg_own_team_start_equipment_map,
  pmo.avg_enemy_team_start_equipment_map,
  pmo.avg_money_delta_map,
  pmo.avg_equipment_delta_map,
  pmo.own_full_buy_rate_map,
  pmo.enemy_full_buy_rate_map,
  pmo.econ_advantage_rate_map,
  pmo.avg_player_state_tick_gap_map,
  pmo.avg_own_team_state_tick_gap_map,
  pmo.avg_enemy_team_state_tick_gap_map,
  pmo.player_state_pre_event_rate_map,
  pmo.own_team_state_pre_event_rate_map,
  pmo.enemy_team_state_pre_event_rate_map,
  pmh.maps_in_prev_window,
  pmh.rounds_played_prev_maps,
  COALESCE(pmh.avg_own_team_start_money_prev_maps, 0.0) AS avg_own_team_start_money_prev_maps,
  COALESCE(pmh.avg_enemy_team_start_money_prev_maps, 0.0) AS avg_enemy_team_start_money_prev_maps,
  COALESCE(pmh.avg_own_team_start_equipment_prev_maps, 0.0) AS avg_own_team_start_equipment_prev_maps,
  COALESCE(pmh.avg_enemy_team_start_equipment_prev_maps, 0.0) AS avg_enemy_team_start_equipment_prev_maps,
  COALESCE(pmh.avg_money_delta_prev_maps, 0.0) AS avg_money_delta_prev_maps,
  COALESCE(pmh.avg_equipment_delta_prev_maps, 0.0) AS avg_equipment_delta_prev_maps,
  COALESCE(pmh.own_full_buy_rate_prev_maps, 0.0) AS own_full_buy_rate_prev_maps,
  COALESCE(pmh.enemy_full_buy_rate_prev_maps, 0.0) AS enemy_full_buy_rate_prev_maps,
  COALESCE(pmh.econ_advantage_rate_prev_maps, 0.0) AS econ_advantage_rate_prev_maps,
  COALESCE(pmh.avg_player_state_tick_gap_prev_maps, 0.0) AS avg_player_state_tick_gap_prev_maps,
  COALESCE(pmh.avg_own_team_state_tick_gap_prev_maps, 0.0) AS avg_own_team_state_tick_gap_prev_maps,
  COALESCE(pmh.avg_enemy_team_state_tick_gap_prev_maps, 0.0) AS avg_enemy_team_state_tick_gap_prev_maps,
  COALESCE(pmh.player_state_pre_event_rate_prev_maps, 0.0) AS player_state_pre_event_rate_prev_maps,
  COALESCE(pmh.own_team_state_pre_event_rate_prev_maps, 0.0) AS own_team_state_pre_event_rate_prev_maps,
  COALESCE(pmh.enemy_team_state_pre_event_rate_prev_maps, 0.0) AS enemy_team_state_pre_event_rate_prev_maps,
  p.lookback_maps AS lookback_maps,
  p.full_buy_equipment_threshold AS full_buy_equipment_threshold
FROM player_map_ordered pmo
LEFT JOIN player_map_history_agg pmh
  ON pmo.player_steam_id = pmh.player_steam_id
 AND pmo.map_seq = pmh.map_seq
CROSS JOIN params p;
