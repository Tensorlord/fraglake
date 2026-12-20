-- Gold-only halftime base and label contract for player_second_half_kills_v1.
-- Prediction cutoff: rows represent the state immediately after round 12 has completed.
-- Leakage boundary: model-facing features are aggregated only from rounds 1-12;
-- the only round_num >= 13 aggregations are the future kill label, the
-- player-presence future-round audit count, and the map-level future-round label.

CREATE OR REPLACE VIEW hltv_ml.v_player_second_half_kills_gold_base AS
WITH player_rounds AS (
  SELECT
    match_id,
    map_partition,
    round_num,
    match_key,
    match_date,
    match_datetime,
    map_name AS raw_map_name,
    CASE
      WHEN LOWER(REGEXP_REPLACE(TRIM(COALESCE(map_name, '')), '^de_', '')) IN ('dust', 'dust2') THEN 'dust2'
      ELSE LOWER(REGEXP_REPLACE(TRIM(COALESCE(map_name, '')), '^de_', ''))
    END AS map_name,
    event_key,
    event_name,
    team1_key,
    team2_key,
    team1_name,
    team2_name,
    team1_hltv_id,
    team2_hltv_id,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_name,
    player_team_id,
    player_side,
    player_clan_name,
    kills,
    assists,
    deaths,
    damage_dealt,
    damage_taken,
    team_damage_dealt,
    team_damage_taken,
    flashes_thrown,
    enemy_flashes,
    enemy_flash_duration_seconds,
    grenade_damage,
    has_kill,
    has_assist,
    survived,
    got_traded,
    kast_round,
    opening_kill,
    opening_death,
    start_money,
    start_equipment_value
  FROM main.gold.gold_player_round_stats
),
first_half_player_rounds AS (
  SELECT *
  FROM player_rounds
  WHERE round_num BETWEEN 1 AND 12
),
future_player_rounds AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    COUNT(DISTINCT round_num) AS player_future_round_count,
    SUM(COALESCE(kills, 0)) AS future_kills_r13_plus
  FROM player_rounds
  WHERE round_num >= 13
  GROUP BY match_id, map_partition, player_steam_id
),
future_map_rounds AS (
  SELECT
    match_id,
    map_partition,
    COUNT(DISTINCT round_num) AS future_round_count
  FROM player_rounds
  WHERE round_num >= 13
  GROUP BY match_id, map_partition
),
halftime_scores AS (
  SELECT
    match_id,
    map_partition,
    MAX(match_key) AS match_key,
    MAX(match_date) AS match_date,
    MAX(match_datetime) AS match_datetime,
    MAX(map_name) AS raw_map_name,
    MAX(ct_score) AS halftime_ct_score,
    MAX(t_score) AS halftime_t_score
  FROM main.gold.gold_team_round_stats
  WHERE round_num = 12
  GROUP BY match_id, map_partition
),
first_half_side_counts AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    player_side AS first_half_side,
    COUNT(*) AS side_round_count,
    MIN(round_num) AS first_side_round
  FROM first_half_player_rounds
  WHERE player_side IN ('CT', 'T')
  GROUP BY match_id, map_partition, player_steam_id, player_side
),
first_half_modal_side AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    first_half_side,
    CASE
      WHEN first_half_side = 'CT' THEN 'T'
      WHEN first_half_side = 'T' THEN 'CT'
      ELSE NULL
    END AS second_half_side
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition, player_steam_id
        ORDER BY side_round_count DESC, first_side_round ASC, first_half_side ASC
      ) AS side_rank
    FROM first_half_side_counts
  ) ranked_sides
  WHERE side_rank = 1
),
first_half_player_features AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    MAX(match_key) AS match_key,
    MAX(match_date) AS match_date,
    MAX(match_datetime) AS match_datetime,
    MAX(raw_map_name) AS raw_map_name,
    MAX(map_name) AS map_name,
    MAX(event_key) AS event_key,
    MAX(event_name) AS event_name,
    MAX(team1_key) AS team1_key,
    MAX(team2_key) AS team2_key,
    MAX(team1_name) AS team1_name,
    MAX(team2_name) AS team2_name,
    MAX(team1_hltv_id) AS team1_hltv_id,
    MAX(team2_hltv_id) AS team2_hltv_id,
    MAX(player_hltv_id) AS player_hltv_id,
    MAX(player_canonical_name) AS player_canonical_name,
    MAX(player_name) AS player_name,
    MAX(player_team_id) AS player_team_id,
    MAX(player_clan_name) AS player_clan_name,
    COUNT(DISTINCT round_num) AS first_half_player_rounds,
    SUM(COALESCE(kills, 0)) AS first_half_kills,
    SUM(COALESCE(assists, 0)) AS first_half_assists,
    SUM(COALESCE(deaths, 0)) AS first_half_deaths,
    SUM(COALESCE(damage_dealt, 0)) AS first_half_damage_dealt,
    SUM(COALESCE(damage_taken, 0)) AS first_half_damage_taken,
    SUM(COALESCE(team_damage_dealt, 0)) AS first_half_team_damage_dealt,
    SUM(COALESCE(team_damage_taken, 0)) AS first_half_team_damage_taken,
    SUM(COALESCE(has_kill, 0)) AS first_half_rounds_with_kill,
    SUM(COALESCE(has_assist, 0)) AS first_half_rounds_with_assist,
    SUM(COALESCE(kast_round, 0)) AS first_half_kast_rounds,
    CAST(SUM(COALESCE(kast_round, 0)) AS DOUBLE) / 12.0 AS first_half_kast_rate,
    SUM(COALESCE(survived, 0)) AS first_half_survived_rounds,
    CAST(SUM(COALESCE(survived, 0)) AS DOUBLE) / 12.0 AS first_half_survival_rate,
    SUM(COALESCE(opening_kill, 0)) AS first_half_opening_kills,
    SUM(COALESCE(opening_death, 0)) AS first_half_opening_deaths,
    SUM(COALESCE(got_traded, 0)) AS first_half_trade_deaths,
    SUM(COALESCE(flashes_thrown, 0)) AS first_half_flashes_thrown,
    SUM(COALESCE(enemy_flashes, 0)) AS first_half_enemy_flashes,
    SUM(COALESCE(enemy_flash_duration_seconds, 0.0)) AS first_half_enemy_flash_duration_seconds,
    SUM(COALESCE(grenade_damage, 0)) AS first_half_grenade_damage
  FROM first_half_player_rounds
  GROUP BY match_id, map_partition, player_steam_id
),
first_half_economy AS (
  SELECT
    pr.match_id,
    pr.map_partition,
    pr.player_steam_id,
    COUNT(*) AS first_half_economy_source_rounds,
    SUM(CASE WHEN pr.start_money IS NOT NULL THEN 1 ELSE 0 END) AS first_half_start_money_observed_rounds,
    SUM(CASE WHEN pr.start_money IS NULL THEN 1 ELSE 0 END) AS first_half_start_money_null_rounds,
    SUM(CASE WHEN pr.start_equipment_value IS NOT NULL THEN 1 ELSE 0 END) AS first_half_start_equipment_value_observed_rounds,
    SUM(CASE WHEN pr.start_equipment_value IS NULL THEN 1 ELSE 0 END) AS first_half_start_equipment_value_null_rounds,
    CAST(SUM(CASE WHEN pr.start_money IS NOT NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0) AS first_half_start_money_available_rate,
    CAST(SUM(CASE WHEN pr.start_equipment_value IS NOT NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0) AS first_half_start_equipment_value_available_rate,
    SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) AS first_half_buy_type_observed_rounds,
    SUM(CASE WHEN tr.buy_type IS NULL THEN 1 ELSE 0 END) AS first_half_buy_type_null_rounds,
    CAST(SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(CAST(COUNT(*) AS DOUBLE), 0.0) AS first_half_buy_type_available_rate,
    CASE
      WHEN SUM(CASE WHEN pr.start_money IS NOT NULL THEN 1 ELSE 0 END) = COUNT(*)
       AND SUM(CASE WHEN pr.start_equipment_value IS NOT NULL THEN 1 ELSE 0 END) = COUNT(*)
       AND COUNT(*) = 12
      THEN 1
      ELSE 0
    END AS first_half_money_equipment_complete,
    CASE
      WHEN SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) = COUNT(*)
       AND COUNT(*) = 12
      THEN 1
      ELSE 0
    END AS first_half_buy_type_complete,
    AVG(CAST(pr.start_money AS DOUBLE)) AS first_half_avg_start_money,
    AVG(CAST(pr.start_equipment_value AS DOUBLE)) AS first_half_avg_start_equipment_value,
    CASE
      WHEN SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) = 0 THEN NULL
      ELSE SUM(CASE WHEN tr.buy_type = 'eco' THEN 1 ELSE 0 END)
    END AS first_half_eco_rounds,
    CASE
      WHEN SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) = 0 THEN NULL
      ELSE SUM(CASE WHEN tr.buy_type = 'force' THEN 1 ELSE 0 END)
    END AS first_half_force_rounds,
    CASE
      WHEN SUM(CASE WHEN tr.buy_type IS NOT NULL THEN 1 ELSE 0 END) = 0 THEN NULL
      ELSE SUM(CASE WHEN tr.buy_type = 'full' THEN 1 ELSE 0 END)
    END AS first_half_full_buy_rounds
  FROM first_half_player_rounds pr
  LEFT JOIN main.gold.gold_team_round_stats tr
    ON pr.match_id = tr.match_id
   AND pr.map_partition = tr.map_partition
   AND pr.round_num = tr.round_num
   AND pr.player_team_id = tr.team_id
  GROUP BY pr.match_id, pr.map_partition, pr.player_steam_id
),
first_half_weapon_usage_source AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    weapon,
    LOWER(TRIM(weapon)) AS normalized_weapon_name,
    LOWER(TRIM(weapon_class_name)) AS normalized_weapon_class_name,
    COALESCE(shots_fired, 0) AS shots_fired,
    COALESCE(kills, 0) AS kills,
    COALESCE(headshot_kills, 0) AS headshot_kills,
    CASE
      WHEN LOWER(TRIM(weapon)) IN ('awp', 'ssg 08', 'scar-20', 'g3sg1')
        OR LOWER(TRIM(weapon_class_name)) = 'sniper rifle'
      THEN 1
      ELSE 0
    END AS is_sniper_weapon
  FROM main.gold.gold_weapon_usage
  WHERE round_num BETWEEN 1 AND 12
),
first_half_weapon_usage AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    SUM(shots_fired) AS first_half_shots_fired,
    SUM(kills) AS first_half_weapon_kills,
    SUM(headshot_kills) AS first_half_headshot_kills,
    COUNT(DISTINCT weapon) AS first_half_distinct_weapons_used,
    SUM(CASE WHEN normalized_weapon_class_name = 'rifle' AND is_sniper_weapon = 0 THEN shots_fired ELSE 0 END) AS first_half_rifle_shots,
    SUM(CASE WHEN is_sniper_weapon = 1 THEN shots_fired ELSE 0 END) AS first_half_sniper_shots,
    SUM(CASE WHEN normalized_weapon_class_name = 'pistol' THEN shots_fired ELSE 0 END) AS first_half_pistol_shots
  FROM first_half_weapon_usage_source
  GROUP BY match_id, map_partition, player_steam_id
),
first_half_utility AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    SUM(COALESCE(flash_assists, 0)) AS first_half_flash_assists,
    SUM(COALESCE(grenades_thrown, 0)) AS first_half_grenades_thrown,
    SUM(COALESCE(flash_grenades_thrown, 0)) AS first_half_flash_grenades_thrown,
    SUM(COALESCE(he_grenades_thrown, 0)) AS first_half_he_grenades_thrown,
    SUM(COALESCE(molotovs_thrown, 0)) AS first_half_molotovs_thrown,
    SUM(COALESCE(incendiary_grenades_thrown, 0)) AS first_half_incendiary_grenades_thrown,
    SUM(COALESCE(smokes_thrown, 0)) AS first_half_smokes_thrown,
    SUM(COALESCE(total_utility_actions, 0)) AS first_half_total_utility_actions
  FROM main.gold.gold_utility_impact
  WHERE round_num BETWEEN 1 AND 12
  GROUP BY match_id, map_partition, player_steam_id
),
eligible_rows AS (
  SELECT
    pf.*,
    hs.halftime_ct_score,
    hs.halftime_t_score,
    ms.first_half_side,
    ms.second_half_side,
    fmr.future_round_count,
    fl.player_future_round_count,
    fl.future_kills_r13_plus,
    COALESCE(ec.first_half_economy_source_rounds, 0) AS first_half_economy_source_rounds,
    COALESCE(ec.first_half_start_money_observed_rounds, 0) AS first_half_start_money_observed_rounds,
    COALESCE(ec.first_half_start_money_null_rounds, 0) AS first_half_start_money_null_rounds,
    COALESCE(ec.first_half_start_equipment_value_observed_rounds, 0) AS first_half_start_equipment_value_observed_rounds,
    COALESCE(ec.first_half_start_equipment_value_null_rounds, 0) AS first_half_start_equipment_value_null_rounds,
    COALESCE(ec.first_half_start_money_available_rate, 0.0) AS first_half_start_money_available_rate,
    COALESCE(ec.first_half_start_equipment_value_available_rate, 0.0) AS first_half_start_equipment_value_available_rate,
    COALESCE(ec.first_half_buy_type_observed_rounds, 0) AS first_half_buy_type_observed_rounds,
    COALESCE(ec.first_half_buy_type_null_rounds, 0) AS first_half_buy_type_null_rounds,
    COALESCE(ec.first_half_buy_type_available_rate, 0.0) AS first_half_buy_type_available_rate,
    COALESCE(ec.first_half_money_equipment_complete, 0) AS first_half_money_equipment_complete,
    COALESCE(ec.first_half_buy_type_complete, 0) AS first_half_buy_type_complete,
    ec.first_half_avg_start_money,
    ec.first_half_avg_start_equipment_value,
    ec.first_half_eco_rounds,
    ec.first_half_force_rounds,
    ec.first_half_full_buy_rounds,
    COALESCE(wu.first_half_shots_fired, 0) AS first_half_shots_fired,
    COALESCE(wu.first_half_weapon_kills, 0) AS first_half_weapon_kills,
    COALESCE(wu.first_half_headshot_kills, 0) AS first_half_headshot_kills,
    CASE
      WHEN COALESCE(wu.first_half_weapon_kills, 0) > 0
      THEN CAST(COALESCE(wu.first_half_headshot_kills, 0) AS DOUBLE) / CAST(wu.first_half_weapon_kills AS DOUBLE)
      ELSE 0.0
    END AS first_half_headshot_kill_rate,
    COALESCE(wu.first_half_distinct_weapons_used, 0) AS first_half_distinct_weapons_used,
    COALESCE(wu.first_half_rifle_shots, 0) AS first_half_rifle_shots,
    COALESCE(wu.first_half_sniper_shots, 0) AS first_half_sniper_shots,
    COALESCE(wu.first_half_pistol_shots, 0) AS first_half_pistol_shots,
    COALESCE(ut.first_half_flash_assists, 0) AS first_half_flash_assists,
    COALESCE(ut.first_half_grenades_thrown, 0) AS first_half_grenades_thrown,
    COALESCE(ut.first_half_flash_grenades_thrown, 0) AS first_half_flash_grenades_thrown,
    COALESCE(ut.first_half_he_grenades_thrown, 0) AS first_half_he_grenades_thrown,
    COALESCE(ut.first_half_molotovs_thrown, 0) AS first_half_molotovs_thrown,
    COALESCE(ut.first_half_incendiary_grenades_thrown, 0) AS first_half_incendiary_grenades_thrown,
    COALESCE(ut.first_half_smokes_thrown, 0) AS first_half_smokes_thrown,
    COALESCE(ut.first_half_total_utility_actions, 0) AS first_half_total_utility_actions
  FROM first_half_player_features pf
  INNER JOIN future_player_rounds fl
    ON pf.match_id = fl.match_id
   AND pf.map_partition = fl.map_partition
   AND pf.player_steam_id = fl.player_steam_id
  INNER JOIN future_map_rounds fmr
    ON pf.match_id = fmr.match_id
   AND pf.map_partition = fmr.map_partition
  INNER JOIN halftime_scores hs
    ON pf.match_id = hs.match_id
   AND pf.map_partition = hs.map_partition
  INNER JOIN first_half_modal_side ms
    ON pf.match_id = ms.match_id
   AND pf.map_partition = ms.map_partition
   AND pf.player_steam_id = ms.player_steam_id
  LEFT JOIN first_half_economy ec
    ON pf.match_id = ec.match_id
   AND pf.map_partition = ec.map_partition
   AND pf.player_steam_id = ec.player_steam_id
  LEFT JOIN first_half_weapon_usage wu
    ON pf.match_id = wu.match_id
   AND pf.map_partition = wu.map_partition
   AND pf.player_steam_id = wu.player_steam_id
  LEFT JOIN first_half_utility ut
    ON pf.match_id = ut.match_id
   AND pf.map_partition = ut.map_partition
   AND pf.player_steam_id = ut.player_steam_id
  WHERE pf.first_half_player_rounds = 12
    AND fmr.future_round_count > 0
    AND fl.player_future_round_count > 0
    AND hs.halftime_ct_score + hs.halftime_t_score = 12
    AND pf.map_name <> 'train'
)
SELECT
  match_id,
  map_partition,
  player_steam_id,
  match_key,
  match_date,
  match_datetime,
  event_key,
  event_name,
  raw_map_name,
  map_name,
  team1_key,
  team2_key,
  team1_name,
  team2_name,
  team1_hltv_id,
  team2_hltv_id,
  player_hltv_id,
  player_canonical_name,
  player_name,
  player_team_id,
  player_clan_name,
  12 AS prediction_cutoff_round,
  halftime_ct_score,
  halftime_t_score,
  halftime_ct_score - halftime_t_score AS halftime_score_diff_ct,
  first_half_side,
  second_half_side,
  first_half_player_rounds,
  future_round_count,
  player_future_round_count,
  future_kills_r13_plus,
  first_half_kills,
  first_half_assists,
  first_half_deaths,
  first_half_damage_dealt,
  first_half_damage_taken,
  first_half_team_damage_dealt,
  first_half_team_damage_taken,
  first_half_rounds_with_kill,
  first_half_rounds_with_assist,
  first_half_kast_rounds,
  first_half_kast_rate,
  first_half_survived_rounds,
  first_half_survival_rate,
  first_half_opening_kills,
  first_half_opening_deaths,
  first_half_trade_deaths,
  first_half_flashes_thrown,
  first_half_enemy_flashes,
  first_half_enemy_flash_duration_seconds,
  first_half_grenade_damage,
  first_half_economy_source_rounds,
  first_half_start_money_observed_rounds,
  first_half_start_money_null_rounds,
  first_half_start_equipment_value_observed_rounds,
  first_half_start_equipment_value_null_rounds,
  first_half_start_money_available_rate,
  first_half_start_equipment_value_available_rate,
  first_half_buy_type_observed_rounds,
  first_half_buy_type_null_rounds,
  first_half_buy_type_available_rate,
  first_half_money_equipment_complete,
  first_half_buy_type_complete,
  first_half_avg_start_money,
  first_half_avg_start_equipment_value,
  first_half_eco_rounds,
  first_half_force_rounds,
  first_half_full_buy_rounds,
  first_half_shots_fired,
  first_half_weapon_kills,
  first_half_headshot_kills,
  first_half_headshot_kill_rate,
  first_half_distinct_weapons_used,
  first_half_rifle_shots,
  first_half_sniper_shots,
  first_half_pistol_shots,
  first_half_flash_assists,
  first_half_grenades_thrown,
  first_half_flash_grenades_thrown,
  first_half_he_grenades_thrown,
  first_half_molotovs_thrown,
  first_half_incendiary_grenades_thrown,
  first_half_smokes_thrown,
  first_half_total_utility_actions
FROM eligible_rows;
