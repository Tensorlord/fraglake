-- =============================================================================
-- player_second_half_kills_training_dataset.sql
-- -----------------------------------------------------------------------------
-- Final Trino training dataset contract for player_second_half_kills_v1.
--
-- Grain:
--   exactly one row per (match_id, map_partition, player_steam_id).
--
-- Sources:
--   hltv_ml.v_player_second_half_kills_gold_base
--   hltv_ml.v_player_second_half_kills_contact_features
--   hltv_ml.v_player_second_half_kills_rolling_priors
--
-- Leakage boundary:
--   gold first-half features are already bounded to rounds 1-12, the label is
--   future_kills_r13_plus from round 13 onward, and contact features are prior
--   history only. This final contract avoids continuous position-state sources.
--
-- Column contract:
--   identifiers: match_id, map_partition, player_steam_id
--   label: future_kills_r13_plus
--   gold features: halftime score, first/second-half side, first-half player
--     performance, nullable economy values plus explicit economy availability
--     metrics, weapon, and utility aggregates
--   contact features: player/opponent prior contact depth, place/site overlap,
--     coverage, site shares, missing-history flags, and fallback flags
--   rolling priors: player recent form, player map-side baseline, player-team
--     kill share, team pace, opponent deaths-allowed strength, history depth
--   audit columns: target_name, dataset_contract_version, match/event/player
--     metadata, prediction_cutoff_round, map-level future_round_count,
--     player_future_round_count, active-map fields,
--     contact_features_joined, rolling_priors_joined, and history-depth buckets
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE VIEW hltv_ml.v_player_second_half_kills_training_dataset AS
WITH active_v1_map_pool(map_name) AS (
  VALUES
    ('ancient'),
    ('anubis'),
    ('dust2'),
    ('inferno'),
    ('mirage'),
    ('nuke'),
    ('overpass')
),
joined_features AS (
  SELECT
    gb.match_id,
    gb.map_partition,
    gb.player_steam_id,
    'player_second_half_kills_v1' AS target_name,
    'player_second_half_kills_v1.0' AS dataset_contract_version,
    gb.match_key,
    gb.match_date,
    gb.match_datetime,
    gb.event_key,
    gb.event_name,
    gb.raw_map_name,
    gb.map_name,
    gb.team1_key,
    gb.team2_key,
    gb.team1_name,
    gb.team2_name,
    gb.team1_hltv_id,
    gb.team2_hltv_id,
    gb.player_hltv_id,
    gb.player_canonical_name,
    gb.player_name,
    gb.player_team_id,
    gb.player_clan_name,
    gb.prediction_cutoff_round,
    'v1_active_7_excludes_train' AS active_map_pool_version,
    CASE WHEN gb.map_name IN (SELECT map_name FROM active_v1_map_pool) THEN 1 ELSE 0 END AS active_v1_map_pool_member,
    CASE WHEN cf.player_steam_id IS NULL THEN 0 ELSE 1 END AS contact_features_joined,
    CASE WHEN rp.player_steam_id IS NULL THEN 0 ELSE 1 END AS rolling_priors_joined,
    gb.halftime_ct_score,
    gb.halftime_t_score,
    gb.halftime_score_diff_ct,
    gb.first_half_side,
    gb.second_half_side,
    gb.first_half_player_rounds,
    gb.future_round_count,
    gb.player_future_round_count,
    gb.future_kills_r13_plus,
    gb.first_half_kills,
    gb.first_half_assists,
    gb.first_half_deaths,
    gb.first_half_damage_dealt,
    gb.first_half_damage_taken,
    gb.first_half_team_damage_dealt,
    gb.first_half_team_damage_taken,
    gb.first_half_rounds_with_kill,
    gb.first_half_rounds_with_assist,
    gb.first_half_kast_rounds,
    gb.first_half_kast_rate,
    gb.first_half_survived_rounds,
    gb.first_half_survival_rate,
    gb.first_half_opening_kills,
    gb.first_half_opening_deaths,
    gb.first_half_trade_deaths,
    gb.first_half_flashes_thrown,
    gb.first_half_enemy_flashes,
    gb.first_half_enemy_flash_duration_seconds,
    gb.first_half_grenade_damage,
    gb.first_half_economy_source_rounds,
    gb.first_half_start_money_observed_rounds,
    gb.first_half_start_money_null_rounds,
    gb.first_half_start_equipment_value_observed_rounds,
    gb.first_half_start_equipment_value_null_rounds,
    gb.first_half_start_money_available_rate,
    gb.first_half_start_equipment_value_available_rate,
    gb.first_half_buy_type_observed_rounds,
    gb.first_half_buy_type_null_rounds,
    gb.first_half_buy_type_available_rate,
    gb.first_half_money_equipment_complete,
    gb.first_half_buy_type_complete,
    gb.first_half_avg_start_money,
    gb.first_half_avg_start_equipment_value,
    gb.first_half_eco_rounds,
    gb.first_half_force_rounds,
    gb.first_half_full_buy_rounds,
    gb.first_half_shots_fired,
    gb.first_half_weapon_kills,
    gb.first_half_headshot_kills,
    gb.first_half_headshot_kill_rate,
    gb.first_half_distinct_weapons_used,
    gb.first_half_rifle_shots,
    gb.first_half_sniper_shots,
    gb.first_half_pistol_shots,
    gb.first_half_flash_assists,
    gb.first_half_grenades_thrown,
    gb.first_half_flash_grenades_thrown,
    gb.first_half_he_grenades_thrown,
    gb.first_half_molotovs_thrown,
    gb.first_half_incendiary_grenades_thrown,
    gb.first_half_smokes_thrown,
    gb.first_half_total_utility_actions,
    COALESCE(cf.player_contact_prior_event_count, 0.0) AS player_contact_prior_event_count,
    COALESCE(cf.player_contact_prior_damage_sum, 0.0) AS player_contact_prior_damage_sum,
    COALESCE(cf.player_contact_prior_match_count, 0) AS player_contact_prior_match_count,
    COALESCE(cf.player_contact_prior_match_place_count, 0) AS player_contact_prior_match_place_count,
    COALESCE(cf.player_contact_prior_place_count, 0) AS player_contact_prior_place_count,
    COALESCE(cf.opponent_t_contact_prior_event_count, 0.0) AS opponent_t_contact_prior_event_count,
    COALESCE(cf.opponent_t_attack_prior_event_count, 0.0) AS opponent_t_attack_prior_event_count,
    COALESCE(cf.opponent_t_contact_prior_damage_sum, 0.0) AS opponent_t_contact_prior_damage_sum,
    COALESCE(cf.opponent_t_contact_prior_match_count, 0) AS opponent_t_contact_prior_match_count,
    COALESCE(cf.opponent_t_contact_prior_match_place_count, 0) AS opponent_t_contact_prior_match_place_count,
    COALESCE(cf.opponent_t_contact_prior_place_count, 0) AS opponent_t_contact_prior_place_count,
    COALESCE(cf.opponent_t_site_prior_event_count, 0.0) AS opponent_t_site_prior_event_count,
    COALESCE(cf.opponent_t_site_attack_prior_event_count, 0.0) AS opponent_t_site_attack_prior_event_count,
    COALESCE(cf.player_opponent_t_place_overlap_score, 0.0) AS player_opponent_t_place_overlap_score,
    COALESCE(cf.player_contact_places_covered_by_opponent_t_rate, 0.0) AS player_contact_places_covered_by_opponent_t_rate,
    COALESCE(cf.opponent_t_places_covered_by_player_rate, 0.0) AS opponent_t_places_covered_by_player_rate,
    COALESCE(cf.player_opponent_t_site_overlap_score, 0.0) AS player_opponent_t_site_overlap_score,
    COALESCE(cf.opponent_t_a_site_contact_share, 0.0) AS opponent_t_a_site_contact_share,
    COALESCE(cf.opponent_t_b_site_contact_share, 0.0) AS opponent_t_b_site_contact_share,
    COALESCE(cf.opponent_t_a_site_attack_share, 0.0) AS opponent_t_a_site_attack_share,
    COALESCE(cf.opponent_t_b_site_attack_share, 0.0) AS opponent_t_b_site_attack_share,
    COALESCE(cf.player_contact_history_missing, 1) AS player_contact_history_missing,
    COALESCE(cf.opponent_t_contact_history_missing, 1) AS opponent_t_contact_history_missing,
    COALESCE(cf.contact_overlap_fallback_used, 1) AS contact_overlap_fallback_used,
    COALESCE(rp.player_recent_prior_match_count, 0) AS player_recent_prior_match_count,
    rp.player_recent_kills_per_round_prior_3,
    rp.player_recent_kills_per_round_prior_5,
    rp.player_recent_kills_per_round_prior_10,
    COALESCE(rp.player_map_side_prior_match_count, 0) AS player_map_side_prior_match_count,
    rp.player_map_side_kills_per_round_prior,
    COALESCE(rp.player_team_share_prior_match_count, 0) AS player_team_share_prior_match_count,
    rp.player_team_kill_share_prior_5,
    rp.player_team_kill_share_prior_10,
    COALESCE(rp.team_pace_prior_match_count, 0) AS team_pace_prior_match_count,
    rp.team_kills_per_round_prior_10,
    rp.team_rounds_per_map_prior_10,
    COALESCE(rp.opponent_defense_prior_match_count, 0) AS opponent_defense_prior_match_count,
    rp.opponent_deaths_allowed_per_round_prior_10,
    rp.opponent_kills_per_round_prior_10,
    COALESCE(rp.player_recent_history_missing, 1) AS player_recent_history_missing,
    COALESCE(rp.player_map_side_history_missing, 1) AS player_map_side_history_missing,
    COALESCE(rp.player_team_share_history_missing, 1) AS player_team_share_history_missing,
    COALESCE(rp.team_pace_history_missing, 1) AS team_pace_history_missing,
    COALESCE(rp.opponent_defense_history_missing, 1) AS opponent_defense_history_missing,
    COALESCE(rp.prior_history_min_match_count, 0) AS prior_history_min_match_count,
    COALESCE(rp.prior_history_depth_bucket, 'none') AS prior_history_depth_bucket,
    CASE
      WHEN LEAST(
        COALESCE(cf.player_contact_prior_match_count, 0),
        COALESCE(cf.opponent_t_contact_prior_match_count, 0)
      ) = 0 THEN 'none'
      WHEN LEAST(
        COALESCE(cf.player_contact_prior_match_count, 0),
        COALESCE(cf.opponent_t_contact_prior_match_count, 0)
      ) < 3 THEN 'low'
      WHEN LEAST(
        COALESCE(cf.player_contact_prior_match_count, 0),
        COALESCE(cf.opponent_t_contact_prior_match_count, 0)
      ) < 10 THEN 'medium'
      ELSE 'high'
    END AS contact_history_depth_bucket
  FROM hltv_ml.v_player_second_half_kills_gold_base gb
  LEFT JOIN hltv_ml.v_player_second_half_kills_contact_features cf
    ON gb.match_id = cf.match_id
   AND gb.map_partition = cf.map_partition
   AND gb.player_steam_id = cf.player_steam_id
  LEFT JOIN hltv_ml.v_player_second_half_kills_rolling_priors rp
    ON gb.match_id = rp.match_id
   AND gb.map_partition = rp.map_partition
   AND gb.player_steam_id = rp.player_steam_id
),
filtered_contract_rows AS (
  SELECT *
  FROM joined_features
  WHERE prediction_cutoff_round = 12
    AND first_half_player_rounds = 12
    AND future_round_count > 0
    AND player_future_round_count > 0
    AND halftime_ct_score + halftime_t_score = 12
    AND active_v1_map_pool_member = 1
)
SELECT
  match_id,
  map_partition,
  player_steam_id,
  target_name,
  dataset_contract_version,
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
  prediction_cutoff_round,
  active_map_pool_version,
  active_v1_map_pool_member,
  contact_features_joined,
  rolling_priors_joined,
  halftime_ct_score,
  halftime_t_score,
  halftime_score_diff_ct,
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
  first_half_total_utility_actions,
  player_contact_prior_event_count,
  player_contact_prior_damage_sum,
  player_contact_prior_match_count,
  player_contact_prior_match_place_count,
  player_contact_prior_place_count,
  opponent_t_contact_prior_event_count,
  opponent_t_attack_prior_event_count,
  opponent_t_contact_prior_damage_sum,
  opponent_t_contact_prior_match_count,
  opponent_t_contact_prior_match_place_count,
  opponent_t_contact_prior_place_count,
  opponent_t_site_prior_event_count,
  opponent_t_site_attack_prior_event_count,
  player_opponent_t_place_overlap_score,
  player_contact_places_covered_by_opponent_t_rate,
  opponent_t_places_covered_by_player_rate,
  player_opponent_t_site_overlap_score,
  opponent_t_a_site_contact_share,
  opponent_t_b_site_contact_share,
  opponent_t_a_site_attack_share,
  opponent_t_b_site_attack_share,
  player_contact_history_missing,
  opponent_t_contact_history_missing,
  contact_overlap_fallback_used,
  player_recent_prior_match_count,
  player_recent_kills_per_round_prior_3,
  player_recent_kills_per_round_prior_5,
  player_recent_kills_per_round_prior_10,
  player_map_side_prior_match_count,
  player_map_side_kills_per_round_prior,
  player_team_share_prior_match_count,
  player_team_kill_share_prior_5,
  player_team_kill_share_prior_10,
  team_pace_prior_match_count,
  team_kills_per_round_prior_10,
  team_rounds_per_map_prior_10,
  opponent_defense_prior_match_count,
  opponent_deaths_allowed_per_round_prior_10,
  opponent_kills_per_round_prior_10,
  player_recent_history_missing,
  player_map_side_history_missing,
  player_team_share_history_missing,
  team_pace_history_missing,
  opponent_defense_history_missing,
  prior_history_min_match_count,
  prior_history_depth_bucket,
  contact_history_depth_bucket
FROM filtered_contract_rows;
