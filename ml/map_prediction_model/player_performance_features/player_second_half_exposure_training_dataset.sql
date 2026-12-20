-- =============================================================================
-- player_second_half_exposure_training_dataset.sql
-- -----------------------------------------------------------------------------
-- Final Trino training dataset contract for player_second_half_exposure_v1.
--
-- Grain:
--   exactly one row per (match_id, map_partition).
--
-- Sources:
--   hltv_ml.v_player_second_half_kills_training_dataset
--
-- Leakage boundary:
--   source rows are already bounded to round-12 halftime features. This exposure
--   contract keeps map-level future_round_count only as the regression target
--   and derives overtime/long-map labels from that target. It does not expose
--   player labels such as future_kills_r13_plus and does not use economy values.
--
-- Column contract:
--   identifiers: match_id, map_partition, map_key
--   target: future_round_count
--   labels: overtime_label, long_map_label
--   halftime-safe features: map, halftime score, first-half player stat map
--     aggregates, historical contact/prior map aggregates, and history-depth
--     bucket modes selected by frequency with lexical tie-break
--   audit columns: target_name, dataset_contract_version, match/event/team
--     metadata, prediction_cutoff_round, active-map fields, source row counts,
--     and long_map_future_round_threshold
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_ml;

CREATE OR REPLACE VIEW hltv_ml.v_player_second_half_exposure_training_dataset AS
WITH source_player_rows AS (
  SELECT *
  FROM hltv_ml.v_player_second_half_kills_training_dataset
  WHERE target_name = 'player_second_half_kills_v1'
    AND prediction_cutoff_round = 12
    AND future_round_count > 0
    AND player_future_round_count > 0
    AND halftime_ct_score + halftime_t_score = 12
    AND active_v1_map_pool_member = 1
),
contact_history_depth_bucket_counts AS (
  SELECT
    match_id,
    map_partition,
    contact_history_depth_bucket,
    COUNT(*) AS bucket_row_count
  FROM source_player_rows
  GROUP BY match_id, map_partition, contact_history_depth_bucket
),
contact_history_depth_bucket_modes AS (
  SELECT
    match_id,
    map_partition,
    contact_history_depth_bucket AS contact_history_depth_bucket_mode
  FROM (
    SELECT
      match_id,
      map_partition,
      contact_history_depth_bucket,
      bucket_row_count,
      ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition
        ORDER BY bucket_row_count DESC, contact_history_depth_bucket ASC
      ) AS bucket_rank
    FROM contact_history_depth_bucket_counts
  ) ranked_contact_buckets
  WHERE bucket_rank = 1
),
prior_history_depth_bucket_counts AS (
  SELECT
    match_id,
    map_partition,
    prior_history_depth_bucket,
    COUNT(*) AS bucket_row_count
  FROM source_player_rows
  GROUP BY match_id, map_partition, prior_history_depth_bucket
),
prior_history_depth_bucket_modes AS (
  SELECT
    match_id,
    map_partition,
    prior_history_depth_bucket AS prior_history_depth_bucket_mode
  FROM (
    SELECT
      match_id,
      map_partition,
      prior_history_depth_bucket,
      bucket_row_count,
      ROW_NUMBER() OVER (
        PARTITION BY match_id, map_partition
        ORDER BY bucket_row_count DESC, prior_history_depth_bucket ASC
      ) AS bucket_rank
    FROM prior_history_depth_bucket_counts
  ) ranked_prior_buckets
  WHERE bucket_rank = 1
),
map_rollup AS (
  SELECT
    match_id,
    map_partition,
    CAST(match_id AS VARCHAR) || ':' || CAST(map_partition AS VARCHAR) AS map_key,
    MIN(match_key) AS match_key,
    MIN(match_date) AS match_date,
    MIN(match_datetime) AS match_datetime,
    MIN(event_key) AS event_key,
    MIN(event_name) AS event_name,
    MIN(raw_map_name) AS raw_map_name,
    MIN(map_name) AS map_name,
    MIN(team1_key) AS team1_key,
    MIN(team2_key) AS team2_key,
    MIN(team1_name) AS team1_name,
    MIN(team2_name) AS team2_name,
    MIN(team1_hltv_id) AS team1_hltv_id,
    MIN(team2_hltv_id) AS team2_hltv_id,
    MIN(prediction_cutoff_round) AS prediction_cutoff_round,
    MIN(active_map_pool_version) AS active_map_pool_version,
    MIN(active_v1_map_pool_member) AS active_v1_map_pool_member,
    COUNT(*) AS source_player_row_count,
    COUNT(DISTINCT player_steam_id) AS source_unique_player_count,
    MIN(halftime_ct_score) AS halftime_ct_score,
    MIN(halftime_t_score) AS halftime_t_score,
    MIN(halftime_score_diff_ct) AS halftime_score_diff_ct,
    MIN(future_round_count) AS future_round_count,
    MIN(future_round_count) AS min_future_round_count,
    MAX(future_round_count) AS max_future_round_count,
    MIN(player_future_round_count) AS min_player_future_round_count,
    MAX(player_future_round_count) AS max_player_future_round_count,
    10 AS long_map_future_round_threshold,
    SUM(first_half_kills) AS first_half_kills_map_sum,
    SUM(first_half_assists) AS first_half_assists_map_sum,
    SUM(first_half_deaths) AS first_half_deaths_map_sum,
    SUM(first_half_damage_dealt) AS first_half_damage_dealt_map_sum,
    SUM(first_half_damage_taken) AS first_half_damage_taken_map_sum,
    SUM(first_half_rounds_with_kill) AS first_half_rounds_with_kill_map_sum,
    SUM(first_half_rounds_with_assist) AS first_half_rounds_with_assist_map_sum,
    SUM(first_half_kast_rounds) AS first_half_kast_rounds_map_sum,
    SUM(first_half_survived_rounds) AS first_half_survived_rounds_map_sum,
    SUM(first_half_opening_kills) AS first_half_opening_kills_map_sum,
    SUM(first_half_opening_deaths) AS first_half_opening_deaths_map_sum,
    SUM(first_half_trade_deaths) AS first_half_trade_deaths_map_sum,
    SUM(first_half_flashes_thrown) AS first_half_flashes_thrown_map_sum,
    SUM(first_half_enemy_flashes) AS first_half_enemy_flashes_map_sum,
    SUM(first_half_grenade_damage) AS first_half_grenade_damage_map_sum,
    SUM(first_half_shots_fired) AS first_half_shots_fired_map_sum,
    SUM(first_half_headshot_kills) AS first_half_headshot_kills_map_sum,
    SUM(first_half_flash_assists) AS first_half_flash_assists_map_sum,
    SUM(first_half_grenades_thrown) AS first_half_grenades_thrown_map_sum,
    SUM(first_half_flash_grenades_thrown) AS first_half_flash_grenades_thrown_map_sum,
    SUM(first_half_he_grenades_thrown) AS first_half_he_grenades_thrown_map_sum,
    SUM(first_half_molotovs_thrown) AS first_half_molotovs_thrown_map_sum,
    SUM(first_half_incendiary_grenades_thrown) AS first_half_incendiary_grenades_thrown_map_sum,
    SUM(first_half_smokes_thrown) AS first_half_smokes_thrown_map_sum,
    SUM(first_half_total_utility_actions) AS first_half_total_utility_actions_map_sum,
    AVG(first_half_kast_rate) AS first_half_kast_rate_map_mean,
    AVG(first_half_survival_rate) AS first_half_survival_rate_map_mean,
    AVG(first_half_headshot_kill_rate) AS first_half_headshot_kill_rate_map_mean,
    AVG(player_contact_prior_event_count) AS player_contact_prior_event_count_map_mean,
    AVG(player_contact_prior_damage_sum) AS player_contact_prior_damage_sum_map_mean,
    AVG(player_contact_prior_match_count) AS player_contact_prior_match_count_map_mean,
    AVG(opponent_t_contact_prior_event_count) AS opponent_t_contact_prior_event_count_map_mean,
    AVG(opponent_t_attack_prior_event_count) AS opponent_t_attack_prior_event_count_map_mean,
    AVG(opponent_t_contact_prior_damage_sum) AS opponent_t_contact_prior_damage_sum_map_mean,
    AVG(opponent_t_contact_prior_match_count) AS opponent_t_contact_prior_match_count_map_mean,
    AVG(opponent_t_site_prior_event_count) AS opponent_t_site_prior_event_count_map_mean,
    AVG(opponent_t_site_attack_prior_event_count) AS opponent_t_site_attack_prior_event_count_map_mean,
    AVG(player_opponent_t_place_overlap_score) AS player_opponent_t_place_overlap_score_map_mean,
    AVG(player_contact_places_covered_by_opponent_t_rate) AS player_contact_places_covered_by_opponent_t_rate_map_mean,
    AVG(opponent_t_places_covered_by_player_rate) AS opponent_t_places_covered_by_player_rate_map_mean,
    AVG(player_opponent_t_site_overlap_score) AS player_opponent_t_site_overlap_score_map_mean,
    AVG(opponent_t_a_site_contact_share) AS opponent_t_a_site_contact_share_map_mean,
    AVG(opponent_t_b_site_contact_share) AS opponent_t_b_site_contact_share_map_mean,
    AVG(opponent_t_a_site_attack_share) AS opponent_t_a_site_attack_share_map_mean,
    AVG(opponent_t_b_site_attack_share) AS opponent_t_b_site_attack_share_map_mean,
    AVG(player_recent_prior_match_count) AS player_recent_prior_match_count_map_mean,
    AVG(player_recent_kills_per_round_prior_3) AS player_recent_kills_per_round_prior_3_map_mean,
    AVG(player_recent_kills_per_round_prior_5) AS player_recent_kills_per_round_prior_5_map_mean,
    AVG(player_recent_kills_per_round_prior_10) AS player_recent_kills_per_round_prior_10_map_mean,
    AVG(player_map_side_prior_match_count) AS player_map_side_prior_match_count_map_mean,
    AVG(player_map_side_kills_per_round_prior) AS player_map_side_kills_per_round_prior_map_mean,
    AVG(player_team_share_prior_match_count) AS player_team_share_prior_match_count_map_mean,
    AVG(player_team_kill_share_prior_5) AS player_team_kill_share_prior_5_map_mean,
    AVG(player_team_kill_share_prior_10) AS player_team_kill_share_prior_10_map_mean,
    AVG(team_pace_prior_match_count) AS team_pace_prior_match_count_map_mean,
    AVG(team_kills_per_round_prior_10) AS team_kills_per_round_prior_10_map_mean,
    AVG(team_rounds_per_map_prior_10) AS team_rounds_per_map_prior_10_map_mean,
    AVG(opponent_defense_prior_match_count) AS opponent_defense_prior_match_count_map_mean,
    AVG(opponent_deaths_allowed_per_round_prior_10) AS opponent_deaths_allowed_per_round_prior_10_map_mean,
    AVG(opponent_kills_per_round_prior_10) AS opponent_kills_per_round_prior_10_map_mean,
    AVG(prior_history_min_match_count) AS prior_history_min_match_count_map_mean,
    AVG(contact_features_joined) AS contact_features_joined_map_rate,
    AVG(rolling_priors_joined) AS rolling_priors_joined_map_rate,
    AVG(player_contact_history_missing) AS player_contact_history_missing_map_rate,
    AVG(opponent_t_contact_history_missing) AS opponent_t_contact_history_missing_map_rate,
    AVG(contact_overlap_fallback_used) AS contact_overlap_fallback_used_map_rate,
    AVG(player_recent_history_missing) AS player_recent_history_missing_map_rate,
    AVG(player_map_side_history_missing) AS player_map_side_history_missing_map_rate,
    AVG(player_team_share_history_missing) AS player_team_share_history_missing_map_rate,
    AVG(team_pace_history_missing) AS team_pace_history_missing_map_rate,
    AVG(opponent_defense_history_missing) AS opponent_defense_history_missing_map_rate
  FROM source_player_rows
  GROUP BY match_id, map_partition
),
filtered_map_rows AS (
  SELECT
    mr.*,
    chbm.contact_history_depth_bucket_mode,
    phbm.prior_history_depth_bucket_mode
  FROM map_rollup mr
  LEFT JOIN contact_history_depth_bucket_modes chbm
    ON mr.match_id = chbm.match_id
   AND mr.map_partition = chbm.map_partition
  LEFT JOIN prior_history_depth_bucket_modes phbm
    ON mr.match_id = phbm.match_id
   AND mr.map_partition = phbm.map_partition
  WHERE mr.min_future_round_count = mr.max_future_round_count
)
SELECT
  match_id,
  map_partition,
  'player_second_half_exposure_v1' AS target_name,
  'player_second_half_exposure_v1.0' AS dataset_contract_version,
  map_key,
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
  prediction_cutoff_round,
  active_map_pool_version,
  active_v1_map_pool_member,
  source_player_row_count,
  source_unique_player_count,
  halftime_ct_score,
  halftime_t_score,
  halftime_score_diff_ct,
  future_round_count,
  CASE WHEN future_round_count > 12 THEN 1 ELSE 0 END AS overtime_label,
  CASE WHEN future_round_count >= long_map_future_round_threshold THEN 1 ELSE 0 END AS long_map_label,
  long_map_future_round_threshold,
  first_half_kills_map_sum,
  first_half_assists_map_sum,
  first_half_deaths_map_sum,
  first_half_damage_dealt_map_sum,
  first_half_damage_taken_map_sum,
  first_half_rounds_with_kill_map_sum,
  first_half_rounds_with_assist_map_sum,
  first_half_kast_rounds_map_sum,
  first_half_survived_rounds_map_sum,
  first_half_opening_kills_map_sum,
  first_half_opening_deaths_map_sum,
  first_half_trade_deaths_map_sum,
  first_half_flashes_thrown_map_sum,
  first_half_enemy_flashes_map_sum,
  first_half_grenade_damage_map_sum,
  first_half_shots_fired_map_sum,
  first_half_headshot_kills_map_sum,
  first_half_flash_assists_map_sum,
  first_half_grenades_thrown_map_sum,
  first_half_flash_grenades_thrown_map_sum,
  first_half_he_grenades_thrown_map_sum,
  first_half_molotovs_thrown_map_sum,
  first_half_incendiary_grenades_thrown_map_sum,
  first_half_smokes_thrown_map_sum,
  first_half_total_utility_actions_map_sum,
  first_half_kast_rate_map_mean,
  first_half_survival_rate_map_mean,
  first_half_headshot_kill_rate_map_mean,
  player_contact_prior_event_count_map_mean,
  player_contact_prior_damage_sum_map_mean,
  player_contact_prior_match_count_map_mean,
  opponent_t_contact_prior_event_count_map_mean,
  opponent_t_attack_prior_event_count_map_mean,
  opponent_t_contact_prior_damage_sum_map_mean,
  opponent_t_contact_prior_match_count_map_mean,
  opponent_t_site_prior_event_count_map_mean,
  opponent_t_site_attack_prior_event_count_map_mean,
  player_opponent_t_place_overlap_score_map_mean,
  player_contact_places_covered_by_opponent_t_rate_map_mean,
  opponent_t_places_covered_by_player_rate_map_mean,
  player_opponent_t_site_overlap_score_map_mean,
  opponent_t_a_site_contact_share_map_mean,
  opponent_t_b_site_contact_share_map_mean,
  opponent_t_a_site_attack_share_map_mean,
  opponent_t_b_site_attack_share_map_mean,
  player_recent_prior_match_count_map_mean,
  player_recent_kills_per_round_prior_3_map_mean,
  player_recent_kills_per_round_prior_5_map_mean,
  player_recent_kills_per_round_prior_10_map_mean,
  player_map_side_prior_match_count_map_mean,
  player_map_side_kills_per_round_prior_map_mean,
  player_team_share_prior_match_count_map_mean,
  player_team_kill_share_prior_5_map_mean,
  player_team_kill_share_prior_10_map_mean,
  team_pace_prior_match_count_map_mean,
  team_kills_per_round_prior_10_map_mean,
  team_rounds_per_map_prior_10_map_mean,
  opponent_defense_prior_match_count_map_mean,
  opponent_deaths_allowed_per_round_prior_10_map_mean,
  opponent_kills_per_round_prior_10_map_mean,
  prior_history_min_match_count_map_mean,
  contact_features_joined_map_rate,
  rolling_priors_joined_map_rate,
  player_contact_history_missing_map_rate,
  opponent_t_contact_history_missing_map_rate,
  contact_overlap_fallback_used_map_rate,
  player_recent_history_missing_map_rate,
  player_map_side_history_missing_map_rate,
  player_team_share_history_missing_map_rate,
  team_pace_history_missing_map_rate,
  opponent_defense_history_missing_map_rate,
  contact_history_depth_bucket_mode,
  prior_history_depth_bucket_mode
FROM filtered_map_rows;
