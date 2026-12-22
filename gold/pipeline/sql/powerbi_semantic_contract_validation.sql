-- =============================================================================
-- Power BI Semantic Contract Validation
-- =============================================================================
-- Purpose:
--   Detect schema drift for the gold_v2 semantic mart surface in main.gold_v2.
--   Drift categories:
--     * missing_expected_column
--     * unexpected_column
--     * data_type_mismatch
--     * rejected_map_leakage
--     * blank_player_last_place_name
--     * duplicate_position_sample_grain
--     * invalid_position_sample_offset
--   Position-sample quality checks read only bounded gold_v2 marts. Do not
--   validate semantic contracts by scanning silver player_states directly.
--   fact_weapon_usage, fact_team_round and fact_player_round are intentionally not
--   enumerated: their schema is owned by the gold_v2 catalog manifests.
-- =============================================================================

CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_contract_column_drift AS
WITH expected_columns AS (
  SELECT * FROM (
  VALUES
    ('fact_opening_duel', 'match_id', 'bigint'),
    ('fact_opening_duel', 'map_partition', 'bigint'),
    ('fact_opening_duel', 'round_num', 'integer'),
    ('fact_opening_duel', 'match_key', 'bigint'),
    ('fact_opening_duel', 'match_date', 'date'),
    ('fact_opening_duel', 'match_datetime', 'timestamp(3) with time zone'),
    ('fact_opening_duel', 'map_name', 'varchar'),
    ('fact_opening_duel', 'event_key', 'bigint'),
    ('fact_opening_duel', 'event_name', 'varchar'),
    ('fact_opening_duel', 'team1_key', 'bigint'),
    ('fact_opening_duel', 'team2_key', 'bigint'),
    ('fact_opening_duel', 'team1_name', 'varchar'),
    ('fact_opening_duel', 'team2_name', 'varchar'),
    ('fact_opening_duel', 'team1_hltv_id', 'integer'),
    ('fact_opening_duel', 'team2_hltv_id', 'integer'),
    ('fact_opening_duel', 'kill_event_key', 'varchar'),
    ('fact_opening_duel', 'opening_kill_tick', 'bigint'),
    ('fact_opening_duel', 'opening_kill_game_time', 'double'),
    ('fact_opening_duel', 'opening_kill_round_time_from_freeze_end', 'double'),
    ('fact_opening_duel', 'opening_killer_steam_id', 'bigint'),
    ('fact_opening_duel', 'opening_killer_name', 'varchar'),
    ('fact_opening_duel', 'opening_killer_team_id', 'integer'),
    ('fact_opening_duel', 'opening_killer_side', 'varchar'),
    ('fact_opening_duel', 'opening_killer_clan_name', 'varchar'),
    ('fact_opening_duel', 'opening_killer_hltv_id', 'integer'),
    ('fact_opening_duel', 'opening_killer_canonical_name', 'varchar'),
    ('fact_opening_duel', 'opening_killer_identity_status', 'varchar'),
    ('fact_opening_duel', 'opening_killer_team_hltv_id', 'integer'),
    ('fact_opening_duel', 'opening_killer_team_canonical_name', 'varchar'),
    ('fact_opening_duel', 'opening_killer_last_place_name', 'varchar'),
    ('fact_opening_duel', 'opening_victim_steam_id', 'bigint'),
    ('fact_opening_duel', 'opening_victim_name', 'varchar'),
    ('fact_opening_duel', 'opening_victim_team_id', 'integer'),
    ('fact_opening_duel', 'opening_victim_side', 'varchar'),
    ('fact_opening_duel', 'opening_victim_clan_name', 'varchar'),
    ('fact_opening_duel', 'opening_victim_hltv_id', 'integer'),
    ('fact_opening_duel', 'opening_victim_canonical_name', 'varchar'),
    ('fact_opening_duel', 'opening_victim_identity_status', 'varchar'),
    ('fact_opening_duel', 'opening_victim_team_hltv_id', 'integer'),
    ('fact_opening_duel', 'opening_victim_team_canonical_name', 'varchar'),
    ('fact_opening_duel', 'opening_victim_last_place_name', 'varchar'),
    ('fact_opening_duel', 'opening_weapon', 'varchar'),
    ('fact_opening_duel', 'opening_weapon_class', 'varchar'),
    ('fact_opening_duel', 'opening_weapon_class_id', 'integer'),
    ('fact_opening_duel', 'opening_is_headshot', 'boolean'),
    ('fact_opening_duel', 'opening_is_wallbang', 'boolean'),
    ('fact_opening_duel', 'opening_is_knife_kill', 'boolean'),
    ('fact_opening_duel', 'opening_killer_own_buy_type', 'varchar'),
    ('fact_opening_duel', 'opening_victim_own_buy_type', 'varchar'),

    ('fact_clutch', 'match_id', 'bigint'),
    ('fact_clutch', 'map_partition', 'bigint'),
    ('fact_clutch', 'round_num', 'integer'),
    ('fact_clutch', 'match_key', 'bigint'),
    ('fact_clutch', 'match_date', 'date'),
    ('fact_clutch', 'match_datetime', 'timestamp(3) with time zone'),
    ('fact_clutch', 'map_name', 'varchar'),
    ('fact_clutch', 'event_key', 'bigint'),
    ('fact_clutch', 'event_name', 'varchar'),
    ('fact_clutch', 'team1_key', 'bigint'),
    ('fact_clutch', 'team2_key', 'bigint'),
    ('fact_clutch', 'team1_name', 'varchar'),
    ('fact_clutch', 'team2_name', 'varchar'),
    ('fact_clutch', 'team1_hltv_id', 'integer'),
    ('fact_clutch', 'team2_hltv_id', 'integer'),
    ('fact_clutch', 'player_steam_id', 'bigint'),
    ('fact_clutch', 'player_name', 'varchar'),
    ('fact_clutch', 'player_hltv_id', 'integer'),
    ('fact_clutch', 'player_canonical_name', 'varchar'),
    ('fact_clutch', 'player_identity_status', 'varchar'),
    ('fact_clutch', 'player_team_hltv_id', 'integer'),
    ('fact_clutch', 'team_canonical_name', 'varchar'),
    ('fact_clutch', 'player_team_id', 'integer'),
    ('fact_clutch', 'player_side', 'varchar'),
    ('fact_clutch', 'clutch_team_id', 'integer'),
    ('fact_clutch', 'clutch_team_side', 'varchar'),
    ('fact_clutch', 'player_clan_name', 'varchar'),
    ('fact_clutch', 'clutch_stage_number', 'bigint'),
    ('fact_clutch', 'clutch_start_tick', 'bigint'),
    ('fact_clutch', 'clutch_start_game_time', 'double'),
    ('fact_clutch', 'clutch_start_round_time_from_freeze_end', 'double'),
    ('fact_clutch', 'opponents_alive', 'bigint'),
    ('fact_clutch', 'clutch_state_label', 'varchar'),
    ('fact_clutch', 'opponent_team_id', 'integer'),
    ('fact_clutch', 'opponent_side', 'varchar'),
    ('fact_clutch', 'winner_team_id', 'integer'),
    ('fact_clutch', 'round_end_reason_name', 'varchar'),
    ('fact_clutch', 'clutch_win', 'integer'),
    ('fact_clutch', 'clutcher_player_resolved', 'integer'),
    ('fact_clutch', 'clutch_team_own_buy_type', 'varchar'),

    ('fact_pistol_followup', 'match_id', 'bigint'),
    ('fact_pistol_followup', 'map_partition', 'bigint'),
    ('fact_pistol_followup', 'pistol_round_num', 'integer'),
    ('fact_pistol_followup', 'team_id', 'integer'),
    ('fact_pistol_followup', 'player_steam_id', 'bigint'),
    ('fact_pistol_followup', 'match_date', 'date'),
    ('fact_pistol_followup', 'match_key', 'bigint'),
    ('fact_pistol_followup', 'match_datetime', 'timestamp(3) with time zone'),
    ('fact_pistol_followup', 'map_name', 'varchar'),
    ('fact_pistol_followup', 'event_key', 'bigint'),
    ('fact_pistol_followup', 'event_name', 'varchar'),
    ('fact_pistol_followup', 'team1_key', 'bigint'),
    ('fact_pistol_followup', 'team2_key', 'bigint'),
    ('fact_pistol_followup', 'team1_name', 'varchar'),
    ('fact_pistol_followup', 'team2_name', 'varchar'),
    ('fact_pistol_followup', 'team1_hltv_id', 'integer'),
    ('fact_pistol_followup', 'team2_hltv_id', 'integer'),
    ('fact_pistol_followup', 'pistol_half_number', 'integer'),
    ('fact_pistol_followup', 'pistol_side', 'varchar'),
    ('fact_pistol_followup', 'opponent_team_hltv_id', 'integer'),
    ('fact_pistol_followup', 'opponent_team_canonical_name', 'varchar'),
    ('fact_pistol_followup', 'player_hltv_id', 'integer'),
    ('fact_pistol_followup', 'player_canonical_name', 'varchar'),
    ('fact_pistol_followup', 'player_identity_status', 'varchar'),
    ('fact_pistol_followup', 'team_hltv_id', 'integer'),
    ('fact_pistol_followup', 'team_canonical_name', 'varchar'),
    ('fact_pistol_followup', 'team_identity_status', 'varchar'),
    ('fact_pistol_followup', 'pistol_player_kills', 'bigint'),
    ('fact_pistol_followup', 'pistol_player_damage', 'bigint'),
    ('fact_pistol_followup', 'player_kills_next_3_total', 'bigint'),
    ('fact_pistol_followup', 'player_damage_next_3_total', 'bigint'),
    ('fact_pistol_followup', 'player_multikill_rounds_next_3', 'bigint'),
    ('fact_pistol_followup', 'pistol_round_kills', 'bigint'),
    ('fact_pistol_followup', 'pistol_round_damage', 'bigint'),
    ('fact_pistol_followup', 'pistol_buy_type', 'varchar'),
    ('fact_pistol_followup', 'followup_rounds_available', 'bigint'),
    ('fact_pistol_followup', 'team_wins_next_3_total', 'bigint'),
    ('fact_pistol_followup', 'team_kills_next_3_total', 'bigint'),
    ('fact_pistol_followup', 'team_damage_next_3_total', 'bigint'),
    ('fact_pistol_followup', 'multikill_rounds_next_3', 'bigint'),
    ('fact_pistol_followup', 'has_full_next_3_window', 'integer'),

    ('fact_position_sample', 'match_id', 'bigint'),
    ('fact_position_sample', 'map_partition', 'bigint'),
    ('fact_position_sample', 'round_num', 'integer'),
    ('fact_position_sample', 'player_steam_id', 'bigint'),
    ('fact_position_sample', 'sample_offset_seconds', 'integer'),
    ('fact_position_sample', 'match_date', 'date'),
    ('fact_position_sample', 'player_team_id', 'integer'),
    ('fact_position_sample', 'player_side', 'varchar'),
    ('fact_position_sample', 'target_round_time_from_freeze_end', 'double'),
    ('fact_position_sample', 'sampled_tick', 'bigint'),
    ('fact_position_sample', 'sampled_game_time', 'double'),
    ('fact_position_sample', 'sampled_round_time_from_freeze_end', 'double'),
    ('fact_position_sample', 'sample_time_delta_seconds', 'double'),
    ('fact_position_sample', 'sample_selection_method', 'varchar'),
    ('fact_position_sample', 'player_last_place_name', 'varchar'),

    ('fact_trade', 'match_id', 'bigint'),
    ('fact_trade', 'map_partition', 'bigint'),
    ('fact_trade', 'round_num', 'integer'),
    ('fact_trade', 'match_key', 'bigint'),
    ('fact_trade', 'match_date', 'date'),
    ('fact_trade', 'match_datetime', 'timestamp(3) with time zone'),
    ('fact_trade', 'map_name', 'varchar'),
    ('fact_trade', 'event_key', 'bigint'),
    ('fact_trade', 'event_name', 'varchar'),
    ('fact_trade', 'team1_key', 'bigint'),
    ('fact_trade', 'team2_key', 'bigint'),
    ('fact_trade', 'team1_name', 'varchar'),
    ('fact_trade', 'team2_name', 'varchar'),
    ('fact_trade', 'team1_hltv_id', 'integer'),
    ('fact_trade', 'team2_hltv_id', 'integer'),
    ('fact_trade', 'trade_event_key', 'varchar'),
    ('fact_trade', 'death_event_key', 'varchar'),
    ('fact_trade', 'death_tick', 'bigint'),
    ('fact_trade', 'death_round_time_from_freeze_end', 'double'),
    ('fact_trade', 'traded_player_steam_id', 'bigint'),
    ('fact_trade', 'traded_player_name', 'varchar'),
    ('fact_trade', 'traded_player_team_id', 'integer'),
    ('fact_trade', 'traded_player_side', 'varchar'),
    ('fact_trade', 'traded_player_clan_name', 'varchar'),
    ('fact_trade', 'traded_player_hltv_id', 'integer'),
    ('fact_trade', 'traded_player_canonical_name', 'varchar'),
    ('fact_trade', 'traded_player_identity_status', 'varchar'),
    ('fact_trade', 'traded_player_team_hltv_id', 'integer'),
    ('fact_trade', 'traded_player_team_canonical_name', 'varchar'),
    ('fact_trade', 'original_killer_steam_id', 'bigint'),
    ('fact_trade', 'original_killer_name', 'varchar'),
    ('fact_trade', 'original_killer_team_id', 'integer'),
    ('fact_trade', 'original_killer_side', 'varchar'),
    ('fact_trade', 'original_killer_clan_name', 'varchar'),
    ('fact_trade', 'original_killer_hltv_id', 'integer'),
    ('fact_trade', 'original_killer_canonical_name', 'varchar'),
    ('fact_trade', 'original_killer_identity_status', 'varchar'),
    ('fact_trade', 'original_killer_team_hltv_id', 'integer'),
    ('fact_trade', 'original_killer_team_canonical_name', 'varchar'),
    ('fact_trade', 'trade_kill_tick', 'bigint'),
    ('fact_trade', 'trade_kill_round_time_from_freeze_end', 'double'),
    ('fact_trade', 'trade_killer_steam_id', 'bigint'),
    ('fact_trade', 'trade_killer_name', 'varchar'),
    ('fact_trade', 'trade_killer_team_id', 'integer'),
    ('fact_trade', 'trade_killer_side', 'varchar'),
    ('fact_trade', 'trade_killer_clan_name', 'varchar'),
    ('fact_trade', 'trade_killer_hltv_id', 'integer'),
    ('fact_trade', 'trade_killer_canonical_name', 'varchar'),
    ('fact_trade', 'trade_killer_identity_status', 'varchar'),
    ('fact_trade', 'trade_killer_team_hltv_id', 'integer'),
    ('fact_trade', 'trade_killer_team_canonical_name', 'varchar'),
    ('fact_trade', 'trade_weapon', 'varchar'),
    ('fact_trade', 'trade_is_headshot', 'boolean'),
    ('fact_trade', 'time_to_trade_seconds', 'double'),
    ('fact_trade', 'trade_speed_bucket', 'varchar'),
    ('fact_trade', 'trade_killer_own_buy_type', 'varchar'),
    ('fact_trade', 'original_killer_own_buy_type', 'varchar'),

    ('fact_map_outcome', 'match_id', 'bigint'),
    ('fact_map_outcome', 'map_partition', 'bigint'),
    ('fact_map_outcome', 'team_identity_key', 'varchar'),
    ('fact_map_outcome', 'match_date', 'date'),
    ('fact_map_outcome', 'match_key', 'bigint'),
    ('fact_map_outcome', 'match_datetime', 'timestamp(3) with time zone'),
    ('fact_map_outcome', 'map_name', 'varchar'),
    ('fact_map_outcome', 'event_key', 'bigint'),
    ('fact_map_outcome', 'event_name', 'varchar'),
    ('fact_map_outcome', 'team1_key', 'bigint'),
    ('fact_map_outcome', 'team2_key', 'bigint'),
    ('fact_map_outcome', 'team1_name', 'varchar'),
    ('fact_map_outcome', 'team2_name', 'varchar'),
    ('fact_map_outcome', 'team1_hltv_id', 'integer'),
    ('fact_map_outcome', 'team2_hltv_id', 'integer'),
    ('fact_map_outcome', 'team_hltv_id', 'integer'),
    ('fact_map_outcome', 'team_canonical_name', 'varchar'),
    ('fact_map_outcome', 'team_identity_status', 'varchar'),
    ('fact_map_outcome', 'team_clan_name', 'varchar'),
    ('fact_map_outcome', 'team_id', 'integer'),
    ('fact_map_outcome', 'team_name', 'varchar'),
    ('fact_map_outcome', 'team_counts', 'bigint'),
    ('fact_map_outcome', 'team_flicker_flag', 'integer'),
    ('fact_map_outcome', 'rounds_played', 'bigint'),
    ('fact_map_outcome', 'rounds_for', 'bigint'),
    ('fact_map_outcome', 'kills', 'bigint'),
    ('fact_map_outcome', 'deaths', 'bigint'),
    ('fact_map_outcome', 'trade_kills', 'bigint'),
    ('fact_map_outcome', 'damage_dealt', 'bigint'),
    ('fact_map_outcome', 'team_damage', 'bigint'),
    ('fact_map_outcome', 'plants', 'bigint'),
    ('fact_map_outcome', 'defuse_attempts', 'bigint'),
    ('fact_map_outcome', 'successful_defuses', 'bigint'),
    ('fact_map_outcome', 'opening_kills', 'bigint'),
    ('fact_map_outcome', 'rounds_won_after_opening_kill', 'bigint'),
    ('fact_map_outcome', 'eco_rounds', 'bigint'),
    ('fact_map_outcome', 'eco_round_wins', 'bigint'),
    ('fact_map_outcome', 'force_rounds', 'bigint'),
    ('fact_map_outcome', 'force_round_wins', 'bigint'),
    ('fact_map_outcome', 'full_rounds', 'bigint'),
    ('fact_map_outcome', 'full_round_wins', 'bigint'),
    ('fact_map_outcome', 'overtime_played', 'integer'),
    ('fact_map_outcome', 'first_half_rounds_for', 'bigint'),
    ('fact_map_outcome', 'first_half_rounds_played', 'bigint'),
    ('fact_map_outcome', 'second_half_rounds_for', 'bigint'),
    ('fact_map_outcome', 'second_half_rounds_played', 'bigint'),
    ('fact_map_outcome', 'pistols_played', 'bigint'),
    ('fact_map_outcome', 'pistols_won', 'bigint'),
    ('fact_map_outcome', 'opponent_team_identity_key', 'varchar'),
    ('fact_map_outcome', 'opponent_hltv_id', 'integer'),
    ('fact_map_outcome', 'opponent_name', 'varchar'),
    ('fact_map_outcome', 'rounds_against', 'bigint'),
    ('fact_map_outcome', 'round_diff', 'bigint'),
    ('fact_map_outcome', 'map_won', 'integer'),
    ('fact_map_outcome', 'won_first_half', 'integer'),
    ('fact_map_outcome', 'won_second_half', 'integer'),
    ('fact_map_outcome', 'overtime_rounds_won', 'bigint'),
    ('fact_map_outcome', 'map_decided', 'integer'),

    ('fact_match_player', 'match_id', 'bigint'),
    ('fact_match_player', 'map_partition', 'bigint'),
    ('fact_match_player', 'player_steam_id', 'bigint'),
    ('fact_match_player', 'match_date', 'date'),
    ('fact_match_player', 'match_key', 'bigint'),
    ('fact_match_player', 'match_datetime', 'timestamp(3) with time zone'),
    ('fact_match_player', 'map_name', 'varchar'),
    ('fact_match_player', 'event_key', 'bigint'),
    ('fact_match_player', 'event_name', 'varchar'),
    ('fact_match_player', 'team1_key', 'bigint'),
    ('fact_match_player', 'team2_key', 'bigint'),
    ('fact_match_player', 'team1_name', 'varchar'),
    ('fact_match_player', 'team2_name', 'varchar'),
    ('fact_match_player', 'team1_hltv_id', 'integer'),
    ('fact_match_player', 'team2_hltv_id', 'integer'),
    ('fact_match_player', 'player_hltv_id', 'integer'),
    ('fact_match_player', 'player_canonical_name', 'varchar'),
    ('fact_match_player', 'player_team_hltv_id', 'integer'),
    ('fact_match_player', 'team_canonical_name', 'varchar'),
    ('fact_match_player', 'player_identity_status', 'varchar'),
    ('fact_match_player', 'player_name', 'varchar'),
    ('fact_match_player', 'player_raw_name', 'varchar'),
    ('fact_match_player', 'player_team_id', 'integer'),
    ('fact_match_player', 'player_clan_name', 'varchar'),
    ('fact_match_player', 'team_tier', 'varchar'),
    ('fact_match_player', 'team_world_rank', 'integer'),
    ('fact_match_player', 'rounds_played', 'bigint'),
    ('fact_match_player', 'rounds_won', 'bigint'),
    ('fact_match_player', 'kills', 'bigint'),
    ('fact_match_player', 'deaths', 'bigint'),
    ('fact_match_player', 'assists', 'bigint'),
    ('fact_match_player', 'damage_dealt', 'bigint'),
    ('fact_match_player', 'damage_taken', 'bigint'),
    ('fact_match_player', 'team_damage_dealt', 'bigint'),
    ('fact_match_player', 'team_damage_taken', 'bigint'),
    ('fact_match_player', 'flashes_thrown', 'bigint'),
    ('fact_match_player', 'enemy_flashes', 'bigint'),
    ('fact_match_player', 'enemy_flash_duration_seconds', 'double'),
    ('fact_match_player', 'enemy_flash_duration_raw_seconds_sum', 'double'),
    ('fact_match_player', 'grenade_damage', 'bigint'),
    ('fact_match_player', 'flash_assists', 'bigint'),
    ('fact_match_player', 'grenades_thrown', 'bigint'),
    ('fact_match_player', 'total_utility_actions', 'bigint'),
    ('fact_match_player', 'opening_kills', 'bigint'),
    ('fact_match_player', 'opening_deaths', 'bigint'),
    ('fact_match_player', 'opening_duel_attempts', 'bigint'),
    ('fact_match_player', 'kast_rounds', 'bigint'),
    ('fact_match_player', 'survived_rounds', 'bigint'),
    ('fact_match_player', 'got_traded_rounds', 'bigint'),
    ('fact_match_player', 'rounds_2k', 'bigint'),
    ('fact_match_player', 'rounds_3k', 'bigint'),
    ('fact_match_player', 'rounds_4k', 'bigint'),
    ('fact_match_player', 'rounds_5k', 'bigint'),
    ('fact_match_player', 'kdr_ratio', 'double'),

    ('fact_match_team', 'match_id', 'bigint'),
    ('fact_match_team', 'map_partition', 'bigint'),
    ('fact_match_team', 'team_identity_key', 'varchar'),
    ('fact_match_team', 'team_side', 'varchar'),
    ('fact_match_team', 'side_stint_number', 'bigint'),
    ('fact_match_team', 'match_date', 'date'),
    ('fact_match_team', 'match_key', 'bigint'),
    ('fact_match_team', 'match_datetime', 'timestamp(3) with time zone'),
    ('fact_match_team', 'map_name', 'varchar'),
    ('fact_match_team', 'event_key', 'bigint'),
    ('fact_match_team', 'event_name', 'varchar'),
    ('fact_match_team', 'team1_key', 'bigint'),
    ('fact_match_team', 'team2_key', 'bigint'),
    ('fact_match_team', 'team1_name', 'varchar'),
    ('fact_match_team', 'team2_name', 'varchar'),
    ('fact_match_team', 'team1_hltv_id', 'integer'),
    ('fact_match_team', 'team2_hltv_id', 'integer'),
    ('fact_match_team', 'team_hltv_id', 'integer'),
    ('fact_match_team', 'team_canonical_name', 'varchar'),
    ('fact_match_team', 'team_identity_status', 'varchar'),
    ('fact_match_team', 'team_clan_name', 'varchar'),
    ('fact_match_team', 'team_id', 'integer'),
    ('fact_match_team', 'team_tier', 'varchar'),
    ('fact_match_team', 'team_world_rank', 'integer'),
    ('fact_match_team', 'start_round_num', 'integer'),
    ('fact_match_team', 'end_round_num', 'integer'),
    ('fact_match_team', 'rounds_played', 'bigint'),
    ('fact_match_team', 'rounds_won', 'bigint'),
    ('fact_match_team', 'rounds_lost', 'bigint'),
    ('fact_match_team', 'kills', 'bigint'),
    ('fact_match_team', 'deaths', 'bigint'),
    ('fact_match_team', 'trade_kills', 'bigint'),
    ('fact_match_team', 'traded_deaths', 'bigint'),
    ('fact_match_team', 'damage_dealt', 'bigint'),
    ('fact_match_team', 'team_damage', 'bigint'),
    ('fact_match_team', 'opening_kills', 'bigint'),
    ('fact_match_team', 'opening_kills_from_events', 'bigint'),
    ('fact_match_team', 'rounds_won_after_opening_kill', 'bigint'),
    ('fact_match_team', 'eco_rounds', 'bigint'),
    ('fact_match_team', 'eco_round_wins', 'bigint'),
    ('fact_match_team', 'force_rounds', 'bigint'),
    ('fact_match_team', 'force_round_wins', 'bigint'),
    ('fact_match_team', 'full_rounds', 'bigint'),
    ('fact_match_team', 'full_round_wins', 'bigint'),
    ('fact_match_team', 'multikill_players', 'bigint'),
    ('fact_match_team', 'plants_attempted', 'bigint'),
    ('fact_match_team', 'plants', 'bigint'),
    ('fact_match_team', 'defuse_attempts', 'bigint'),
    ('fact_match_team', 'successful_defuses', 'bigint'),

    ('fact_economy_round', 'match_id', 'bigint'),
    ('fact_economy_round', 'map_partition', 'bigint'),
    ('fact_economy_round', 'round_num', 'integer'),
    ('fact_economy_round', 'team_id', 'integer'),
    ('fact_economy_round', 'match_date', 'date'),
    ('fact_economy_round', 'match_key', 'bigint'),
    ('fact_economy_round', 'match_datetime', 'timestamp(3) with time zone'),
    ('fact_economy_round', 'map_name', 'varchar'),
    ('fact_economy_round', 'event_key', 'bigint'),
    ('fact_economy_round', 'event_name', 'varchar'),
    ('fact_economy_round', 'team1_key', 'bigint'),
    ('fact_economy_round', 'team2_key', 'bigint'),
    ('fact_economy_round', 'team1_name', 'varchar'),
    ('fact_economy_round', 'team2_name', 'varchar'),
    ('fact_economy_round', 'team1_hltv_id', 'integer'),
    ('fact_economy_round', 'team2_hltv_id', 'integer'),
    ('fact_economy_round', 'team', 'varchar'),
    ('fact_economy_round', 'team_clan_name', 'varchar'),
    ('fact_economy_round', 'team_hltv_id', 'integer'),
    ('fact_economy_round', 'team_canonical_name', 'varchar'),
    ('fact_economy_round', 'team_identity_status', 'varchar'),
    ('fact_economy_round', 'event_state_capture_status', 'varchar'),
    ('fact_economy_round', 'start_state_source', 'varchar'),
    ('fact_economy_round', 'start_state_event_id', 'varchar'),
    ('fact_economy_round', 'start_state_tick', 'bigint'),
    ('fact_economy_round', 'start_state_tick_delta', 'bigint'),
    ('fact_economy_round', 'end_state_source', 'varchar'),
    ('fact_economy_round', 'end_state_event_id', 'varchar'),
    ('fact_economy_round', 'end_state_tick', 'bigint'),
    ('fact_economy_round', 'end_state_tick_delta', 'bigint'),
    ('fact_economy_round', 'freeze_start_tick', 'bigint'),
    ('fact_economy_round', 'approximated_freeze_start_team_state_tick', 'bigint'),
    ('fact_economy_round', 'approximated_freeze_end_team_state_tick', 'bigint'),
    ('fact_economy_round', 'freeze_start_money', 'integer'),
    ('fact_economy_round', 'freeze_start_equipment_value', 'integer'),
    ('fact_economy_round', 'freeze_end_money', 'integer'),
    ('fact_economy_round', 'freeze_end_equipment_value', 'integer'),
    ('fact_economy_round', 'freeze_spend', 'bigint'),
    ('fact_economy_round', 'buy_type', 'varchar'),
    ('fact_economy_round', 'opponent_buy_type', 'varchar'),
    ('fact_economy_round', 'round_won', 'integer'),

    ('dim_team_identity', 'match_id', 'bigint'),
    ('dim_team_identity', 'map_partition', 'bigint'),
    ('dim_team_identity', 'team_identity_key', 'varchar'),
    ('dim_team_identity', 'match_date', 'date'),
    ('dim_team_identity', 'match_key', 'bigint'),
    ('dim_team_identity', 'match_datetime', 'timestamp(3) with time zone'),
    ('dim_team_identity', 'map_name', 'varchar'),
    ('dim_team_identity', 'event_key', 'bigint'),
    ('dim_team_identity', 'event_name', 'varchar'),
    ('dim_team_identity', 'team1_key', 'bigint'),
    ('dim_team_identity', 'team2_key', 'bigint'),
    ('dim_team_identity', 'team1_name', 'varchar'),
    ('dim_team_identity', 'team2_name', 'varchar'),
    ('dim_team_identity', 'team1_hltv_id', 'integer'),
    ('dim_team_identity', 'team2_hltv_id', 'integer'),
    ('dim_team_identity', 'team_hltv_id', 'integer'),
    ('dim_team_identity', 'team_canonical_name', 'varchar'),
    ('dim_team_identity', 'team_identity_status', 'varchar'),
    ('dim_team_identity', 'team_clan_name', 'varchar'),
    ('dim_team_identity', 'team_id', 'integer'),

    ('dim_player_identity', 'match_id', 'bigint'),
    ('dim_player_identity', 'map_partition', 'bigint'),
    ('dim_player_identity', 'player_steam_id', 'bigint'),
    ('dim_player_identity', 'match_date', 'date'),
    ('dim_player_identity', 'match_key', 'bigint'),
    ('dim_player_identity', 'map_name', 'varchar'),
    ('dim_player_identity', 'event_key', 'bigint'),
    ('dim_player_identity', 'event_name', 'varchar'),
    ('dim_player_identity', 'player_identity_key', 'varchar'),
    ('dim_player_identity', 'player_hltv_id', 'integer'),
    ('dim_player_identity', 'player_canonical_name', 'varchar'),
    ('dim_player_identity', 'identity_status', 'varchar'),
    ('dim_player_identity', 'player_team_hltv_id', 'integer'),
    ('dim_player_identity', 'team_canonical_name', 'varchar'),
    ('dim_player_identity', 'player_raw_name', 'varchar'),
    ('dim_player_identity', 'player_clan_name', 'varchar')
  ) AS expected(view_name, column_name, expected_data_type)
),
actual_columns AS (
  SELECT
    LOWER(table_name) AS view_name,
    LOWER(column_name) AS column_name,
    UPPER(data_type) AS actual_data_type
  FROM main.information_schema.columns
  WHERE LOWER(table_schema) = 'gold_v2'
),
missing_expected AS (
  SELECT
    e.view_name,
    e.column_name,
    e.expected_data_type,
    CAST(NULL AS varchar) AS actual_data_type,
    'missing_expected_column' AS drift_type
  FROM expected_columns e
  LEFT JOIN actual_columns a
    ON LOWER(e.view_name) = a.view_name
   AND LOWER(e.column_name) = a.column_name
  WHERE a.column_name IS NULL
),
unexpected_actual AS (
  SELECT
    a.view_name,
    a.column_name,
    CAST(NULL AS varchar) AS expected_data_type,
    a.actual_data_type,
    'unexpected_column' AS drift_type
  FROM actual_columns a
  LEFT JOIN expected_columns e
    ON a.view_name = LOWER(e.view_name)
   AND a.column_name = LOWER(e.column_name)
  WHERE e.column_name IS NULL
    AND a.view_name IN (SELECT DISTINCT LOWER(view_name) FROM expected_columns)
),
type_mismatch AS (
  SELECT
    LOWER(e.view_name) AS view_name,
    LOWER(e.column_name) AS column_name,
    UPPER(e.expected_data_type) AS expected_data_type,
    a.actual_data_type,
    'data_type_mismatch' AS drift_type
  FROM expected_columns e
  INNER JOIN actual_columns a
    ON LOWER(e.view_name) = a.view_name
   AND LOWER(e.column_name) = a.column_name
  WHERE UPPER(e.expected_data_type) <> UPPER(a.actual_data_type)
)
SELECT * FROM missing_expected
UNION ALL
SELECT * FROM unexpected_actual
UNION ALL
SELECT * FROM type_mismatch;

CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_rejected_map_leakage AS
WITH rejected_maps AS (
  SELECT DISTINCT
    CAST(match_id AS varchar) AS match_id,
    CAST(map_partition AS INT) AS map_partition
  FROM main.logs.gold_rejected_maps
  -- Held matches (a player without an HLTV identity) are published: not a leak.
  WHERE rejection_reason IS DISTINCT FROM 'unresolved_player'
),
analytical_view_maps AS (
  SELECT 'fact_opening_duel' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_opening_duel
  UNION ALL
  SELECT 'fact_clutch' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_clutch
  UNION ALL
  SELECT 'fact_pistol_followup' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_pistol_followup
  UNION ALL
  SELECT 'fact_position_sample' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_position_sample
  UNION ALL
  SELECT 'fact_trade' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_trade
  UNION ALL
  SELECT 'fact_map_outcome' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_map_outcome
  UNION ALL
  SELECT 'fact_match_player' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_match_player
  UNION ALL
  SELECT 'fact_match_team' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_match_team
  UNION ALL
  SELECT 'fact_economy_round' AS view_name, match_id, map_partition
  FROM main.gold_v2.fact_economy_round
  UNION ALL
  SELECT 'dim_team_identity' AS view_name, match_id, map_partition
  FROM main.gold_v2.dim_team_identity
  UNION ALL
  SELECT 'dim_player_identity' AS view_name, match_id, map_partition
  FROM main.gold_v2.dim_player_identity
)
SELECT
  avm.view_name,
  avm.match_id,
  avm.map_partition,
  COUNT(*) AS leaked_row_count
FROM analytical_view_maps avm
INNER JOIN rejected_maps rm
  ON avm.match_id = rm.match_id
 AND avm.map_partition = rm.map_partition
GROUP BY avm.view_name, avm.match_id, avm.map_partition;

CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_position_sample_quality AS
WITH blank_last_place AS (
  SELECT
    'blank_player_last_place_name' AS issue_type,
    CAST(match_id AS varchar) AS match_id,
    CAST(map_partition AS INT) AS map_partition,
    CAST(round_num AS INT) AS round_num,
    CAST(player_steam_id AS varchar) AS player_steam_id,
    CAST(sample_offset_seconds AS INT) AS sample_offset_seconds,
    COUNT(*) AS issue_count
  FROM main.gold_v2.fact_position_sample
  WHERE TRIM(COALESCE(player_last_place_name, '')) = ''
  GROUP BY
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    sample_offset_seconds
),
duplicate_grain AS (
  SELECT
    'duplicate_position_sample_grain' AS issue_type,
    CAST(match_id AS varchar) AS match_id,
    CAST(map_partition AS INT) AS map_partition,
    CAST(round_num AS INT) AS round_num,
    CAST(player_steam_id AS varchar) AS player_steam_id,
    CAST(sample_offset_seconds AS INT) AS sample_offset_seconds,
    COUNT(*) - 1 AS issue_count
  FROM main.gold_v2.fact_position_sample
  GROUP BY
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    sample_offset_seconds
  HAVING COUNT(*) > 1
),
invalid_offsets AS (
  SELECT
    'invalid_position_sample_offset' AS issue_type,
    CAST(match_id AS varchar) AS match_id,
    CAST(map_partition AS INT) AS map_partition,
    CAST(round_num AS INT) AS round_num,
    CAST(player_steam_id AS varchar) AS player_steam_id,
    CAST(sample_offset_seconds AS INT) AS sample_offset_seconds,
    COUNT(*) AS issue_count
  FROM main.gold_v2.fact_position_sample
  WHERE sample_offset_seconds NOT IN (10, 25, 40)
  GROUP BY
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    sample_offset_seconds
)
SELECT * FROM blank_last_place
UNION ALL
SELECT * FROM duplicate_grain
UNION ALL
SELECT * FROM invalid_offsets;

CREATE OR REPLACE VIEW main.gold_powerbi.v_identity_coverage_report AS
WITH player_status AS (
  SELECT
    COUNT(*) AS total_player_map_records,
    COUNT(DISTINCT CAST(match_id AS varchar) || ':' || CAST(map_partition AS varchar)) AS maps_with_player_records,
    COUNT(CASE WHEN identity_status = 'mapped' THEN 1 END) AS mapped_count,
    COUNT(CASE WHEN identity_status = 'unmapped' THEN 1 END) AS unmapped_count,
    COUNT(CASE WHEN identity_status = 'ambiguous-name' THEN 1 END) AS ambiguous_name_count,
    COUNT(CASE WHEN identity_status = 'needs_review' THEN 1 END) AS needs_review_count,
    COUNT(DISTINCT CASE WHEN identity_status = 'mapped'
      THEN CAST(match_id AS varchar) || ':' || CAST(map_partition AS varchar) END) AS maps_with_mapped_players,
    COUNT(DISTINCT CASE WHEN identity_status = 'unmapped'
      THEN CAST(match_id AS varchar) || ':' || CAST(map_partition AS varchar) END) AS maps_with_unmapped_players
  FROM main.gold_v2.dim_player_identity
),
team_status AS (
  SELECT
    COUNT(*) AS total_team_map_records,
    COUNT(DISTINCT CAST(match_id AS varchar) || ':' || CAST(map_partition AS varchar)) AS maps_with_team_records,
    COUNT(CASE WHEN team_identity_status = 'resolved' THEN 1 END) AS resolved_count,
    COUNT(CASE WHEN team_identity_status = 'unresolved' THEN 1 END) AS unresolved_count,
    COUNT(DISTINCT CASE WHEN team_identity_status = 'resolved'
      THEN CAST(match_id AS varchar) || ':' || CAST(map_partition AS varchar) END) AS maps_with_resolved_teams
  FROM main.gold_v2.dim_team_identity
),
player_team_null AS (
  SELECT
    COUNT(*) AS total_player_identity_records,
    COUNT(CASE WHEN player_team_hltv_id IS NULL THEN 1 END) AS null_player_team_hltv_id_count
  FROM main.gold_v2.dim_player_identity
),
report_rows AS (
  SELECT 'player' AS entity_type, 'total_player_map_records' AS metric,
         CAST(total_player_map_records AS double) AS value
  FROM player_status
  UNION ALL
  SELECT 'player', 'maps_with_player_records',
         CAST(maps_with_player_records AS double)
  FROM player_status
  UNION ALL
  SELECT 'player', 'mapped_count',
         CAST(mapped_count AS double)
  FROM player_status
  UNION ALL
  SELECT 'player', 'mapped_share',
         CAST(mapped_count AS double) / NULLIF(CAST(total_player_map_records AS double), 0)
  FROM player_status
  UNION ALL
  SELECT 'player', 'unmapped_count',
         CAST(unmapped_count AS double)
  FROM player_status
  UNION ALL
  SELECT 'player', 'unmapped_share',
         CAST(unmapped_count AS double) / NULLIF(CAST(total_player_map_records AS double), 0)
  FROM player_status
  UNION ALL
  SELECT 'player', 'ambiguous_name_count',
         CAST(ambiguous_name_count AS double)
  FROM player_status
  UNION ALL
  SELECT 'player', 'ambiguous_name_share',
         CAST(ambiguous_name_count AS double) / NULLIF(CAST(total_player_map_records AS double), 0)
  FROM player_status
  UNION ALL
  SELECT 'player', 'needs_review_count',
         CAST(needs_review_count AS double)
  FROM player_status
  UNION ALL
  SELECT 'player', 'needs_review_share',
         CAST(needs_review_count AS double) / NULLIF(CAST(total_player_map_records AS double), 0)
  FROM player_status
  UNION ALL
  SELECT 'player', 'maps_with_mapped_players',
         CAST(maps_with_mapped_players AS double)
  FROM player_status
  UNION ALL
  SELECT 'player', 'maps_with_unmapped_players',
         CAST(maps_with_unmapped_players AS double)
  FROM player_status
  UNION ALL
  SELECT 'team', 'total_team_map_records',
         CAST(total_team_map_records AS double)
  FROM team_status
  UNION ALL
  SELECT 'team', 'maps_with_team_records',
         CAST(maps_with_team_records AS double)
  FROM team_status
  UNION ALL
  SELECT 'team', 'resolved_count',
         CAST(resolved_count AS double)
  FROM team_status
  UNION ALL
  SELECT 'team', 'resolved_share',
         CAST(resolved_count AS double) / NULLIF(CAST(total_team_map_records AS double), 0)
  FROM team_status
  UNION ALL
  SELECT 'team', 'unresolved_count',
         CAST(unresolved_count AS double)
  FROM team_status
  UNION ALL
  SELECT 'team', 'unresolved_share',
         CAST(unresolved_count AS double) / NULLIF(CAST(total_team_map_records AS double), 0)
  FROM team_status
  UNION ALL
  SELECT 'team', 'maps_with_resolved_teams',
         CAST(maps_with_resolved_teams AS double)
  FROM team_status
  UNION ALL
  SELECT 'player_team_hltv_id', 'null_share',
         CAST(null_player_team_hltv_id_count AS double)
           / NULLIF(CAST(total_player_identity_records AS double), 0)
  FROM player_team_null
)
SELECT entity_type, metric, value FROM report_rows;

CREATE OR REPLACE VIEW main.gold_powerbi.v_semantic_contract_validation_summary AS
WITH expected_issue_types AS (
  SELECT 'missing_expected_column' AS drift_type
  UNION ALL
  SELECT 'unexpected_column' AS drift_type
  UNION ALL
  SELECT 'data_type_mismatch' AS drift_type
  UNION ALL
  SELECT 'rejected_map_leakage' AS drift_type
  UNION ALL
  SELECT 'blank_player_last_place_name' AS drift_type
  UNION ALL
  SELECT 'duplicate_position_sample_grain' AS drift_type
  UNION ALL
  SELECT 'invalid_position_sample_offset' AS drift_type
),
schema_issue_counts AS (
  SELECT
    expected_issue_types.drift_type,
    COUNT(drift.drift_type) AS issue_count
  FROM expected_issue_types
  LEFT JOIN main.gold_powerbi.v_semantic_contract_column_drift drift
    ON expected_issue_types.drift_type = drift.drift_type
  WHERE expected_issue_types.drift_type IN (
    'missing_expected_column',
    'unexpected_column',
    'data_type_mismatch'
  )
  GROUP BY expected_issue_types.drift_type
),
rejected_map_issue_counts AS (
  SELECT
    'rejected_map_leakage' AS drift_type,
    COUNT(*) AS issue_count
  FROM main.gold_powerbi.v_semantic_rejected_map_leakage
),
position_sample_issue_counts AS (
  SELECT
    expected_issue_types.drift_type,
    COALESCE(SUM(quality.issue_count), 0) AS issue_count
  FROM expected_issue_types
  LEFT JOIN main.gold_powerbi.v_semantic_position_sample_quality quality
    ON expected_issue_types.drift_type = quality.issue_type
  WHERE expected_issue_types.drift_type IN (
    'blank_player_last_place_name',
    'duplicate_position_sample_grain',
    'invalid_position_sample_offset'
  )
  GROUP BY expected_issue_types.drift_type
)
SELECT
  drift_type,
  issue_count,
  CASE WHEN issue_count = 0 THEN 'pass' ELSE 'fail' END AS status
FROM schema_issue_counts
UNION ALL
SELECT
  drift_type,
  issue_count,
  CASE WHEN issue_count = 0 THEN 'pass' ELSE 'fail' END AS status
FROM rejected_map_issue_counts
UNION ALL
SELECT
  drift_type,
  issue_count,
  CASE WHEN issue_count = 0 THEN 'pass' ELSE 'fail' END AS status
FROM position_sample_issue_counts
ORDER BY drift_type;
