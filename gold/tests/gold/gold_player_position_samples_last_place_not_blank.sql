SELECT
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    sample_offset_seconds,
    player_last_place_name
FROM {{ ref('gold_player_position_samples') }}
WHERE TRIM(COALESCE(player_last_place_name, '')) = ''
