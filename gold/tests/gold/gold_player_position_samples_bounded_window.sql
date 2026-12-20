SELECT
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    sample_offset_seconds,
    sample_time_delta_seconds
FROM {{ ref('gold_player_position_samples') }}
WHERE sample_time_delta_seconds < -2.0
    OR sample_time_delta_seconds > 2.0
