SELECT
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    sample_offset_seconds,
    COUNT(*) AS duplicate_count
FROM {{ ref('gold_player_position_samples') }}
GROUP BY
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    sample_offset_seconds
HAVING COUNT(*) > 1
