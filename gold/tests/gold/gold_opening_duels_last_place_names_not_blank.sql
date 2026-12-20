SELECT
    match_id,
    map_partition,
    round_num,
    kill_event_key,
    opening_killer_last_place_name,
    opening_victim_last_place_name
FROM {{ ref('gold_opening_duels') }}
WHERE TRIM(COALESCE(opening_killer_last_place_name, '')) = ''
    OR TRIM(COALESCE(opening_victim_last_place_name, '')) = ''
