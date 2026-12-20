SELECT
    match_id,
    map_partition,
    round_num,
    defuse_attempts,
    successful_defuses
FROM {{ ref('gold_objective_events') }}
WHERE successful_defuses > defuse_attempts
