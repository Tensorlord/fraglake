SELECT
    match_id,
    map_partition,
    round_num,
    plant_attempts,
    successful_plants
FROM {{ ref('gold_objective_events') }}
WHERE successful_plants > plant_attempts
