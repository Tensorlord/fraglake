-- Validates gold_objective_events.successful_plants == count of 'plant' bomb-plant
-- events per round. Reads the FULL silver SOURCE (not the windowed gold_stage
-- staging tables) so it is correct over full history AND in partial builds:
-- the windowed stg_silver_* tables retain only the last built
-- window, which previously made this test false-fail for every other round.
WITH plants AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        COUNT(*) AS expected_successful_plants
    FROM {{ source('silver', 'bomb_plant_events') }}
    WHERE LOWER(COALESCE(event_type, '')) = 'plant'
    GROUP BY match_id, map_partition, round_num
)

SELECT
    g.match_id,
    g.map_partition,
    g.round_num,
    g.successful_plants,
    COALESCE(p.expected_successful_plants, 0) AS expected_successful_plants
FROM {{ ref('gold_objective_events') }} AS g
LEFT JOIN plants AS p
    ON g.match_id = p.match_id
    AND g.map_partition = p.map_partition
    AND g.round_num = p.round_num
WHERE g.successful_plants <> COALESCE(p.expected_successful_plants, 0)
