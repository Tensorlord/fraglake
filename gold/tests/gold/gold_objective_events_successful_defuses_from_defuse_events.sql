-- Validates gold_objective_events.successful_defuses == count of 'defuse' bomb-defuse
-- events per round. Reads the FULL silver SOURCE (not the windowed gold_stage
-- staging tables) so it is correct over full history AND in partial builds.
WITH defuses AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        COUNT(*) AS expected_successful_defuses
    FROM {{ source('silver', 'bomb_defuses') }}
    WHERE LOWER(COALESCE(event_type, '')) = 'defuse'
    GROUP BY match_id, map_partition, round_num
)

SELECT
    g.match_id,
    g.map_partition,
    g.round_num,
    g.successful_defuses,
    COALESCE(d.expected_successful_defuses, 0) AS expected_successful_defuses
FROM {{ ref('gold_objective_events') }} AS g
LEFT JOIN defuses AS d
    ON g.match_id = d.match_id
    AND g.map_partition = d.map_partition
    AND g.round_num = d.round_num
WHERE g.successful_defuses <> COALESCE(d.expected_successful_defuses, 0)
