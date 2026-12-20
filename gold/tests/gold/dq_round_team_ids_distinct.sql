{{ config(tags=['gold', 'gold_v2', 'dq'], severity='error') }}

SELECT
    match_id, map_partition, round_num,
    MIN(team_hltv_id) AS shared_team_hltv_id,
    COUNT(DISTINCT team_id) AS team_slots
FROM {{ ref('fact_team_round') }}
WHERE team_hltv_id IS NOT NULL
GROUP BY match_id, map_partition, round_num
HAVING COUNT(DISTINCT team_id) = 2
   AND COUNT(DISTINCT team_hltv_id) = 1
