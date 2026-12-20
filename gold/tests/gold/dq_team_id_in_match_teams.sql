{{ config(tags=['gold', 'gold_v2', 'dq'], severity='error') }}

-- Two failures. 'team_outside_match': a round team id that is not one of the match's two teams.
-- 'no_match_team_on_map': no round team of the map carries one of the two, which is how a demo of another
-- match shows when its ids stay NULL or resolve to foreign teams.

WITH round_teams AS (
    SELECT DISTINCT
        team.match_id,
        team.map_partition,
        team.round_num,
        team.team_id,
        team.team_hltv_id,
        rounds.team1_hltv_id,
        rounds.team2_hltv_id
    FROM {{ ref('fact_team_round') }} AS team
    INNER JOIN {{ ref('int_round_base') }} AS rounds
        ON team.match_id = rounds.match_id
       AND team.map_partition = rounds.map_partition
       AND team.round_num = rounds.round_num
)

SELECT
    match_id,
    map_partition,
    round_num,
    team_id,
    team_hltv_id,
    team1_hltv_id,
    team2_hltv_id,
    'team_outside_match' AS failure
FROM round_teams
WHERE team_hltv_id IS NOT NULL
  AND team1_hltv_id IS NOT NULL
  AND team2_hltv_id IS NOT NULL
  AND team_hltv_id NOT IN (team1_hltv_id, team2_hltv_id)

UNION ALL

SELECT
    match_id,
    map_partition,
    NULL AS round_num,
    NULL AS team_id,
    NULL AS team_hltv_id,
    MIN(team1_hltv_id) AS team1_hltv_id,
    MIN(team2_hltv_id) AS team2_hltv_id,
    'no_match_team_on_map' AS failure
FROM round_teams
GROUP BY match_id, map_partition
HAVING COUNT(
    CASE WHEN team_hltv_id IN (team1_hltv_id, team2_hltv_id) THEN 1 END
) = 0
