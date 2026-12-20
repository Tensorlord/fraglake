{{ config(tags=['gold', 'gold_v2', 'dq'], severity='error') }}

-- A team-round team_hltv_id never contradicts a strict majority of the round's
-- player identities. Window-scoped on both marts, as the freeze_spend
-- tests: the gold_v2 driver always passes the window, so rows of other weeks are
-- not rechecked.
WITH identity_counts AS (
    SELECT
        match_id, map_partition, round_num, player_team_id AS team_id,
        player_team_hltv_id AS team_hltv_id,
        COUNT(*) AS teammate_count
    FROM {{ ref('fact_player_round') }} AS player
    WHERE {{ gold_scope_predicate_optional('player') }}
      AND player_team_id IS NOT NULL
      AND player_team_hltv_id IS NOT NULL
    GROUP BY match_id, map_partition, round_num, player_team_id, player_team_hltv_id
), ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY match_id, map_partition, round_num, team_id
            ORDER BY teammate_count DESC, team_hltv_id
        ) AS identity_rank,
        LEAD(teammate_count, 1, 0) OVER (
            PARTITION BY match_id, map_partition, round_num, team_id
            ORDER BY teammate_count DESC, team_hltv_id
        ) AS runner_up_count
    FROM identity_counts
), strict_majority AS (
    SELECT match_id, map_partition, round_num, team_id, team_hltv_id
    FROM ranked
    WHERE identity_rank = 1 AND teammate_count > runner_up_count
)
SELECT
    team.match_id, team.map_partition, team.round_num, team.team_id,
    team.team_hltv_id AS round_team_hltv_id,
    majority.team_hltv_id AS teammate_majority_hltv_id
FROM {{ ref('fact_team_round') }} AS team
INNER JOIN strict_majority AS majority
    ON team.match_id = majority.match_id
    AND team.map_partition = majority.map_partition
    AND team.round_num = majority.round_num
    AND team.team_id = majority.team_id
WHERE {{ gold_scope_predicate_optional('team') }}
  AND team.team_hltv_id IS NOT NULL
  AND team.team_hltv_id <> majority.team_hltv_id
