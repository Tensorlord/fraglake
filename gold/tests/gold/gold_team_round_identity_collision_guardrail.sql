{{ config(severity='warn') }}

WITH scoped_rounds AS (
    SELECT
        grs.match_id,
        grs.map_partition,
        grs.round_num,
        COALESCE(
            CONCAT('hltv:', CAST(grs.team_hltv_id AS varchar)),
            NULLIF(TRIM(grs.team_clan_name), '')
        ) AS team_identity_key,
        grs.team_id,
        grs.team_side,
        grs.team_clan_name,
        grs.team_identity_status
    FROM {{ ref('gold_team_round_stats') }} AS grs
    WHERE {{ gold_scope_predicate_optional('grs') }}
),
collision_groups AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        team_identity_key,
        COUNT(DISTINCT team_id) AS distinct_team_slots,
        array_to_string(list_sort(list_distinct(list(CAST(team_id AS varchar)))), ', ') AS team_slots,
        array_to_string(list_sort(list_distinct(list(CAST(team_side AS varchar)))), ', ') AS team_sides,
        array_to_string(list_sort(list_distinct(list(CAST(team_clan_name AS varchar)))), ', ') AS team_names,
        array_to_string(list_sort(list_distinct(list(CAST(team_identity_status AS varchar)))), ', ') AS identity_statuses
    FROM scoped_rounds
    WHERE team_identity_key IS NOT NULL
    GROUP BY
        match_id,
        map_partition,
        round_num,
        team_identity_key
    HAVING COUNT(DISTINCT team_id) > 1
)

SELECT
    match_id,
    map_partition,
    round_num,
    team_identity_key,
    distinct_team_slots,
    team_slots,
    team_sides,
    team_names,
    identity_statuses
FROM collision_groups
