WITH match_metadata_scoped AS (
    SELECT
        mm.match_id,
        mm.map_partition,
        MAX(mm.match_key) AS match_key,
        MAX(mm.match_date_key) AS match_date_key,
        MAX(mm.match_date) AS match_date,
        MAX(mm.match_datetime) AS match_datetime,
        MAX(mm.map_name) AS map_name,
        MAX(mm.event_key) AS event_key,
        MAX(mm.event_name) AS event_name,
        MAX(mm.team1_key) AS team1_key,
        MAX(mm.team2_key) AS team2_key,
        MAX(mm.team1_name) AS team1_name,
        MAX(mm.team2_name) AS team2_name,
        MAX(mm.team1_hltv_id) AS team1_hltv_id,
        MAX(mm.team2_hltv_id) AS team2_hltv_id
    FROM {{ source('silver', 'match_metadata') }} AS mm
    WHERE {{ gold_scope_predicate('mm') }}
    GROUP BY
        mm.match_id,
        mm.map_partition
)

SELECT
    match_id,
    map_partition,
    match_key,
    match_date_key,
    match_date,
    match_datetime,
    map_name,
    event_key,
    event_name,
    team1_key,
    team2_key,
    team1_name,
    team2_name,
    team1_hltv_id,
    team2_hltv_id
FROM match_metadata_scoped
