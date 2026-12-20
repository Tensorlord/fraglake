WITH round_events_scoped AS (
    SELECT
        r.match_id,
        r.map_partition,
        r.round_num,
        r.start_tick,
        r.end_tick,
        r.round_end_reason,
        r.round_end_reason_name,
        r.round_duration_seconds,
        r.ct_score,
        r.t_score,
        r.ct_clan_name,
        r.t_clan_name,
        r.winner_team_id,
        r.winner_team,
        r.winner_clan_name,
        r.objective
    FROM {{ source('silver', 'round_events') }} AS r
    WHERE {{ gold_scope_predicate('r') }}
      AND NOT EXISTS (
          SELECT 1
          FROM {{ ref('gold_rejected_maps_keys') }} AS excluded
          WHERE excluded.match_id = r.match_id
            AND excluded.map_partition = r.map_partition
      )
),
match_metadata AS (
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
    FROM {{ ref('stg_silver_match_metadata') }}
)

SELECT
    r.match_id,
    r.map_partition,
    r.round_num,
    r.start_tick,
    r.end_tick,
    r.round_end_reason,
    r.round_end_reason_name,
    r.round_duration_seconds,
    r.ct_score,
    r.t_score,
    r.ct_clan_name,
    r.t_clan_name,
    r.winner_team_id,
    r.winner_team,
    r.winner_clan_name,
    r.objective,
    mm.match_key,
    mm.match_date_key,
    mm.match_date,
    mm.match_datetime,
    mm.map_name,
    mm.event_key,
    mm.event_name,
    mm.team1_key,
    mm.team2_key,
    mm.team1_name,
    mm.team2_name,
    mm.team1_hltv_id,
    mm.team2_hltv_id
FROM round_events_scoped AS r
INNER JOIN match_metadata AS mm
    ON r.match_id = mm.match_id
    AND r.map_partition = mm.map_partition
