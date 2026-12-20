{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_economy_round.
  team_round_keys was referenced 5 times inside gold_economy_round
  (captured_start_candidates, captured_start_state, unavailable_team_rounds,
  captured_end_candidates, captured_end_state). It is the single heaviest multiplier:
  each inline re-built the full freeze_boundaries -> round_capture_status ->
  team_round_identity_candidates -> ROW_NUMBER dedup chain (which itself fans out over
  team_event_states and team_states). Extracting it to a 'table' computes that chain
  once and turns all 5 references into 1-stage scans.
  Carries match_date (from the windowed base_rounds intermediate) for window scope.
  Upstream scoped inputs (gold_economy_round_team_event_states_scoped /
  _team_states_scoped) are already gold_scope_predicate-windowed tables.
#}

WITH base_rounds AS (
    SELECT *
    FROM {{ ref('gold_economy_round_base_rounds') }}
),
run_scope_maps AS (
    SELECT DISTINCT
        match_id,
        map_partition
    FROM base_rounds
),
event_state_availability_scoped AS (
    SELECT esa.*
    FROM {{ ref('stg_silver_event_state_availability') }} AS esa
    INNER JOIN run_scope_maps AS rm
        ON esa.match_id = rm.match_id
        AND esa.map_partition = rm.map_partition
),
freeze_events_scoped AS (
    SELECT fe.*
    FROM {{ ref('stg_silver_freeze_events') }} AS fe
    INNER JOIN base_rounds AS rs
        ON fe.match_id = rs.match_id
        AND fe.map_partition = rs.map_partition
        AND fe.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('fe') }}
),
freeze_markers AS (
    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        MIN(CASE WHEN fe.old_is_freezetime = false AND fe.new_is_freezetime = true THEN fe.tick END) AS freeze_start_tick_marker,
        MIN(CASE WHEN fe.old_is_freezetime = true AND fe.new_is_freezetime = false THEN fe.tick END) AS freeze_end_tick_marker
    FROM freeze_events_scoped AS fe
    GROUP BY
        fe.match_id,
        fe.map_partition,
        fe.round_num
),
freeze_boundaries AS (
    SELECT
        br.match_id,
        br.map_partition,
        br.round_num,
        br.start_tick AS round_start_tick,
        br.match_key,
        br.match_date,
        br.match_datetime,
        br.map_name,
        br.event_key,
        br.event_name,
        br.team1_key,
        br.team2_key,
        br.team1_name,
        br.team2_name,
        br.team1_hltv_id,
        br.team2_hltv_id,
        COALESCE(fm.freeze_start_tick_marker, br.start_tick) AS freeze_start_tick,
        COALESCE(fm.freeze_end_tick_marker, br.start_tick) AS freeze_end_tick
    FROM base_rounds AS br
    LEFT JOIN freeze_markers AS fm
        ON br.match_id = fm.match_id
        AND br.map_partition = fm.map_partition
        AND br.round_num = fm.round_num
),
round_capture_status AS (
    SELECT
        br.match_id,
        br.map_partition,
        br.round_num,
        COALESCE(esa.event_state_capture_status, 'unavailable') AS event_state_capture_status,
        COALESCE(esa.has_team_event_states, false) AS has_team_event_states
    FROM base_rounds AS br
    LEFT JOIN event_state_availability_scoped AS esa
        ON br.match_id = esa.match_id
        AND br.map_partition = esa.map_partition
),
team_round_identity_candidates AS (
    SELECT
        fb.match_id,
        fb.map_partition,
        fb.round_num,
        fb.round_start_tick,
        fb.match_key,
        fb.match_date,
        fb.match_datetime,
        fb.map_name,
        fb.event_key,
        fb.event_name,
        fb.team1_key,
        fb.team2_key,
        fb.team1_name,
        fb.team2_name,
        fb.team1_hltv_id,
        fb.team2_hltv_id,
        fb.freeze_start_tick,
        fb.freeze_end_tick,
        rcs.event_state_capture_status,
        rcs.has_team_event_states,
        tes.team_id,
        tes.team,
        tes.clan_name,
        CAST(0 AS integer) AS identity_priority,
        tes.tick AS identity_tick,
        CAST(tes.event_id AS varchar) AS identity_event_id
    FROM freeze_boundaries AS fb
    INNER JOIN round_capture_status AS rcs
        ON fb.match_id = rcs.match_id
        AND fb.map_partition = rcs.map_partition
        AND fb.round_num = rcs.round_num
    INNER JOIN {{ ref('gold_economy_round_team_event_states_scoped') }} AS tes
        ON fb.match_id = tes.match_id
        AND fb.map_partition = tes.map_partition
        AND fb.round_num = tes.round_num

    UNION ALL

    SELECT
        fb.match_id,
        fb.map_partition,
        fb.round_num,
        fb.round_start_tick,
        fb.match_key,
        fb.match_date,
        fb.match_datetime,
        fb.map_name,
        fb.event_key,
        fb.event_name,
        fb.team1_key,
        fb.team2_key,
        fb.team1_name,
        fb.team2_name,
        fb.team1_hltv_id,
        fb.team2_hltv_id,
        fb.freeze_start_tick,
        fb.freeze_end_tick,
        rcs.event_state_capture_status,
        rcs.has_team_event_states,
        ts.team_id,
        ts.team,
        ts.clan_name,
        CAST(1 AS integer) AS identity_priority,
        ts.tick AS identity_tick,
        CAST(NULL AS varchar) AS identity_event_id
    FROM freeze_boundaries AS fb
    INNER JOIN round_capture_status AS rcs
        ON fb.match_id = rcs.match_id
        AND fb.map_partition = rcs.map_partition
        AND fb.round_num = rcs.round_num
    INNER JOIN {{ ref('gold_economy_round_team_states_scoped') }} AS ts
        ON fb.match_id = ts.match_id
        AND fb.map_partition = ts.map_partition
        AND fb.round_num = ts.round_num
)

SELECT
    match_id,
    map_partition,
    round_num,
    round_start_tick,
    match_key,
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
    team2_hltv_id,
    freeze_start_tick,
    freeze_end_tick,
    event_state_capture_status,
    has_team_event_states,
    team_id,
    team,
    clan_name
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY match_id, map_partition, round_num, team_id
            ORDER BY identity_priority ASC, identity_tick ASC, identity_event_id ASC
        ) AS rn_team
    FROM team_round_identity_candidates
) AS ranked
WHERE rn_team = 1
