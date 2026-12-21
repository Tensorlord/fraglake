{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_round_base — v2 round skeleton
  ============================================================================
  Grain: one non-rejected round in the window (match_id, map_partition, round_num).

  Absorbs (spec card specs/int_intermediates.md §8): the 4 old base_rounds twins
  (player/team/economy/clutch) unified into the column superset,
  stg_silver_round_events (incl. its match_metadata join), stg_silver_match_metadata
  (MAX-per-column dedup), the freeze_markers/freeze_boundaries CTEs of
  gold_economy_round_team_round_keys.sql:43-81, and the rejected-maps anti-join.

  Invariants (specs/_crosscutting.md):
  - gold_scope_predicate in the FIRST CTE (partition pruning).
  - Map-exclusion anti-join: NOT EXISTS on the window's int_rejected_map_keys
    relation so every rejected or incomplete map of the window is excluded.
  - match_datetime standardized to plain TIMESTAMP (v2 contract — legacy yml's
    TIMESTAMP WITH TIME ZONE was wrong; every old model cast plain).
  - match_date_key from match_metadata DROPPED (documented: redundant with
    match_date).

  Documented card-vs-silver type deviation: round_end_reason stays INTEGER
  (silver-verbatim; the card's VARCHAR was stale — §9 "carried verbatim" wins;
  catalog consumers use round_end_reason_name only).
  ============================================================================
#}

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
        r.winner_team_id,
        r.winner_team,
        r.winner_clan_name,
        r.objective,
        r.ct_clan_name,
        r.t_clan_name
    FROM {{ source('silver_window', 'round_events') }} AS r
    WHERE {{ gold_scope_predicate('r') }}
),
match_metadata_dedup AS (
    -- MAX-per-column dedup over GROUP BY (match_id, map_partition): absorbs
    -- stg_silver_match_metadata; 1:1 with round_events on the map key.
    SELECT
        mm.match_id,
        mm.map_partition,
        MAX(mm.match_key) AS match_key,
        MAX(mm.match_date) AS match_date,
        MAX(CAST(mm.match_datetime AS TIMESTAMP)) AS match_datetime,
        MAX(mm.map_name) AS map_name,
        MAX(mm.event_key) AS event_key,
        MAX(mm.event_name) AS event_name,
        MAX(mm.team1_key) AS team1_key,
        MAX(mm.team2_key) AS team2_key,
        MAX(mm.team1_name) AS team1_name,
        MAX(mm.team2_name) AS team2_name,
        MAX(mm.team1_hltv_id) AS team1_hltv_id,
        MAX(mm.team2_hltv_id) AS team2_hltv_id
    FROM {{ source('silver_window', 'match_metadata') }} AS mm
    WHERE {{ gold_scope_predicate('mm') }}
    GROUP BY
        mm.match_id,
        mm.map_partition
),
freeze_events_scoped AS (
    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.tick,
        fe.old_is_freezetime,
        fe.new_is_freezetime,
        NOT (
            COALESCE(fe.is_aborted_instance, false)
            OR COALESCE(fe.is_post_round, false)
        ) AS is_live_row
    FROM {{ source('silver_window', 'freeze_events') }} AS fe
    WHERE {{ gold_scope_predicate('fe') }}
),
freeze_end_markers AS (
    -- The rule of int_team_round_state (N13): the freeze
    -- end is the first true-to-false transition of the live instance; the first of
    -- any instance only when the round has no live one.
    SELECT
        match_id,
        map_partition,
        round_num,
        MIN(tick) FILTER (WHERE is_live_row) AS live_end_tick,
        COALESCE(MIN(tick) FILTER (WHERE is_live_row), MIN(tick)) AS end_tick
    FROM freeze_events_scoped
    WHERE old_is_freezetime = true AND new_is_freezetime = false
    GROUP BY
        match_id,
        map_partition,
        round_num
),
freeze_markers AS (
    -- One row per round; COALESCE(marker, start_tick) fallback applied at the
    -- final select (gold_economy_round_team_round_keys.sql:43-81 with the live
    -- instance and the order bound below). The freeze start is the first
    -- false-to-true transition at or before the freeze end, of the live instance
    -- (of any instance when the freeze end is not live). The end-of-match
    -- transition at the last round's end tick lies after the freeze end, and an
    -- aborted attempt's transition is not the live round's: neither is a marker.
    SELECT
        em.match_id,
        em.map_partition,
        em.round_num,
        MIN(fs.tick) FILTER (
            WHERE fs.old_is_freezetime = false
              AND fs.new_is_freezetime = true
              AND fs.tick <= em.end_tick
              AND (fs.is_live_row OR em.live_end_tick IS NULL)
        ) AS freeze_start_tick_marker,
        MIN(em.end_tick) AS freeze_end_tick_marker
    FROM freeze_end_markers AS em
    LEFT JOIN freeze_events_scoped AS fs
        ON em.match_id = fs.match_id
        AND em.map_partition = fs.map_partition
        AND em.round_num = fs.round_num
    GROUP BY
        em.match_id,
        em.map_partition,
        em.round_num
),
rejected_maps AS (
    -- The window's key set of rejected and incomplete maps (every configured
    -- rejection reason). It is built for this window only; this query reads
    -- rounds of the same window, so the map of a round is in the set if and only
    -- if the unwindowed set holds it.
    SELECT DISTINCT
        rm.match_id,
        rm.map_partition
    FROM {{ ref('int_rejected_map_keys') }} AS rm
)

SELECT
    r.match_id,
    r.map_partition,
    r.round_num,
    mm.match_date,
    r.start_tick,
    r.end_tick,
    r.round_end_reason,
    r.round_end_reason_name,
    r.round_duration_seconds,
    r.ct_score,
    r.t_score,
    r.winner_team_id,
    r.winner_team,
    r.winner_clan_name,
    r.objective,
    r.ct_clan_name,
    r.t_clan_name,
    COALESCE(fm.freeze_start_tick_marker, r.start_tick) AS freeze_start_tick,
    COALESCE(fm.freeze_end_tick_marker, r.start_tick) AS freeze_end_tick,
    mm.match_key,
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
INNER JOIN match_metadata_dedup AS mm
    ON r.match_id = mm.match_id
    AND r.map_partition = mm.map_partition
LEFT JOIN freeze_markers AS fm
    ON r.match_id = fm.match_id
    AND r.map_partition = fm.map_partition
    AND r.round_num = fm.round_num
WHERE NOT EXISTS (
    SELECT 1
    FROM rejected_maps AS rm
    WHERE r.match_id = rm.match_id
        AND r.map_partition = rm.map_partition
)
