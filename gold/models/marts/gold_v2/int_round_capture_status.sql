{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_round_capture_status — v2 per-round event-state routing verdict —
  THE event-state fallback router.
  ============================================================================
  Grain: one round × capture verdict (match_id, map_partition, round_num).

  Absorbs the old twins gold_player_round_stats_round_capture_status.sql and
  gold_team_round_stats_round_capture_status.sql (differed by exactly one
  column) plus the esa CTE of gold_economy_round_team_round_keys.sql:82-93;
  one int now serves both player- and team-side consumers.

  ROUTING INVARIANT (specs/_crosscutting.md): event-state coverage is routed
  PER MATCH-MAP via silver.event_state_availability — first event-state
  partition 2026-02-26, data hole 2026-02-27..03-16, continuous from
  2026-03-17 (EVENT_STATE_BOUNDARY, gold_metrics.py:112, verified vs live
  silver 08-18). This model NEVER gates on a date threshold: rounds on maps
  with capture use exact event-states; rounds without fall back to sampled
  player_states/team_states in the consuming ints. The LEFT JOIN + COALESCE
  ('unavailable'/false) defaults preserve row count = round count (the
  availability grain is the map, so the join is N:1 and cannot fan out).

  Coverage-pct / exception diagnostic columns of event_state_availability are
  intentionally NOT carried (card §9: observability-only, queryable in silver).
  ============================================================================
#}

WITH event_state_availability_scoped AS (
    SELECT
        esa.match_id,
        esa.map_partition,
        esa.event_state_capture_status,
        esa.has_player_event_states,
        esa.has_team_event_states
    FROM {{ source('silver_window', 'event_state_availability') }} AS esa
    WHERE {{ gold_scope_predicate('esa') }}
)

SELECT
    br.match_id,
    br.map_partition,
    br.round_num,
    br.match_date,
    COALESCE(esa.event_state_capture_status, 'unavailable') AS event_state_capture_status,
    COALESCE(esa.has_player_event_states, false) AS has_player_event_states,
    COALESCE(esa.has_team_event_states, false) AS has_team_event_states
FROM {{ ref('int_round_base') }} AS br
LEFT JOIN event_state_availability_scoped AS esa
    ON br.match_id = esa.match_id
    AND br.map_partition = esa.map_partition
