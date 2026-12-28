{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  TEMPORARY SMOKE / SCAFFOLDING MODEL — build-chain smoke (P0.2), NOT a real mart.
  ============================================================================
  This model exists ONLY to prove the gold_v2 build chain wiring end-to-end
  (tag scoping, silver source reads with window pruning, parallel prefix). It
  is replaced by the real int_* intermediates in the M2 tasks (.6-.18/.26/.28)
  — do NOT build on it, do NOT treat its columns as a contract.

  What it demonstrates (DD16): v2 int SQL reads silver DIRECTLY via
  source('silver_window', ...) with gold_scope_predicate() as the FIRST CTE's filter
  which keeps the model scoped to the run's window. The relation is the local
  slice of the window; the lake is pruned by the prefetch that writes it.
  No staging layer, no hand-inlined delta_scan strings.
  ============================================================================
#}

WITH match_metadata_scoped AS (
    SELECT
        mm.match_id,
        mm.map_partition,
        MAX(mm.match_key) AS match_key,
        MAX(mm.match_date) AS match_date,
        MAX(mm.match_datetime) AS match_datetime,
        MAX(mm.map_name) AS map_name,
        MAX(mm.event_key) AS event_key,
        MAX(mm.event_name) AS event_name,
        MAX(mm.team1_name) AS team1_name,
        MAX(mm.team2_name) AS team2_name
    FROM {{ source('silver_window', 'match_metadata') }} AS mm
    WHERE {{ gold_scope_predicate('mm') }}
    GROUP BY
        mm.match_id,
        mm.map_partition
)

SELECT
    match_id,
    map_partition,
    match_key,
    match_date,
    match_datetime,
    map_name,
    event_key,
    event_name,
    team1_name,
    team2_name
FROM match_metadata_scoped
