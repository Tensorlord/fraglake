{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_run_scope — v2 round-scope key set
  ============================================================================
  Grain: one in-scope round (match_id, map_partition, round_num). Key set only.

  Absorbs the three byte-identical old twins
  gold_{player_round_stats,team_round_stats,economy_round}_run_scope.sql.
  Pure DISTINCT projection over int_round_base (1:1 to rounds, cannot fan out).
  Every downstream scoped silver read inner-joins this key set.

  The first-CTE gold_scope_predicate on the (already window-scoped)
  int_round_base ref is the uniform v2 int lint invariant (every int carries it;
  here it is a cheap no-op against a window-local table, and it keeps the
  first-CTE pushdown rule machine-checkable without exceptions).
  ============================================================================
#}

WITH base_rounds_scoped AS (
    SELECT
        br.match_id,
        br.map_partition,
        br.round_num,
        br.match_date
    FROM {{ ref('int_round_base') }} AS br
    WHERE {{ gold_scope_predicate('br') }}
)

SELECT DISTINCT
    match_id,
    map_partition,
    round_num,
    match_date
FROM base_rounds_scoped
