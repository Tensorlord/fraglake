{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_economy_round_team_states_scoped — fact_economy_round mart-local scoped
  read of silver.team_states (specs/fact_economy_round.md §2).
  ============================================================================
  Grain: one team_states tick in an in-scope round (no aggregation — the mart
  performs the per-(team-round, team_hltv_id) tick-mode identity vote).

  Same mart-local scoped-int rules as the other fact_*_scoped ints
  (specs/int_intermediates.md §2, _crosscutting.md pushdown invariant):
  source('silver_window', ...) only, gold_scope_predicate in the FIRST CTE
  (partition pruning), INNER JOIN int_run_scope on round keys.

  Projection: per-tick rows with the columns needed for tick-mode identity
  voting (team_id, team_hltv_id, tick count + first tick, plus the silver
  canonical name/status for non-conflict passthrough, and is_live_row: neither
  is_aborted_instance nor is_post_round, NULL counts as live, the
  vote reads the live attempt of a replayed round). Replaces the old
  gold_economy_round_team_states_scoped.sql.
  ============================================================================
#}

WITH team_states_scoped AS (
    SELECT
        ts.match_id,
        ts.map_partition,
        ts.round_num,
        ts.match_date,
        ts.team_id,
        ts.team,
        ts.team_hltv_id,
        ts.team_canonical_name,
        ts.team_identity_status,
        ts.tick,
        NOT (
            COALESCE(ts.is_aborted_instance, false)
            OR COALESCE(ts.is_post_round, false)
        ) AS is_live_row
    FROM {{ source('silver_window', 'team_states') }} AS ts
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON ts.match_id = rs.match_id
        AND ts.map_partition = rs.map_partition
        AND ts.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('ts') }}
)

SELECT
    *
FROM team_states_scoped
