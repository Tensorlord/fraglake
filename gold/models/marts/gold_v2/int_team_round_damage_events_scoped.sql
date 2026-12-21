{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_team_round_damage_events_scoped — fact_team_round mart-local scoped
  read of silver.damage_events (specs/fact_team_round.md §2).
  ============================================================================
  Grain: one damage event in an in-scope round (no aggregation — the mart
  collapses to team-round itself).

  Mart-local scoped ints follow every int rule (specs/int_intermediates.md §2,
  _crosscutting.md pushdown invariant): source('silver_window', ...) only,
  gold_scope_predicate in the FIRST CTE (partition pruning),
  INNER JOIN int_run_scope on round keys (round-scope + rejected-maps
  inheritance).

  Projection: exactly the columns fact_team_round consumes — team-grain damage
  sums (health_damage, is_team_damage) plus the actor team id/name used for
  aggregation-internal keying. Replaces the inline damage_events_scoped CTE of
  gold_team_round_stats.py.
  ============================================================================
#}

WITH damage_events_scoped AS (
    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.match_date,
        de.attacker_team_id,
        de.attacker_team,
        de.health_damage,
        de.is_team_damage
    FROM {{ source('silver_window', 'damage_events') }} AS de
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON de.match_id = rs.match_id
        AND de.map_partition = rs.map_partition
        AND de.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('de') }}
)

SELECT
    *
FROM damage_events_scoped
