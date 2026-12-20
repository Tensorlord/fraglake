{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_team_round_stats.
  run_scope_rounds (DISTINCT round keys) was referenced 7 times to scope the per-event
  staging CTEs (team_states, team_event_states, freeze, kill, damage, bomb_plant,
  bomb_defuse). Each inline re-derived the DISTINCT over base_rounds, a heavy stage
  multiplier. Materialized as 'table' so the round-scope key set is computed once.
  Inherits the match_date window from gold_team_round_stats_base_rounds (already
  windowed); match_date carried for explicit window documentation, scope joins
  remain key-only (semantics identical).
#}

SELECT DISTINCT
    match_id,
    map_partition,
    round_num,
    match_date
FROM {{ ref('gold_team_round_stats_base_rounds') }}
