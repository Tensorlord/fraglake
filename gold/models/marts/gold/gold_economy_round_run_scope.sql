{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_economy_round.
  run_scope_rounds (DISTINCT round keys) was referenced 4 times inside
  gold_economy_round to scope freeze/team_states/team_event_states/economy events.
  Each inline re-derived the DISTINCT over base_rounds, fanning out plan stages.
  Materialized as 'table' so the round-scope key set is computed once.
  Inherits the match_date window from gold_economy_round_base_rounds (already
  gold_scope_predicate-windowed); match_date is carried for explicit window
  documentation and downstream scope joins remain key-only (semantics identical).
#}

SELECT DISTINCT
    match_id,
    map_partition,
    round_num,
    match_date
FROM {{ ref('gold_economy_round_base_rounds') }}
