{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_clutch_damage_events_scoped — fact_clutch mart-local scoped read of
  silver.damage_events (specs/fact_clutch.md §2).
  ============================================================================
  Grain: one damage event in an in-scope round (no aggregation — the mart
  collapses the 7-branch roster UNION to (round, player) itself).

  Same mart-local scoped-int rules as int_clutch_economy_events_scoped (see its
  header): source() + first-CTE gold_scope_predicate + int_run_scope round-key
  join.

  Projection: exactly the columns fact_clutch's two roster damage branches
  consume — the attacker/victim identity attribute sets (steam/hltv/name/
  team_id/team/clan per role) — plus health_damage, which decides whether a
  silver non-player acts in the round (gold_pipeline/non_players.py).
  Replaces the damage branches of
  gold_clutch_events_roster.sql:84-120.
  ============================================================================
#}

WITH damage_events_scoped AS (
    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.match_date,
        de.attacker_steam_id,
        de.attacker_hltv_id,
        de.attacker_name,
        de.attacker_team_id,
        de.attacker_team,
        de.attacker_clan_name,
        de.victim_steam_id,
        de.victim_hltv_id,
        de.victim_name,
        de.victim_team_id,
        de.victim_team,
        de.victim_clan_name,
        de.health_damage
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
