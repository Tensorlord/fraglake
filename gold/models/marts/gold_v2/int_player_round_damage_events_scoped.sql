{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_player_round_damage_events_scoped — fact_player_round mart-local scoped
  read of silver.damage_events (specs/fact_player_round.md §2).
  ============================================================================
  Grain: one damage event in an in-scope round (no aggregation — the mart
  collapses to player-round itself).

  Mart-local scoped ints follow every int rule (specs/int_intermediates.md §2,
  _crosscutting.md pushdown invariant): source('silver_window', ...) only,
  gold_scope_predicate in the FIRST CTE (partition pruning),
  INNER JOIN int_run_scope on round keys (round-scope + rejected-maps
  inheritance).

  Projection: exactly the columns fact_player_round consumes — damage sums
  (health_damage, is_team_damage), the reconciled grenade_damage definition
  (weapon_class_name + the self/team-damage exclusions, card §8), and the two
  player_profile branches' identity attributes (steam/hltv/name/team/clan per
  role). Replaces gold_player_round_stats_damage_events_scoped.sql (`de.*`).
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
        de.health_damage,
        de.is_team_damage,
        de.weapon_class_name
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
