{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_players_in_round — v2 per-round acting-player roster
  ============================================================================
  Grain: one player observed acting in one round
  (match_id, map_partition, round_num, player_steam_id). Keys + match_date only.

  Absorbs gold_player_round_stats_players_in_round.sql:12-100 (7 of its 8
  branches): killer / victim / assister from the ALREADY hygiene-filtered
  int_kills_clean (no re-filter — card §4), attacker / victim from
  damage_events, flasher / flashed from flash_events. Set semantics via
  DISTINCT; the player_steam_id IS NOT NULL filter is applied ONCE in the outer
  WHERE over the union (old file line 100), not per-branch.

  The economy_events branch is gone. Silver writes spawn pickup and
  equip rows for every entity of a round, a coach or observer that is never
  alive included (two rows per round), so those rows are not acting. A player
  alive (with a weapon in hand) at a live sample but without any
  event is a round member through
  int_player_round_identity.is_armed_alive_in_live_sample_on_map;
  fact_player_round unions the two.

  Supersedes the 7-branch gold_clutch_events_roster.sql for key purposes (the
  assister branch is a strict superset and safe for clutch use; fact_clutch
  derives its named roster mart-locally — card §4 note, G2.2).
  ============================================================================
#}

WITH damage_events_scoped AS (
    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.match_date,
        de.attacker_steam_id,
        de.victim_steam_id
    FROM {{ source('silver_window', 'damage_events') }} AS de
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON de.match_id = rs.match_id
        AND de.map_partition = rs.map_partition
        AND de.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('de') }}
),
flash_events_scoped AS (
    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.match_date,
        fe.flasher_steam_id,
        fe.flashed_steam_id
    FROM {{ source('silver_window', 'flash_events') }} AS fe
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON fe.match_id = rs.match_id
        AND fe.map_partition = rs.map_partition
        AND fe.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('fe') }}
),
roster AS (
    SELECT
        kc.match_id,
        kc.map_partition,
        kc.round_num,
        kc.match_date,
        kc.killer_steam_id AS player_steam_id
    FROM {{ ref('int_kills_clean') }} AS kc

    UNION ALL

    SELECT
        kc.match_id,
        kc.map_partition,
        kc.round_num,
        kc.match_date,
        kc.victim_steam_id AS player_steam_id
    FROM {{ ref('int_kills_clean') }} AS kc

    UNION ALL

    SELECT
        kc.match_id,
        kc.map_partition,
        kc.round_num,
        kc.match_date,
        kc.assister_steam_id AS player_steam_id
    FROM {{ ref('int_kills_clean') }} AS kc

    UNION ALL

    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.match_date,
        de.attacker_steam_id AS player_steam_id
    FROM damage_events_scoped AS de

    UNION ALL

    SELECT
        de.match_id,
        de.map_partition,
        de.round_num,
        de.match_date,
        de.victim_steam_id AS player_steam_id
    FROM damage_events_scoped AS de

    UNION ALL

    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.match_date,
        fe.flasher_steam_id AS player_steam_id
    FROM flash_events_scoped AS fe

    UNION ALL

    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        fe.match_date,
        fe.flashed_steam_id AS player_steam_id
    FROM flash_events_scoped AS fe
)

SELECT DISTINCT
    match_id,
    map_partition,
    round_num,
    player_steam_id,
    match_date
FROM roster
WHERE player_steam_id IS NOT NULL
