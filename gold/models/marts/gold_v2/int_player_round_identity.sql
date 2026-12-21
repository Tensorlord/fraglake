{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_player_round_identity — v2 player × round identity block
  ============================================================================
  Grain: one player × round (match_id, map_partition, round_num, player_steam_id).

  THE single scoped read of the 20.3 GB / 562M-row silver.player_states for
  identity purposes (DD16 + card §2): no other int or mart-local SQL may scan
  player_states for identity (fact_position_sample's mart-local scoped read is
  the documented exception, and it reads position columns, not identity).

  Absorbs: the player_identity_scoped block of gold_player_round_stats.py:63-76
  (MAX identity block), the player_identity CTE pattern shared by
  opening_duels/trades/clutch/weapon_usage/objective_events, and the
  player_match_clan arg_max (gold_player_round_stats.py:416-427, DuckDB arg_max
  form) — lifted from map grain to round grain with clan_tick carried so marts
  can re-rank deterministically across rounds without re-reading player_states.

  Player side keys on steamid first: player_steam_id is the grain key;
  player_hltv_id is an attribute (card §5, DD19).

  Player side in the round: player_team_id / player_side are the
  side (2 = T / 'T', 3 = CT / 'CT') at the LATEST LIVE tick of the round, i.e.
  the arg_max over ticks whose row is neither post-round nor in an aborted
  round instance (silver flags) and carries a real side (id 2 or 3).
  A player with no such row falls back to the latest tick with a real side
  (still tick-ordered). This replaces the MAX of the team ids carried by the
  player's events, which could give a team the wrong side whenever the ids
  disagreed within a round.

  Round membership: a LIVE sample is one that is
  neither post-round nor in an aborted instance and carries side 2 or 3.
    * is_alive_in_live_sample: silver says the player is alive at a live sample
      of THIS round.
    * has_live_sample: the player has at least one live sample in this round,
      alive or not.
    * is_alive_in_live_sample_on_map: the player is alive at a live sample in
      ANY round of the map, whatever the round (window over the rounds of the
      scoped identity rows of the map).
    * is_armed_alive_in_live_sample / is_armed_alive_in_live_sample_on_map:
      the same two flags, but the sample must also show a weapon
      in hand (non-blank active_weapon). CS2 reports a coach pawn alive at a
      few freeze-time samples of a round without ever holding a weapon; a
      player who plays holds at least a knife.
  fact_player_round builds its roster from the event actors
  (int_players_in_round) plus the players with has_live_sample AND
  is_armed_alive_in_live_sample_on_map. A passive player (alive and armed, no
  event) is a member; a player who is dead at every live sample of a round
  with no event (killed at once, no damage) is still a member because he is
  alive and armed elsewhere on the map; a coach or observer (never alive with
  a weapon at a live sample of the map: dead rows, alive rows on the spectator
  side, or alive rows with no weapon) is not. The flags do not look
  at the steam id: a bot that holds a slot (steam id 0) is marked like any
  other player; fact_player_round's ghost-row filter (no identity, no
  activity) then drops an idle one.
  ============================================================================
#}

WITH player_states_scoped AS (
    -- Pure projection + window predicate + round-scope join (pushdown-safe;
    -- the staging header rule carries over).
    SELECT
        ps.match_id,
        ps.map_partition,
        ps.round_num,
        ps.tick,
        ps.steam_id_64,
        ps.player_hltv_id,
        ps.player_canonical_name,
        ps.player_team_hltv_id,
        ps.player_identity_status,
        ps.clan_name,
        ps.team_id,
        ps.team,
        ps.active_weapon,
        COALESCE(ps.is_alive, false) AS is_alive,
        COALESCE(ps.is_post_round, false) AS is_post_round,
        COALESCE(ps.is_aborted_instance, false) AS is_aborted_instance
    FROM {{ source('silver_window', 'player_states') }} AS ps
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON ps.match_id = rs.match_id
        AND ps.map_partition = rs.map_partition
        AND ps.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('ps') }}
        AND ps.steam_id_64 IS NOT NULL
),
identity_agg AS (
    -- M:1 collapse via MAX/arg_max aggregates; cannot fan out by construction.
    SELECT
        match_id,
        map_partition,
        round_num,
        steam_id_64 AS player_steam_id,
        MAX(player_hltv_id) AS player_hltv_id,
        MAX(player_canonical_name) AS player_canonical_name,
        MAX(player_team_hltv_id) AS player_team_hltv_id,
        MAX(player_identity_status) AS player_identity_status,
        arg_max(clan_name, tick) FILTER (
            WHERE clan_name IS NOT NULL AND TRIM(clan_name) <> ''
        ) AS clan_name,
        MAX(tick) FILTER (
            WHERE clan_name IS NOT NULL AND TRIM(clan_name) <> ''
        ) AS clan_tick,
        -- Side at the latest live tick; fallback: latest tick with a real side.
        COALESCE(
            arg_max(team_id, tick) FILTER (
                WHERE team_id IN (2, 3)
                    AND NOT is_post_round
                    AND NOT is_aborted_instance
            ),
            arg_max(team_id, tick) FILTER (WHERE team_id IN (2, 3))
        ) AS player_team_id,
        COALESCE(
            BOOL_OR(is_alive) FILTER (
                WHERE team_id IN (2, 3)
                    AND NOT is_post_round
                    AND NOT is_aborted_instance
            ),
            false
        ) AS is_alive_in_live_sample,
        COALESCE(
            BOOL_OR(is_alive AND COALESCE(TRIM(active_weapon), '') <> '') FILTER (
                WHERE team_id IN (2, 3)
                    AND NOT is_post_round
                    AND NOT is_aborted_instance
            ),
            false
        ) AS is_armed_alive_in_live_sample,
        COUNT(*) FILTER (
            WHERE team_id IN (2, 3)
                AND NOT is_post_round
                AND NOT is_aborted_instance
        ) > 0 AS has_live_sample
    FROM player_states_scoped
    GROUP BY
        match_id,
        map_partition,
        round_num,
        steam_id_64
)

SELECT
    ia.match_id,
    ia.map_partition,
    ia.round_num,
    ia.player_steam_id,
    rs.match_date,
    ia.player_hltv_id,
    ia.player_canonical_name,
    ia.player_team_hltv_id,
    ia.player_identity_status,
    ia.clan_name,
    ia.clan_tick,
    ia.player_team_id,
    CASE ia.player_team_id
        WHEN 2 THEN 'T'
        WHEN 3 THEN 'CT'
    END AS player_side,
    ia.is_alive_in_live_sample,
    ia.has_live_sample,
    BOOL_OR(ia.is_alive_in_live_sample) OVER (
        PARTITION BY ia.match_id, ia.map_partition, ia.player_steam_id
    ) AS is_alive_in_live_sample_on_map,
    ia.is_armed_alive_in_live_sample,
    BOOL_OR(ia.is_armed_alive_in_live_sample) OVER (
        PARTITION BY ia.match_id, ia.map_partition, ia.player_steam_id
    ) AS is_armed_alive_in_live_sample_on_map
FROM identity_agg AS ia
INNER JOIN {{ ref('int_run_scope') }} AS rs
    ON ia.match_id = rs.match_id
    AND ia.map_partition = rs.map_partition
    AND ia.round_num = rs.round_num
