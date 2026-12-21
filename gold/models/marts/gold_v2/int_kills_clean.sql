{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_kills_clean — v2 hygiene-filtered kill events
  ============================================================================
  Grain: one hygiene-filtered kill event in scope (kill_event_key unique).

  Absorbs: gold_player_round_stats_kills_clean.sql +
  gold_team_round_stats_kills_clean.sql (incl. its inlined kill_events_scoped
  CTE) + gold_player_round_stats_kill_events_scoped.sql; the full
  stg_silver_kill_events SELECT list (all 68 columns, verbatim per card §9),
  incl. the kill_event_key sha256 derivation (stg_silver_kill_events.sql:27-36).

  kill_event_key caveat (specs/_crosscutting.md): DuckDB sha256(varchar)
  returns LOWERCASE hex; Trino's to_hex(sha256(...)) was UPPERCASE. Safe only
  because partitions recompute wholesale — never join DuckDB-written keys to
  Trino-era rows.

  Hygiene filter (verbatim from the old kills_clean twins):
    is_suicide = false AND is_team_kill = false
    AND UPPER(COALESCE(weapon,'')) <> 'WORLD'
    AND NOT (round_num = 1 AND UPPER(COALESCE(weapon,'')) = 'KNIFE')
  Per-mart exclusions (e.g. opening-duel weapon='C4') stay in the marts.

  Last-death rule (the REC rule of the rounds ground-truth research): after that hygiene a victim keeps
  only the LAST death of a round instance, i.e. per (match_id, map_partition,
  round_num, round_start_tick, victim_steam_id). Silver already removed pre-live
  and pre-restore rows; this drops the remaining repeated death
  records of one instance. Victims with steam id 0 (bots) are exempt: silver has
  no other victim key, so distinct bots would collapse into one.
  Consumers read this int without a re-filter, so
  kills, deaths, assists, duels, trades and clutches all see the same rows.

  Documented card-vs-silver type deviations (card §9 verbatim carry wins over
  the stale §4 type list): killer_pos/victim_pos stay STRUCT(x,y,z DOUBLE),
  killer/victim_view_x/y stay FLOAT, killer/victim_armor_type stay VARCHAR
  (silver values '', 'none', 'kevlar', 'kevlar+helmet' — not INTEGER-castable),
  *_inventory_snapshot(_name) stay MAP(VARCHAR, BIGINT). No v2 consumer uses
  these columns under the card's stale types.
  ============================================================================
#}

WITH kill_events_scoped AS (
    SELECT
        -- DuckDB sha256(varchar) returns a 64-char LOWERCASE hex string (see header).
        sha256(
            concat_ws(
                '|',
                CAST(ke.tick AS varchar),
                CAST(ke.match_id AS varchar),
                CAST(ke.map_partition AS varchar),
                COALESCE(CAST(ke.killer_steam_id AS varchar), ''),
                COALESCE(CAST(ke.victim_steam_id AS varchar), '')
            )
        ) AS kill_event_key,
        ke.match_id,
        ke.map_partition,
        ke.round_num,
        ke.match_date,
        ke.tick,
        ke.game_time,
        ke.round_start_tick,
        ke.round_time_from_freeze_start,
        ke.round_time_from_freeze_end,
        ke.round_time_from_freeze_end_source,
        ke.is_bomb_planted,
        ke.bomb_plant_tick,
        ke.bomb_time_remaining,
        ke.bomb_time_since_plant,
        ke.killer_steam_id,
        ke.killer_hltv_id,
        ke.killer_name,
        ke.killer_team,
        ke.killer_team_id,
        ke.killer_clan_name,
        ke.killer_last_place_name,
        ke.killer_pos,
        ke.killer_view_x,
        ke.killer_view_y,
        ke.victim_steam_id,
        ke.victim_hltv_id,
        ke.victim_name,
        ke.victim_team,
        ke.victim_team_id,
        ke.victim_clan_name,
        ke.victim_last_place_name,
        ke.victim_pos,
        ke.victim_view_x,
        ke.victim_view_y,
        ke.assister_steam_id,
        ke.assister_hltv_id,
        ke.assister_name,
        ke.assister_last_place_name,
        ke.killer_armor,
        ke.killer_has_helmet,
        ke.killer_has_defuse_kit,
        ke.killer_armor_type,
        ke.victim_armor,
        ke.victim_has_helmet,
        ke.victim_has_defuse_kit,
        ke.victim_armor_type,
        ke.is_headshot,
        ke.no_scope,
        ke.through_smoke,
        ke.assisted_flash,
        ke.attacker_blind,
        ke.penetrated_objects,
        ke.distance,
        ke.weapon_type_id,
        ke.weapon,
        ke.weapon_class_id,
        ke.weapon_class AS weapon_class_name,
        ke.weapon_class,
        ke.is_wallbang,
        ke.is_suicide,
        ke.is_team_kill,
        ke.is_knife_kill,
        ke.kill_type,
        ke.killer_inventory_snapshot,
        ke.victim_inventory_snapshot,
        ke.killer_inventory_snapshot_name,
        ke.victim_inventory_snapshot_name
    FROM {{ source('silver_window', 'kill_events') }} AS ke
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON ke.match_id = rs.match_id
        AND ke.map_partition = rs.map_partition
        AND ke.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('ke') }}
)

SELECT
    *
FROM kill_events_scoped AS ke
WHERE ke.is_suicide = false
    AND ke.is_team_kill = false
    AND UPPER(COALESCE(ke.weapon, '')) <> 'WORLD'
    AND NOT (ke.round_num = 1 AND UPPER(COALESCE(ke.weapon, '')) = 'KNIFE')
-- Last death per victim per round instance (REC step 6; replaces an earlier
-- kill-hygiene rule). Runs AFTER the hygiene above: a later suicide/WORLD row must not
-- displace the real kill. A victim keeps the death with the highest tick of
-- its instance; ties on the tick resolve on kill_event_key (total order, so the
-- survivor does not depend on row order or thread count). Rows without a victim
-- are not collapsed. Steam id 0 marks a bot (or an unresolved slot), and silver
-- has no other victim key for it (victim_name is 'Unknown' for bots), so the
-- distinct bots of one instance cannot be told apart: id 0 is not collapsed
-- either (gold-models B3). Each instance of a round keeps
-- its own death (aborted attempt and replay both count, as on HLTV's
-- scoreboard).
QUALIFY ke.victim_steam_id IS NULL
    OR ke.victim_steam_id = 0
    OR ROW_NUMBER() OVER (
        PARTITION BY
            ke.match_id,
            ke.map_partition,
            ke.round_num,
            ke.round_start_tick,
            ke.victim_steam_id
        ORDER BY ke.tick DESC, ke.kill_event_key DESC
    ) = 1
