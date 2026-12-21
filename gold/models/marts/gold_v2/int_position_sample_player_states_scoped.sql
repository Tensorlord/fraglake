{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_position_sample_player_states_scoped — fact_position_sample mart-local
  scoped read of silver.player_states (specs/fact_position_sample.md
  §2/§3/§8).
  ============================================================================
  Grain: one banded player_states tick in an in-scope round (no aggregation —
  the mart performs the per-grain arg_min sample selection over these rows).

  player_states exception (card §2, EXPLICIT): this is the ONLY v2 consumer of
  tick-level player_states besides int_player_round_identity. The identity int
  aggregates player_states away to the player x round grain and cannot serve
  position sampling; this second scoped read is sanctioned by the absorption
  map and must NOT be used for identity resolution (no identity columns are
  projected here — the mart is identity-free by design, card §5).

  Same mart-local scoped-int rules as the other fact_*_scoped ints
  (specs/_crosscutting.md pushdown invariant): source('silver_window', ...) only,
  gold_scope_predicate in the FIRST CTE (partition pruning on the 20.3 GB /
  562M-row table), INNER JOIN int_run_scope on round keys.

  Clock source (card §3): only ticks whose clock is measured from
  FREEZE END (round_time_from_freeze_end_source = 'freeze_end') are candidates.
  A 'round_start' source counts seconds from the round start (freeze time
  included; parser roundclock.ElapsedFromFreezeEndOrStart falls back to it
  while no freeze end has been seen), so its value is not a post-freeze time
  and ties with a freeze_end value ~freeze-time seconds later.

  Band pre-filter (old gold_player_position_samples.py:55-72 retained verbatim
  per card §8 — it is the pushdown-era scan reducer, shrinking the tick-level
  scan before any join): nonnull steam id, nonnull round time, freeze_end clock
  source, nonblank named place, and the tick's round_time_from_freeze_end inside the +/-2s band around
  ANY sample offset. The offset list and band width are the catalog-owned
  constants policies.yaml position_sample_offsets_seconds = [10, 25, 40] and
  position_sample_band_seconds = 2.0, mirrored here verbatim (SQL ints cannot
  import the catalog; the same values appear in fact_position_sample.py as
  named python constants).

  Players only (spec C): a tick is kept only for an id that
    * is not a silver non-player of the map (int_map_non_players:
      player_event_states.is_non_player = true; NULL and false flag nobody), and
    * satisfies the fact_player_round roster rule on the map: alive with a
      weapon in hand at a live sample in any round of the map
      (int_player_round_identity.is_armed_alive_in_live_sample_on_map).
  The second condition applies on every map, including the maps without
  player_event_states rows, where silver has no flag (player_states says false
  there for every id, unjudged): a coach or observer is never alive and armed
  at a live sample, so his ticks go. The identity int is read for that
  membership flag only; no identity column is projected here.
  ============================================================================
#}

WITH player_states_banded AS (
    SELECT
        ps.match_id,
        ps.map_partition,
        ps.round_num,
        ps.match_date,
        ps.steam_id_64,
        ps.team_id,
        ps.team,
        ps.tick,
        ps.game_time,
        ps.round_time_from_freeze_end,
        ps.player_last_place_name
    FROM {{ source('silver_window', 'player_states') }} AS ps
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON ps.match_id = rs.match_id
        AND ps.map_partition = rs.map_partition
        AND ps.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('ps') }}
        AND ps.steam_id_64 IS NOT NULL
        AND ps.round_time_from_freeze_end IS NOT NULL
        AND ps.round_time_from_freeze_end_source = 'freeze_end'
        AND TRIM(COALESCE(ps.player_last_place_name, '')) <> ''
        AND EXISTS (
            SELECT 1
            FROM (VALUES (10), (25), (40)) AS offsets(sample_offset_seconds)
            WHERE ps.round_time_from_freeze_end
                BETWEEN CAST(offsets.sample_offset_seconds AS DOUBLE) - 2.0
                    AND CAST(offsets.sample_offset_seconds AS DOUBLE) + 2.0
        )
),
armed_alive_players_on_map AS (
    -- The flag is the same in every round of the map; DISTINCT gives one row
    -- per (map, id).
    SELECT DISTINCT
        ident.match_id,
        ident.map_partition,
        ident.player_steam_id
    FROM {{ ref('int_player_round_identity') }} AS ident
    WHERE ident.is_armed_alive_in_live_sample_on_map
)

SELECT
    banded.*
FROM player_states_banded AS banded
INNER JOIN armed_alive_players_on_map AS members
    ON banded.match_id = members.match_id
    AND banded.map_partition = members.map_partition
    AND banded.steam_id_64 = members.player_steam_id
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ ref('int_map_non_players') }} AS np
    WHERE np.match_id = banded.match_id
        AND np.map_partition = banded.map_partition
        AND np.player_steam_id = banded.steam_id_64
)
