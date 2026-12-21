{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_map_non_players — v2 non-player keys of a map
  ============================================================================
  Grain: one steam id that silver marks as a non-player on one map
  (match_id, map_partition, player_steam_id). Key set only.

  Silver flags every player_event_states row with is_non_player: true for an id with no kill that never moves
  on the map (a coach, an idle stand-in), false otherwise, NULL when detection
  could not run for the date. The flag belongs to the map and the id. Only
  true lists an id: NULL (unknown) and false flag nobody. A map without
  player_event_states rows has no flag and lists nobody; silver
  player_states.is_non_player is false there for every id because no id was
  judged, so gold never reads the flag from player_states.

  Window-scoped read like every int: gold_scope_predicate in the FIRST CTE
  (partition pruning on match_date), INNER JOIN int_run_scope on round keys
  (in-scope rounds of non-rejected maps), and the flag filter in the same CTE
  so the scan keeps only flagged rows.

  Consumers: fact_player_round drops the listed ids from the passive roster
  branch and keeps one as an event actor only in a round where he has a kill,
  death, assist or non-zero damage dealt to or taken from another player;
  fact_clutch keeps one in its clutch roster by the
  same rule (gold_pipeline/non_players.py); int_position_sample_player_states_scoped
  drops their position ticks.
  ============================================================================
#}

WITH flagged_player_event_states AS (
    SELECT
        pes.match_id,
        pes.map_partition,
        pes.steam_id_64,
        rs.match_date
    FROM {{ source('silver_window', 'player_event_states') }} AS pes
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON pes.match_id = rs.match_id
        AND pes.map_partition = rs.map_partition
        AND pes.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('pes') }}
        AND pes.steam_id_64 IS NOT NULL
        AND pes.is_non_player = true
)

SELECT
    match_id,
    map_partition,
    steam_id_64 AS player_steam_id,
    -- A map lies in one match_date partition; MIN collapses the rows of the
    -- map to that one value.
    MIN(match_date) AS match_date
FROM flagged_player_event_states
GROUP BY match_id, map_partition, steam_id_64
