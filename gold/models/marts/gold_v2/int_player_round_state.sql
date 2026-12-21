{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_player_round_state — v2 player × round exact boundary states
  ============================================================================
  Grain: one player × round exact start/end event-state
  (match_id, map_partition, round_num, player_steam_id).

  Absorbs gold_player_round_stats.py:80-157 (exact start/end ranking +
  missing labels) and gold_player_round_stats_player_event_states_scoped.sql;
  stg_silver_player_event_states projection.

  EXACT-ONLY (card §4): no sampled fallback exists on the player side. Rows are
  gated on int_round_capture_status.has_player_event_states = true — rounds
  without capture (routing via int_round_capture_status, NEVER a date
  threshold) emit NO row here; marts LEFT JOIN and label 'unavailable' via the
  capture status. A captured round-player with no exact boundary row is
  labelled 'player_event_states.round_start_missing' / '.round_end_missing'
  with NULL values.

  Row set: players with a boundary event (round_start and/or round_end) in an
  in-scope captured round — the two rn=1 boundary picks FULL OUTER JOINed on
  the grain key so a player with only one boundary still appears (1:1 by
  construction: each side is unique on the key before the join).

  Instances: every boundary pick reads live rows (neither
  is_aborted_instance nor is_post_round; NULL counts as live) and falls back to
  non-live rows only for a (round, player) with no live row, the rule of
  int_team_round_state. A replayed round therefore reports the
  replay's boundaries, never the voided attempt's.

  Freeze start: the freeze_time_start pick (round 1: also
  round_start) accepts a row only at or before the picked freeze_time_end row.
  The end-of-match freeze_time_start at the round_end tick of a map's last round
  is not a boundary; without a start at or before the freeze end the freeze_start_*
  columns are NULL and so is freeze_spend (594 rows in real gold_v2 had a start
  after the end). A player row now needs a freeze end to hold a freeze start.

  Non-boundary columns of player_event_states (inventory, active_weapon,
  is_ducking/is_scoped/is_walking/is_defusing/is_planting, health/armor
  details) are intentionally NOT carried (card §9: no v2 mart consumes them).
  ============================================================================
#}

WITH player_event_states_scoped AS (
    SELECT
        pes.match_id,
        pes.map_partition,
        pes.round_num,
        pes.steam_id_64 AS player_steam_id,
        pes.event_type,
        pes.event_subtype,
        pes.event_id,
        pes.tick,
        pes.money,
        pes.equipment_value,
        pes.is_alive,
        NOT (
            COALESCE(pes.is_aborted_instance, false)
            OR COALESCE(pes.is_post_round, false)
        ) AS is_live_row
    FROM {{ source('silver_window', 'player_event_states') }} AS pes
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON pes.match_id = rs.match_id
        AND pes.map_partition = rs.map_partition
        AND pes.round_num = rs.round_num
    INNER JOIN {{ ref('int_round_capture_status') }} AS rcs
        ON pes.match_id = rcs.match_id
        AND pes.map_partition = rcs.map_partition
        AND pes.round_num = rcs.round_num
        AND rcs.has_player_event_states = true
    WHERE {{ gold_scope_predicate('pes') }}
),
player_event_states_pick AS (
    -- Rows the boundary picks may read: live rows, and the non-live rows of a
    -- (round, player) that has no live row (the rule of
    -- int_team_round_state). A replayed round keeps its aborted attempt in
    -- silver under the same round_num, and that attempt comes first by tick; a
    -- live (round, player) without a boundary-typed row reads 'missing', never
    -- the aborted attempt's boundary row. NULL flags count as live.
    SELECT
        match_id,
        map_partition,
        round_num,
        player_steam_id,
        event_type,
        event_subtype,
        event_id,
        tick,
        money,
        equipment_value,
        is_alive
    FROM (
        SELECT
            scoped.*,
            BOOL_OR(scoped.is_live_row) OVER (
                PARTITION BY scoped.match_id, scoped.map_partition, scoped.round_num, scoped.player_steam_id
            ) AS any_live_row
        FROM player_event_states_scoped AS scoped
    ) AS flagged
    WHERE is_live_row OR NOT any_live_row
),
exact_start_ranked AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        player_steam_id,
        event_id,
        tick,
        money,
        equipment_value,
        ROW_NUMBER() OVER (
            PARTITION BY match_id, map_partition, round_num, player_steam_id
            ORDER BY tick ASC, event_id ASC
        ) AS rn_start
    FROM player_event_states_pick
    WHERE (
        LOWER(COALESCE(event_type, '')) = 'round_start'
        OR LOWER(COALESCE(event_subtype, '')) = 'round_start'
    )
),
exact_end_ranked AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        player_steam_id,
        event_id,
        tick,
        money,
        equipment_value,
        is_alive,
        ROW_NUMBER() OVER (
            PARTITION BY match_id, map_partition, round_num, player_steam_id
            ORDER BY tick ASC, event_id ASC
        ) AS rn_end
    FROM player_event_states_pick
    WHERE (
        LOWER(COALESCE(event_type, '')) = 'round_end'
        OR LOWER(COALESCE(event_subtype, '')) = 'round_end'
    )
),
freeze_end_ranked AS (
    SELECT
        match_id, map_partition, round_num, player_steam_id, event_id, tick, money,
        ROW_NUMBER() OVER (
            PARTITION BY match_id, map_partition, round_num, player_steam_id
            ORDER BY tick ASC, event_id ASC
        ) AS rn_freeze_end
    FROM player_event_states_pick
    WHERE LOWER(COALESCE(event_type, '')) = 'freeze_time_end'
       OR LOWER(COALESCE(event_subtype, '')) = 'freeze_time_end'
),
freeze_start_ranked AS (
    -- Only rows at or before the picked freeze end: the end-of-match
    -- freeze_time_start that silver writes at the round_end tick of a map's last
    -- round is no boundary of the buy phase. Without a row at or before the freeze
    -- end (or without a freeze end) the freeze start is missing, NULL.
    SELECT
        c.match_id, c.map_partition, c.round_num, c.player_steam_id, c.event_id, c.tick, c.money,
        ROW_NUMBER() OVER (
            PARTITION BY c.match_id, c.map_partition, c.round_num, c.player_steam_id
            ORDER BY CASE
                WHEN LOWER(COALESCE(c.event_type, '')) = 'freeze_time_start'
                  OR LOWER(COALESCE(c.event_subtype, '')) = 'freeze_time_start' THEN 0
                ELSE 1 END,
                c.tick ASC, c.event_id ASC
        ) AS rn_freeze_start
    FROM player_event_states_pick AS c
    INNER JOIN freeze_end_ranked AS fe
        ON c.match_id = fe.match_id
        AND c.map_partition = fe.map_partition
        AND c.round_num = fe.round_num
        AND c.player_steam_id = fe.player_steam_id
        AND fe.rn_freeze_end = 1
        AND c.tick <= fe.tick
    WHERE LOWER(COALESCE(c.event_type, '')) = 'freeze_time_start'
       OR LOWER(COALESCE(c.event_subtype, '')) = 'freeze_time_start'
       OR (c.round_num = 1 AND (
            LOWER(COALESCE(c.event_type, '')) = 'round_start'
            OR LOWER(COALESCE(c.event_subtype, '')) = 'round_start'
       ))
),
player_boundary_keys AS (
    SELECT match_id, map_partition, round_num, player_steam_id FROM exact_start_ranked
    UNION
    SELECT match_id, map_partition, round_num, player_steam_id FROM exact_end_ranked
    UNION
    SELECT match_id, map_partition, round_num, player_steam_id FROM freeze_start_ranked
    UNION
    SELECT match_id, map_partition, round_num, player_steam_id FROM freeze_end_ranked
),
paired AS (
    SELECT
        k.match_id,
        k.map_partition,
        k.round_num,
        k.player_steam_id,
        s.event_id AS start_event_id,
        s.tick AS start_tick,
        s.money AS start_money,
        s.equipment_value AS start_equipment_value,
        e.event_id AS end_event_id,
        e.tick AS end_tick,
        e.money AS end_money,
        e.equipment_value AS end_equipment_value,
        e.is_alive AS is_alive_end,
        fs.event_id AS freeze_start_event_id,
        fs.tick AS freeze_start_tick,
        fs.money AS freeze_start_money,
        fe.event_id AS freeze_end_event_id,
        fe.tick AS freeze_end_tick,
        fe.money AS freeze_end_money
    FROM player_boundary_keys AS k
    LEFT JOIN (SELECT * FROM exact_start_ranked WHERE rn_start = 1) AS s
        ON k.match_id = s.match_id
        AND k.map_partition = s.map_partition
        AND k.round_num = s.round_num
        AND k.player_steam_id = s.player_steam_id
    LEFT JOIN (SELECT * FROM exact_end_ranked WHERE rn_end = 1) AS e
        ON k.match_id = e.match_id
        AND k.map_partition = e.map_partition
        AND k.round_num = e.round_num
        AND k.player_steam_id = e.player_steam_id
    LEFT JOIN (SELECT * FROM freeze_start_ranked WHERE rn_freeze_start = 1) AS fs
        ON k.match_id = fs.match_id
        AND k.map_partition = fs.map_partition
        AND k.round_num = fs.round_num
        AND k.player_steam_id = fs.player_steam_id
    LEFT JOIN (SELECT * FROM freeze_end_ranked WHERE rn_freeze_end = 1) AS fe
        ON k.match_id = fe.match_id
        AND k.map_partition = fe.map_partition
        AND k.round_num = fe.round_num
        AND k.player_steam_id = fe.player_steam_id
)

SELECT
    p.match_id,
    p.map_partition,
    p.round_num,
    p.player_steam_id,
    rs.match_date,
    CAST(p.start_money AS DOUBLE) AS start_money,
    CAST(p.start_equipment_value AS DOUBLE) AS start_equipment_value,
    CAST(p.end_money AS DOUBLE) AS end_money,
    CAST(p.end_equipment_value AS DOUBLE) AS end_equipment_value,
    CAST(p.freeze_start_money AS BIGINT) AS freeze_start_money,
    CAST(p.freeze_end_money AS BIGINT) AS freeze_end_money,
    CAST(p.freeze_start_event_id AS varchar) AS freeze_start_event_id,
    CAST(p.freeze_end_event_id AS varchar) AS freeze_end_event_id,
    p.freeze_start_tick,
    p.freeze_end_tick,
    p.is_alive_end,
    CASE
        WHEN p.start_event_id IS NOT NULL THEN 'player_event_states.round_start'
        ELSE 'player_event_states.round_start_missing'
    END AS start_state_source,
    CASE
        WHEN p.end_event_id IS NOT NULL THEN 'player_event_states.round_end'
        ELSE 'player_event_states.round_end_missing'
    END AS end_state_source,
    CAST(p.start_event_id AS varchar) AS start_state_event_id,
    CAST(p.end_event_id AS varchar) AS end_state_event_id,
    p.start_tick AS start_state_tick,
    p.end_tick AS end_state_tick,
    CASE
        WHEN p.start_event_id IS NOT NULL THEN CAST(0 AS bigint)
        ELSE CAST(NULL AS bigint)
    END AS start_state_tick_delta,
    CASE
        WHEN p.end_event_id IS NOT NULL THEN CAST(0 AS bigint)
        ELSE CAST(NULL AS bigint)
    END AS end_state_tick_delta
FROM paired AS p
INNER JOIN {{ ref('int_run_scope') }} AS rs
    ON p.match_id = rs.match_id
    AND p.map_partition = rs.map_partition
    AND p.round_num = rs.round_num
