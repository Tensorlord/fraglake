{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_team_round_state — v2 team × round boundary-state + identity —
  the event-state fallback routing model.
  ============================================================================
  Grain: one team × round (match_id, map_partition, round_num, team_id).

  Absorbs (card §8): gold_team_round_stats_exact_team_round_base.sql
  (freeze_time_end ranking) + the three-tier routing of
  gold_team_round_stats.py:83-192 + gold_economy_round_team_round_keys.sql:94-205
  (identity candidates UNION + ROW_NUMBER dedup) + the freeze start/end exact &
  sampled selection of gold_economy_round.py:84-370 +
  gold_economy_round_{team_event_states,team_states}_scoped.sql +
  gold_economy_round_unavailable_team_rounds.sql +
  gold_team_round_stats_team_states_scoped.sql.

  Identity dedup correction: the team_states identity candidates are
  ranked with legacy team_round's capture-aware freeze priority
  (team_states_identity_scoped) — on unavailable-capture rounds the pick is the
  first tick at-or-after the freeze_end marker (legacy unavailable_fallback
  flavor), not the bare first tick of the round, which carried the stale
  pre-swap stamp at side-swap/map-start boundaries (3,194 parity rows vs frozen
  legacy; every one on an unavailable-capture match).

  priority-0 identity type filter: the priority-0 event-state
  identity candidates are restricted to freeze_time_end-typed rows — verbatim
  legacy mirror of exact_team_round_base.sql:48-51. Before this filter, ALL
  team_event_states rows of a captured round entered priority 0, so on
  map-round-1 (zero freeze_time_end rows, every event row NULL team_hltv_id)
  the tick-earliest round_start row won and stamped NULL identity (17 parity
  rows vs legacy). Rounds without freeze_time_end-typed rows now fall through
  to the priority-1 team_states pick, exactly like legacy's captured_fallback.
  Accepted parity-exactness side effect: 2 rows (match 2392068 map 3 round 13,
  teams 13447/11555) flip from v2's correct post-swap stamp to legacy's stale
  pre-swap stamp — intended; legacy's stale-stamp defect is tracked separately.
  Priority-1 team_states candidates and the freeze-priority routing on
  unavailable-capture rounds are byte-identical to before.

  ROUTING (never a date threshold — see int_round_capture_status): per boundary
  B in {freeze_start (fs_), freeze_end (fe_)} THREE labeled candidate sets are
  computed build-time and exposed side by side; the per-mart selection rules
  (card §4 table) are binding on CONSUMERS, not baked here:
    1. {b}_exact_*   — team_event_states pick: priority 0 exact boundary type,
       priority 1 round_start_fallback, ROW_NUMBER (priority, tick, event_id).
       The freeze_start pick reads only rows at or before the tick of the picked
       freeze_end row; without one it is 'team_event_states.missing'.
       Source labels: 'team_event_states.freeze_time_start' /
       'team_event_states.freeze_time_end' / 'team_event_states.round_start_fallback'
       / 'team_event_states.missing' (capture exists, no exact row)
       / 'unavailable' (no capture for the map — per int_round_capture_status).
    2. {b}_sampled_round_start_* — first team_states tick of the round
       (fact_team_round's captured-fallback flavor; tick_delta 0 by
       construction). Same values under both prefixes (card §4 set 2).
    3. {b}_sampled_freeze_* — unified sampled flavor: nearest-at-or-after the
       boundary marker (int_round_base freeze markers), else nearest-before;
       {b}_sampled_freeze_tick_delta = chosen tick - marker.

  Documented unifications (card §4, G2-visible, parity-triage items for M4.3):
  (u1) economy's bounded tick window [-32,+128] around the markers is DROPPED —
       the int picks nearest regardless of distance and exposes the tick delta;
  (u2) team_round's all-ticks-before-marker tie-break changes from
       earliest-tick-of-round to nearest-before (economy's flavor).
  Both affect only unavailable-capture rounds (pre-03-17 + the 02-27..03-16
  hole).

  Live instance first: a round replayed after an aborted attempt
  (e.g. round 13 first played without the half-time swap, then replayed
  swapped) has both instances in silver team_event_states / team_states under
  the same round_num, the aborted one flagged. Every pick of this model (the
  identity candidates, the fs/fe exact boundary picks, the sampled round-start
  and sampled freeze picks, the freeze_end marker of the identity routing)
  reads LIVE rows (neither is_aborted_instance nor is_post_round) and falls
  back to the non-live rows only for a (round, team) that has no live row at
  all - the same rule as the player side (int_player_round_identity).
  Before, the tick-earliest freeze_time_end row won and stamped
  the aborted, unswapped attempt (2391989/3, 2392065/1, 2396390/2 round 13).
  int_round_base's freeze markers read the live instance too.

  Freeze start at or before the freeze end: the freeze_start exact
  pick accepts a row only at or before the tick of the picked freeze_end row.
  Silver writes a second freeze_time_start row at the round_end tick of the LAST
  round of every map (the end-of-match freeze; its money is the round-end state).
  A last round without start rows of its own took that row, so the start lay after
  the end and freeze_spend was a wrong non-NULL value (1,183 team rows). The row is
  no boundary of the buy phase: the start reads 'team_event_states.missing' with
  NULL values, so freeze_spend and the equipment-value buy_type are NULL, as for
  any missing boundary (spec fact_economy_round.md). Upstream rounds that lack
  their start rows in silver stay a data gap.

  G2.7: unassigned team_side rows must not survive — final WHERE team IN
  ('CT','T'). Live silver probe 2026-08-18 windows: team_states and
  team_event_states carry exactly 'CT'/'T'; the filter is the guard, kept.

  Same players at both boundaries: the exact picks carry the
  alive_players of the picked row as fs_exact_alive_players /
  fe_exact_alive_players. The team money of a row is the sum over the players
  in it, so a player missing at one boundary (1,442 rounds with fewer at the
  freeze start than at the freeze end, 7 the other way) moves the difference
  by his whole money; fact_economy_round's freeze_spend is NULL unless both
  counts are present and equal. The sampled sets carry no count (they never
  feed the spend). score is not carried (card §9: no v2 consumer; score lives
  in int_round_base ct_score/t_score).
  ============================================================================
#}

WITH team_event_states_scoped AS (
    SELECT
        tes.match_id,
        tes.map_partition,
        tes.round_num,
        tes.team_id,
        tes.team,
        tes.clan_name,
        tes.team_hltv_id,
        tes.team_canonical_name,
        tes.team_identity_status,
        tes.money,
        tes.equipment_value,
        tes.alive_players,
        tes.event_id,
        tes.tick,
        tes.event_type,
        tes.event_subtype,
        NOT (
            COALESCE(tes.is_aborted_instance, false)
            OR COALESCE(tes.is_post_round, false)
        ) AS is_live_row
    FROM {{ source('silver_window', 'team_event_states') }} AS tes
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON tes.match_id = rs.match_id
        AND tes.map_partition = rs.map_partition
        AND tes.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('tes') }}
),
team_states_scoped AS (
    SELECT
        ts.match_id,
        ts.map_partition,
        ts.round_num,
        ts.team_id,
        ts.team,
        ts.clan_name,
        ts.team_hltv_id,
        ts.team_canonical_name,
        ts.team_identity_status,
        ts.money,
        ts.equipment_value,
        ts.tick,
        NOT (
            COALESCE(ts.is_aborted_instance, false)
            OR COALESCE(ts.is_post_round, false)
        ) AS is_live_row
    FROM {{ source('silver_window', 'team_states') }} AS ts
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON ts.match_id = rs.match_id
        AND ts.map_partition = rs.map_partition
        AND ts.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('ts') }}
),
team_event_states_pick AS (
    -- Rows the identity and exact boundary picks may read: live rows, and the
    -- non-live rows of a (round, team) that has no live event-state row.
    -- A live (round, team) without a boundary-typed row therefore
    -- reads 'missing' there, never the aborted attempt's boundary row.
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        team,
        clan_name,
        team_hltv_id,
        team_canonical_name,
        team_identity_status,
        money,
        equipment_value,
        alive_players,
        event_id,
        tick,
        event_type,
        event_subtype,
        is_live_row
    FROM (
        SELECT
            tes.*,
            BOOL_OR(tes.is_live_row) OVER (
                PARTITION BY tes.match_id, tes.map_partition, tes.round_num, tes.team_id
            ) AS any_live_row
        FROM team_event_states_scoped AS tes
    ) AS flagged
    WHERE is_live_row OR NOT any_live_row
),
team_states_pick AS (
    -- Rows the sampled picks may read: live rows, and the non-live rows of a
    -- (round, team) that has no live row.
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        team,
        clan_name,
        team_hltv_id,
        team_canonical_name,
        team_identity_status,
        money,
        equipment_value,
        tick,
        is_live_row
    FROM (
        SELECT
            ts.*,
            BOOL_OR(ts.is_live_row) OVER (
                PARTITION BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id
            ) AS any_live_row
        FROM team_states_scoped AS ts
    ) AS flagged
    WHERE is_live_row OR NOT any_live_row
),
capture AS (
    SELECT
        rcs.match_id,
        rcs.map_partition,
        rcs.round_num,
        rcs.event_state_capture_status,
        rcs.has_team_event_states
    FROM {{ ref('int_round_capture_status') }} AS rcs
),
freeze_end_markers_scoped AS (
    -- Raw (NULL-able) freeze_end transition markers for the identity routing:
    -- legacy team_round's freeze_end_markers flavor verbatim
    -- (gold_team_round_stats.py:71-77). Deliberately NOT
    -- int_round_base.freeze_end_tick, which COALESCEs a missing marker to the
    -- round start tick (the economy flavor) and so mis-anchors rounds with NO
    -- freeze transition events at all — legacy leaves those NULL and falls
    -- back to the bare first tick (verified: match 2390904 map 3 round 1).
    SELECT
        fe.match_id,
        fe.map_partition,
        fe.round_num,
        -- The live instance's marker; the earliest marker of any
        -- instance only when the round has no live freeze_end row.
        COALESCE(
            MIN(fe.tick) FILTER (
                WHERE NOT (
                    COALESCE(fe.is_aborted_instance, false)
                    OR COALESCE(fe.is_post_round, false)
                )
            ),
            MIN(fe.tick)
        ) AS freeze_end_tick_raw
    FROM {{ source('silver_window', 'freeze_events') }} AS fe
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON fe.match_id = rs.match_id
        AND fe.map_partition = rs.map_partition
        AND fe.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('fe') }}
      AND fe.old_is_freezetime = true
      AND fe.new_is_freezetime = false
    GROUP BY
        fe.match_id,
        fe.map_partition,
        fe.round_num
),
team_states_identity_scoped AS (
    -- Identity-only view of team_states: per-candidate freeze
    -- priority that reproduces the legacy team_round identity routing
    -- (gold_team_round_stats.py:83-192) exactly:
    --   * capture-available rounds (has_team_event_states): constant 0, so the
    --     identity ROW_NUMBER stays (priority, tick ASC) — legacy's
    --     captured_fallback flavor (first tick of round).
    --   * unavailable-capture rounds WITH a freeze_end marker: 0 for ticks
    --     at-or-after the marker, 1 before it — legacy's unavailable_fallback
    --     flavor (freeze_priority ASC, tick ASC). The bare first-tick pick used
    --     here before this fix grabbed the stale PRE-SWAP stamp from the
    --     transitional ticks at side-swap/map-start boundaries (3,194 parity
    --     rows, ALL unavailable-capture — verified on the pinned snapshot).
    --   * unavailable-capture rounds WITHOUT a freeze_end marker: all
    --     candidates priority 1 -> bare first tick, exactly like legacy.
    SELECT
        ts.*,
        CASE
            WHEN rcs.has_team_event_states THEN 0
            WHEN fem.freeze_end_tick_raw IS NOT NULL AND ts.tick >= fem.freeze_end_tick_raw THEN 0
            ELSE 1
        END AS identity_freeze_priority
    FROM team_states_scoped AS ts
    INNER JOIN capture AS rcs
        ON ts.match_id = rcs.match_id
        AND ts.map_partition = rcs.map_partition
        AND ts.round_num = rcs.round_num
    LEFT JOIN freeze_end_markers_scoped AS fem
        ON ts.match_id = fem.match_id
        AND ts.map_partition = fem.map_partition
        AND ts.round_num = fem.round_num
),
team_identity_candidates AS (
    -- Priority 0: exact event-state rows where capture is available, type-
    -- filtered to freeze_time_end-typed rows — verbatim legacy
    -- mirror of gold_team_round_stats_exact_team_round_base.sql:48-51.
    -- Without the type filter the tick-earliest team_event_states row of the
    -- round wins at priority 0, and on map-round-1 (zero freeze_time_end rows,
    -- every event row NULL team_hltv_id) that stamps NULL identity instead of
    -- falling through to the priority-1 team_states first-tick pick (legacy's
    -- captured_fallback flavor, gold_team_round_stats.py:104-134).
    SELECT
        tes.match_id,
        tes.map_partition,
        tes.round_num,
        tes.team_id,
        tes.team,
        tes.clan_name,
        tes.team_hltv_id,
        tes.team_canonical_name,
        tes.team_identity_status,
        CAST(0 AS integer) AS identity_priority,
        CAST(0 AS integer) AS identity_freeze_priority,
        CASE WHEN tes.is_live_row THEN 0 ELSE 1 END AS identity_live_priority,
        tes.tick AS identity_tick,
        CAST(tes.event_id AS varchar) AS identity_event_id
    FROM team_event_states_pick AS tes
    INNER JOIN capture AS rcs
        ON tes.match_id = rcs.match_id
        AND tes.map_partition = rcs.map_partition
        AND tes.round_num = rcs.round_num
        AND rcs.has_team_event_states = true
    WHERE (
        LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
    )

    UNION ALL

    -- Priority 1: sampled team_states fallback rows (all in-scope rounds);
    -- identity_freeze_priority routes the pick per capture availability
    -- (see team_states_identity_scoped).
    SELECT
        ts.match_id,
        ts.map_partition,
        ts.round_num,
        ts.team_id,
        ts.team,
        ts.clan_name,
        ts.team_hltv_id,
        ts.team_canonical_name,
        ts.team_identity_status,
        CAST(1 AS integer) AS identity_priority,
        ts.identity_freeze_priority,
        CASE WHEN ts.is_live_row THEN 0 ELSE 1 END AS identity_live_priority,
        ts.tick AS identity_tick,
        CAST(NULL AS varchar) AS identity_event_id
    FROM team_states_identity_scoped AS ts
),
team_identity AS (
    -- One identity row per (round, team_id); ROW_NUMBER dedup ordered by
    -- (identity_live_priority, identity_priority, identity_freeze_priority,
    -- tick, event_id). identity_live_priority is 0 for a live
    -- row, 1 for a row of an aborted instance or post-round tick: the aborted
    -- attempt of a replayed round never beats a live row of any priority.
    -- identity_freeze_priority is 0 for every priority-0 candidate
    -- (ordering there unchanged) and reproduces legacy team_round's
    -- freeze_end-anchored pick on unavailable-capture rounds, where the old
    -- bare tick-ASC pick grabbed the stale pre-swap stamp at boundary rounds.
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        team,
        clan_name,
        team_hltv_id,
        team_canonical_name,
        team_identity_status
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, round_num, team_id
                ORDER BY identity_live_priority ASC, identity_priority ASC, identity_freeze_priority ASC, identity_tick ASC, identity_event_id ASC
            ) AS rn_team
        FROM team_identity_candidates
    ) AS ranked
    WHERE rn_team = 1
),
fe_exact_candidates AS (
    -- freeze_end exact: priority 0 freeze_time_end, 1 round_start fallback.
    SELECT
        tes.match_id,
        tes.map_partition,
        tes.round_num,
        tes.team_id,
        CAST(tes.event_id AS varchar) AS event_id,
        tes.tick,
        tes.money,
        tes.equipment_value,
        tes.alive_players,
        CASE
            WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
                OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
            THEN 0
            ELSE 1
        END AS boundary_priority,
        ROW_NUMBER() OVER (
            PARTITION BY tes.match_id, tes.map_partition, tes.round_num, tes.team_id
            ORDER BY
                CASE
                    WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
                        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
                    THEN 0
                    ELSE 1
                END ASC,
                tes.tick ASC,
                tes.event_id ASC
        ) AS rn_boundary
    FROM team_event_states_pick AS tes
    INNER JOIN capture AS rcs
        ON tes.match_id = rcs.match_id
        AND tes.map_partition = rcs.map_partition
        AND tes.round_num = rcs.round_num
        AND rcs.has_team_event_states = true
    WHERE (
        LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_end'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_end'
        OR LOWER(COALESCE(tes.event_type, '')) = 'round_start'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'round_start'
    )
),
fs_exact_candidates AS (
    -- freeze_start exact: priority 0 freeze_time_start, 1 round_start fallback,
    -- only rows at or before the tick of the picked freeze end: the
    -- end-of-match freeze_time_start that silver writes at the round_end tick of a
    -- map's last round is no boundary of that round's buy phase. No row at or
    -- before the freeze end (or no freeze end at all) -> 'missing', NULL values.
    SELECT
        tes.match_id,
        tes.map_partition,
        tes.round_num,
        tes.team_id,
        CAST(tes.event_id AS varchar) AS event_id,
        tes.tick,
        tes.money,
        tes.equipment_value,
        tes.alive_players,
        CASE
            WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
                OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
            THEN 0
            ELSE 1
        END AS boundary_priority,
        ROW_NUMBER() OVER (
            PARTITION BY tes.match_id, tes.map_partition, tes.round_num, tes.team_id
            ORDER BY
                CASE
                    WHEN LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
                        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
                    THEN 0
                    ELSE 1
                END ASC,
                tes.tick ASC,
                tes.event_id ASC
        ) AS rn_boundary
    FROM team_event_states_pick AS tes
    INNER JOIN capture AS rcs
        ON tes.match_id = rcs.match_id
        AND tes.map_partition = rcs.map_partition
        AND tes.round_num = rcs.round_num
        AND rcs.has_team_event_states = true
    INNER JOIN fe_exact_candidates AS feb
        ON tes.match_id = feb.match_id
        AND tes.map_partition = feb.map_partition
        AND tes.round_num = feb.round_num
        AND tes.team_id = feb.team_id
        AND feb.rn_boundary = 1
        AND tes.tick <= feb.tick
    WHERE (
        LOWER(COALESCE(tes.event_type, '')) = 'freeze_time_start'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'freeze_time_start'
        OR LOWER(COALESCE(tes.event_type, '')) = 'round_start'
        OR LOWER(COALESCE(tes.event_subtype, '')) = 'round_start'
    )
),
fs_exact AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        CASE
            WHEN boundary_priority = 0 THEN 'team_event_states.freeze_time_start'
            ELSE 'team_event_states.round_start_fallback'
        END AS fs_exact_source,
        event_id AS fs_exact_event_id,
        tick AS fs_exact_tick,
        money AS fs_exact_money,
        equipment_value AS fs_exact_equipment_value,
        CAST(alive_players AS integer) AS fs_exact_alive_players
    FROM fs_exact_candidates
    WHERE rn_boundary = 1
),
fe_exact AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        CASE
            WHEN boundary_priority = 0 THEN 'team_event_states.freeze_time_end'
            ELSE 'team_event_states.round_start_fallback'
        END AS fe_exact_source,
        event_id AS fe_exact_event_id,
        tick AS fe_exact_tick,
        money AS fe_exact_money,
        equipment_value AS fe_exact_equipment_value,
        CAST(alive_players AS integer) AS fe_exact_alive_players
    FROM fe_exact_candidates
    WHERE rn_boundary = 1
),
sampled_round_start AS (
    -- First team_states tick of the round per (round, team_id).
    SELECT
        match_id,
        map_partition,
        round_num,
        team_id,
        tick,
        money,
        equipment_value
    FROM (
        SELECT
            ts.*,
            ROW_NUMBER() OVER (
                PARTITION BY ts.match_id, ts.map_partition, ts.round_num, ts.team_id
                ORDER BY ts.tick ASC
            ) AS rn_first
        FROM team_states_pick AS ts
    ) AS ranked
    WHERE rn_first = 1
),
fs_sampled_freeze AS (
    -- Unified sampled flavor (u1: no bounded tick window; u2: nearest-before
    -- tie-break): nearest team_states tick at-or-after the freeze_start marker,
    -- else nearest-before.
    SELECT
        rb.match_id,
        rb.map_partition,
        rb.round_num,
        ts.team_id,
        rb.freeze_start_tick AS marker_tick,
        MIN(ts.tick) FILTER (WHERE ts.tick >= rb.freeze_start_tick) AS next_tick,
        MAX(ts.tick) FILTER (WHERE ts.tick < rb.freeze_start_tick) AS prev_tick,
        arg_min(ts.money, ts.tick) FILTER (WHERE ts.tick >= rb.freeze_start_tick) AS next_money,
        arg_max(ts.money, ts.tick) FILTER (WHERE ts.tick < rb.freeze_start_tick) AS prev_money,
        arg_min(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick >= rb.freeze_start_tick) AS next_equipment_value,
        arg_max(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick < rb.freeze_start_tick) AS prev_equipment_value
    FROM {{ ref('int_round_base') }} AS rb
    INNER JOIN team_states_pick AS ts
        ON rb.match_id = ts.match_id
        AND rb.map_partition = ts.map_partition
        AND rb.round_num = ts.round_num
    GROUP BY
        rb.match_id,
        rb.map_partition,
        rb.round_num,
        ts.team_id,
        rb.freeze_start_tick
),
fe_sampled_freeze AS (
    SELECT
        rb.match_id,
        rb.map_partition,
        rb.round_num,
        ts.team_id,
        rb.freeze_end_tick AS marker_tick,
        MIN(ts.tick) FILTER (WHERE ts.tick >= rb.freeze_end_tick) AS next_tick,
        MAX(ts.tick) FILTER (WHERE ts.tick < rb.freeze_end_tick) AS prev_tick,
        arg_min(ts.money, ts.tick) FILTER (WHERE ts.tick >= rb.freeze_end_tick) AS next_money,
        arg_max(ts.money, ts.tick) FILTER (WHERE ts.tick < rb.freeze_end_tick) AS prev_money,
        arg_min(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick >= rb.freeze_end_tick) AS next_equipment_value,
        arg_max(ts.equipment_value, ts.tick) FILTER (WHERE ts.tick < rb.freeze_end_tick) AS prev_equipment_value
    FROM {{ ref('int_round_base') }} AS rb
    INNER JOIN team_states_pick AS ts
        ON rb.match_id = ts.match_id
        AND rb.map_partition = ts.map_partition
        AND rb.round_num = ts.round_num
    GROUP BY
        rb.match_id,
        rb.map_partition,
        rb.round_num,
        ts.team_id,
        rb.freeze_end_tick
)

SELECT
    ti.match_id,
    ti.map_partition,
    ti.round_num,
    ti.team_id,
    rs.match_date,
    ti.team,
    ti.clan_name,
    ti.team_hltv_id,
    ti.team_canonical_name,
    ti.team_identity_status,
    rcs.event_state_capture_status,
    -- freeze_start boundary: exact set
    CASE
        WHEN fx.fs_exact_source IS NOT NULL THEN fx.fs_exact_source
        WHEN rcs.has_team_event_states = true THEN 'team_event_states.missing'
        ELSE 'unavailable'
    END AS fs_exact_source,
    fx.fs_exact_event_id,
    fx.fs_exact_tick,
    fx.fs_exact_money,
    fx.fs_exact_equipment_value,
    fx.fs_exact_alive_players,
    -- freeze_start boundary: sampled round-start set
    srs.tick AS fs_sampled_round_start_tick,
    srs.money AS fs_sampled_round_start_money,
    srs.equipment_value AS fs_sampled_round_start_equipment_value,
    -- freeze_start boundary: unified sampled freeze set
    COALESCE(fsf.next_tick, fsf.prev_tick) AS fs_sampled_freeze_tick,
    CASE
        WHEN COALESCE(fsf.next_tick, fsf.prev_tick) IS NULL THEN CAST(NULL AS bigint)
        ELSE CAST(COALESCE(fsf.next_tick, fsf.prev_tick) - fsf.marker_tick AS bigint)
    END AS fs_sampled_freeze_tick_delta,
    COALESCE(fsf.next_money, fsf.prev_money) AS fs_sampled_freeze_money,
    COALESCE(fsf.next_equipment_value, fsf.prev_equipment_value) AS fs_sampled_freeze_equipment_value,
    -- freeze_end boundary: exact set
    CASE
        WHEN fn.fe_exact_source IS NOT NULL THEN fn.fe_exact_source
        WHEN rcs.has_team_event_states = true THEN 'team_event_states.missing'
        ELSE 'unavailable'
    END AS fe_exact_source,
    fn.fe_exact_event_id,
    fn.fe_exact_tick,
    fn.fe_exact_money,
    fn.fe_exact_equipment_value,
    fn.fe_exact_alive_players,
    -- freeze_end boundary: sampled round-start set
    srs.tick AS fe_sampled_round_start_tick,
    srs.money AS fe_sampled_round_start_money,
    srs.equipment_value AS fe_sampled_round_start_equipment_value,
    -- freeze_end boundary: unified sampled freeze set
    COALESCE(fef.next_tick, fef.prev_tick) AS fe_sampled_freeze_tick,
    CASE
        WHEN COALESCE(fef.next_tick, fef.prev_tick) IS NULL THEN CAST(NULL AS bigint)
        ELSE CAST(COALESCE(fef.next_tick, fef.prev_tick) - fef.marker_tick AS bigint)
    END AS fe_sampled_freeze_tick_delta,
    COALESCE(fef.next_money, fef.prev_money) AS fe_sampled_freeze_money,
    COALESCE(fef.next_equipment_value, fef.prev_equipment_value) AS fe_sampled_freeze_equipment_value
FROM team_identity AS ti
INNER JOIN {{ ref('int_run_scope') }} AS rs
    ON ti.match_id = rs.match_id
    AND ti.map_partition = rs.map_partition
    AND ti.round_num = rs.round_num
INNER JOIN capture AS rcs
    ON ti.match_id = rcs.match_id
    AND ti.map_partition = rcs.map_partition
    AND ti.round_num = rcs.round_num
LEFT JOIN fs_exact AS fx
    ON ti.match_id = fx.match_id
    AND ti.map_partition = fx.map_partition
    AND ti.round_num = fx.round_num
    AND ti.team_id = fx.team_id
LEFT JOIN fe_exact AS fn
    ON ti.match_id = fn.match_id
    AND ti.map_partition = fn.map_partition
    AND ti.round_num = fn.round_num
    AND ti.team_id = fn.team_id
LEFT JOIN sampled_round_start AS srs
    ON ti.match_id = srs.match_id
    AND ti.map_partition = srs.map_partition
    AND ti.round_num = srs.round_num
    AND ti.team_id = srs.team_id
LEFT JOIN fs_sampled_freeze AS fsf
    ON ti.match_id = fsf.match_id
    AND ti.map_partition = fsf.map_partition
    AND ti.round_num = fsf.round_num
    AND ti.team_id = fsf.team_id
LEFT JOIN fe_sampled_freeze AS fef
    ON ti.match_id = fef.match_id
    AND ti.map_partition = fef.map_partition
    AND ti.round_num = fef.round_num
    AND ti.team_id = fef.team_id
-- G2.7: unassigned team_side rows must not survive int_team_round_state.
WHERE ti.team IN ('CT', 'T')
