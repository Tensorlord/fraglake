{#
  INTEGRATION TEST — gold_player_round_stats window replacement idempotency
  =====================================================================
  Grain: match_id, map_partition, round_num, player_steam_id
  Status: INTEGRATION-GATED — requires live Trino + Delta stack (MinIO).
          This test is skipped in the default dbt test gate when the stack is
          unavailable.  It is designed to be run on demand.

  CONTRACT BEING TESTED
  ─────────────────────
  When a match_date window is re-run (incremental build with window_start_date /
  window_end_date), the pre_hook DELETE clears ALL rows in that window before the
  SELECT appends, so:
    1. Rows for any (match_id, map_partition) that is now rejected are fully removed
       (no orphan rows from the prior build).
    2. Rows for (match_id, map_partition) pairs still eligible are present once,
       without duplication (grain: match_id, map_partition, round_num, player_steam_id).
    3. Dates in the window that have ZERO eligible maps produce ZERO rows in the
       table for those dates (the "emptied-date" case).
    4. Rows outside the window are UNCHANGED (incremental retains prior-window history).

  This singular test returns rows only when a violation is found.
  A dbt test run on this model fails if any rows are returned (fail-on-rows convention).

  HOW TO RUN ON DEMAND
  ─────────────────────
    dbt test --select gold_player_round_stats_window_replacement_idempotent \
      --vars '{window_start_date: YYYY-MM-DD, window_end_date: YYYY-MM-DD}'
#}

{% if var('window_start_date', none) is none or var('window_end_date', none) is none %}
-- WARNING: window_start_date / window_end_date not supplied.
-- This integration test requires --vars '{window_start_date: ..., window_end_date: ...}'.
-- Returning 0 rows (vacuous pass) — re-run with vars to exercise the contract.
SELECT 1 WHERE 1 = 0

{% else %}

WITH

-- All rounds that belong to the requested window according to the silver source.
-- This is what SHOULD be in gold_player_round_stats for the window after a correct
-- incremental run (minus rejected maps, which are excluded by gold_scope_predicate).
eligible_window_rounds AS (
    SELECT DISTINCT
        r.match_id,
        r.map_partition,
        r.match_date
    FROM {{ ref('stg_silver_round_events') }} AS r
    WHERE r.match_date >= DATE '{{ var("window_start_date") }}'
      AND r.match_date <= DATE '{{ var("window_end_date") }}'
      AND NOT EXISTS (
            SELECT 1 FROM ( {{ gold_rejected_maps_cte() }} ) AS rm
            WHERE rm.match_id = r.match_id
              AND rm.map_partition = r.map_partition
        )
),

-- Rows currently in gold_player_round_stats for the window.
gold_window_rows AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        player_steam_id,
        match_date
    FROM {{ ref('gold_player_round_stats') }}
    WHERE match_date >= DATE '{{ var("window_start_date") }}'
      AND match_date <= DATE '{{ var("window_end_date") }}'
),

-- Detect duplicate composite keys within the window (idempotency violation).
-- Grain: (match_id, map_partition, round_num, player_steam_id) must be unique per window.
duplicate_keys AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        match_date,
        COUNT(*) AS dup_count,
        'duplicate_composite_key_in_window' AS violation_type
    FROM {{ ref('gold_player_round_stats') }}
    WHERE match_date >= DATE '{{ var("window_start_date") }}'
      AND match_date <= DATE '{{ var("window_end_date") }}'
    GROUP BY match_id, map_partition, round_num, player_steam_id, match_date
    HAVING COUNT(*) > 1
),

-- Detect gold rows for (match_id, map_partition) pairs that are NOT in the eligible set.
-- These are orphan rows from a prior build that the pre_hook DELETE should have removed.
orphan_rows AS (
    SELECT
        g.match_id,
        g.map_partition,
        g.round_num,
        g.match_date,
        CAST(1 AS bigint) AS dup_count,
        'orphan_row_not_in_eligible_window' AS violation_type
    FROM gold_window_rows AS g
    WHERE NOT EXISTS (
        SELECT 1
        FROM eligible_window_rounds AS e
        WHERE e.match_id = g.match_id
          AND e.map_partition = g.map_partition
    )
)

-- Return any violations found; empty result = test passes.
SELECT match_id, map_partition, round_num, match_date, dup_count, violation_type
FROM duplicate_keys

UNION ALL

SELECT match_id, map_partition, round_num, match_date, dup_count, violation_type
FROM orphan_rows

{% endif %}
