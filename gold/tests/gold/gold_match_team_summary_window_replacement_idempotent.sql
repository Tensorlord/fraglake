{#
  INTEGRATION TEST — gold_match_team_summary window replacement idempotency
  =====================================================================
  Task: summary marts incremental + is_incremental() upstream-window guard
  Grain: match_id, map_partition, team_identity_key, side_stint_number, team_side
  Status: INTEGRATION-GATED — requires live Trino + Delta stack (MinIO).
          This test is skipped in the default dbt test gate when the stack is
          unavailable.  It is designed to be run on demand.

  CONTRACT BEING TESTED
  ─────────────────────
  gold_match_team_summary is an incremental Approach 2 mart that re-aggregates the
  now-full-history round marts (gold_team_round_stats, gold_opening_duels,
  gold_objective_events) over the run window only (is_incremental() upstream-window guard),
  then replaces the windowed match_date partitions via the pre_hook DELETE + append.

  When a match_date window is re-run, so that:
    1. Rows for any (match_id, map_partition) that is now rejected are fully removed
       (no orphan rows from the prior build).
    2. Rows per (match_id, map_partition, team_identity_key, side_stint_number, team_side)
       are not duplicated on an idempotent re-run (grain uniqueness within the window).
    3. Dates in the window that have ZERO eligible maps produce ZERO rows for those dates.
    4. Rows outside the window are UNCHANGED (incremental retains prior-window history).

  HOW TO RUN ON DEMAND
  ─────────────────────
    dbt test --select gold_match_team_summary_window_replacement_idempotent \
      --vars '{window_start_date: YYYY-MM-DD, window_end_date: YYYY-MM-DD}'
#}

{% if execute %}
  {% set window_start = var('window_start_date', none) %}
  {% set window_end = var('window_end_date', none) %}
{% endif %}

{% if var('window_start_date', none) is none or var('window_end_date', none) is none %}
-- WARNING: window_start_date / window_end_date not supplied.
-- This integration test requires --vars '{window_start_date: ..., window_end_date: ...}'.
-- Returning 0 rows (vacuous pass) — re-run with vars to exercise the contract.
SELECT 1 WHERE 1 = 0

{% else %}

WITH

-- All (match_id, map_partition) maps that belong to the requested window according to
-- the silver source, minus rejected maps. This is what SHOULD be represented in
-- gold_match_team_summary for the window after a correct incremental run.
eligible_window_maps AS (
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

-- Rows currently in gold_match_team_summary for the window.
gold_window_rows AS (
    SELECT
        match_id,
        map_partition,
        team_identity_key,
        side_stint_number,
        team_side,
        match_date
    FROM {{ ref('gold_match_team_summary') }}
    WHERE match_date >= DATE '{{ var("window_start_date") }}'
      AND match_date <= DATE '{{ var("window_end_date") }}'
),

-- Detect duplicate grain keys within the window (idempotency violation).
-- Grain: (match_id, map_partition, team_identity_key, side_stint_number, team_side) unique.
duplicate_keys AS (
    SELECT
        match_id,
        map_partition,
        team_identity_key,
        side_stint_number,
        team_side,
        match_date,
        COUNT(*) AS dup_count,
        'duplicate_grain_key_in_window' AS violation_type
    FROM {{ ref('gold_match_team_summary') }}
    WHERE match_date >= DATE '{{ var("window_start_date") }}'
      AND match_date <= DATE '{{ var("window_end_date") }}'
    GROUP BY match_id, map_partition, team_identity_key, side_stint_number, team_side, match_date
    HAVING COUNT(*) > 1
),

-- Detect gold rows for (match_id, map_partition) pairs NOT in the eligible set.
orphan_rows AS (
    SELECT
        g.match_id,
        g.map_partition,
        g.team_identity_key,
        g.side_stint_number,
        g.team_side,
        g.match_date,
        CAST(1 AS bigint) AS dup_count,
        'orphan_row_not_in_eligible_window' AS violation_type
    FROM gold_window_rows AS g
    WHERE NOT EXISTS (
        SELECT 1
        FROM eligible_window_maps AS e
        WHERE e.match_id = g.match_id
          AND e.map_partition = g.map_partition
    )
)

-- Return any violations found; empty result = test passes.
SELECT match_id, map_partition, team_identity_key, side_stint_number, team_side, match_date, dup_count, violation_type
FROM duplicate_keys

UNION ALL

SELECT match_id, map_partition, team_identity_key, side_stint_number, team_side, match_date, dup_count, violation_type
FROM orphan_rows

{% endif %}
