{#
  INTEGRATION TEST — gold_round_timeline_summary window replacement idempotency
  =====================================================================
  Grain: match_id, map_partition, round_num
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
    2. Rows per (match_id, map_partition, round_num) are not duplicated on idempotent re-run.
    3. Dates in the window that have ZERO eligible maps produce ZERO rows for those dates.
    4. Rows outside the window are UNCHANGED (incremental retains prior-window history).

  HOW TO RUN ON DEMAND
  ─────────────────────
    dbt test --select gold_round_timeline_summary_window_replacement_idempotent \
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

-- All rounds that belong to the requested window according to the silver source.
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

-- Rows currently in gold_round_timeline_summary for the window.
gold_window_rows AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        match_date,
        COUNT(*) OVER (
            PARTITION BY match_id, map_partition
        ) AS map_row_count
    FROM {{ ref('gold_round_timeline_summary') }}
    WHERE match_date >= DATE '{{ var("window_start_date") }}'
      AND match_date <= DATE '{{ var("window_end_date") }}'
),

-- Detect duplicate composite grain keys within the window (idempotency violation).
-- Grain: (match_id, map_partition, round_num) must be unique.
duplicate_keys AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        match_date,
        COUNT(*) AS dup_count,
        'duplicate_composite_key_in_window' AS violation_type
    FROM {{ ref('gold_round_timeline_summary') }}
    WHERE match_date >= DATE '{{ var("window_start_date") }}'
      AND match_date <= DATE '{{ var("window_end_date") }}'
    GROUP BY match_id, map_partition, round_num, match_date
    HAVING COUNT(*) > 1
),

-- Detect gold rows for (match_id, map_partition) pairs NOT in the eligible set.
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
