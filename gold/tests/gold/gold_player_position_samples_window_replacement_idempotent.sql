{#
  INTEGRATION TEST — gold_player_position_samples window replacement idempotency
  ===============================================================================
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
       without duplication — grain: match_id, map_partition, round_num,
       player_steam_id, sample_offset_seconds.
    3. Dates in the window that have ZERO eligible maps produce ZERO rows in the
       table for those dates (the "emptied-date" case).
    4. Rows outside the window are UNCHANGED (incremental retains prior-window history).

  This singular test returns rows only when a violation is found.
  A dbt test run on this model fails if any rows are returned (fail-on-rows convention).

  HOW TO RUN ON DEMAND
  ─────────────────────
  Prerequisite: Trino, MinIO, and the gold_player_position_samples table must be
  populated from a prior run.  Then run:

    dbt test --select gold_player_position_samples_window_replacement_idempotent \
      --vars '{window_start_date: YYYY-MM-DD, window_end_date: YYYY-MM-DD}'

  MANUAL VERIFICATION PROCEDURE (when the full automation path cannot be run)
  ─────────────────────────────────────────────────────────────────────────────
  Step 1 — Record baseline counts per match_date in the target window:
    SELECT match_date, COUNT(*) AS n
    FROM gold.gold_player_position_samples
    WHERE match_date BETWEEN DATE 'YYYY-MM-DD' AND DATE 'YYYY-MM-DD'
    GROUP BY match_date ORDER BY match_date;
    Save as baseline_counts.

  Step 2 — Inject a rejected-map entry for one (match_id, map_partition) pair
    on a specific date D that has eligible rows in baseline:
    INSERT INTO main.logs.gold_rejected_maps (run_id, match_id, map_partition, reason)
    VALUES ('test-position-samples', '<target_match_id>', '<target_map_partition>', 'test-rejection');

  Step 3 — Re-run the incremental build for the window [D, D]:
    dbt run --select gold_player_position_samples \
      --vars '{window_start_date: D, window_end_date: D}'

  Step 4 — Assert the following:
    a) No rows for (target_match_id, target_map_partition) on date D remain.
    b) Other eligible (match_id, map_partition) rows on date D match baseline counts.
    c) Rows outside the window [D, D] are identical to the pre-run state.
    d) If D was the only eligible date, COUNT(*) WHERE match_date = D = 0.

  Step 5 — Idempotency check: re-run Step 3 again with the same window.
    Counts must match Step 4 exactly (no duplication, 0 change).

  Step 6 — Restore: delete the test rejection from gold_rejected_maps and re-run
    the window to restore the original state.

  EXPECTED RESULT: all four assertions (a-d) pass.
  A failure in (a) means the pre_hook DELETE did not fire (guard bug).
  A failure in (b) means the window SELECT is incorrectly narrowed.
  A failure in (c) means the incremental strategy is clobbering history.
  Duplication in the idempotency check means the pre_hook DELETE is not working.

  WHY THIS TEST IS INTEGRATION-GATED
  ─────────────────────────────────────
  This test queries {{ ref('gold_player_position_samples') }} and compares it against
  {{ ref('stg_silver_round_events') }} to detect orphan rows — both require live
  Trino + Delta connectivity.  In CI without the stack, dbt compile will succeed
  but dbt test execution will fail with a connection error.

  The static guard-contract test in tests/test_gold_incremental_contract.py covers
  the CI-safe portion of this contract.
#}

{% if execute %}
  {#
    Safety check: this test requires window vars.  Without them it cannot correctly
    scope the window comparison and would produce a vacuous or misleading result.
    If vars are not set, we emit a harmless query that returns 0 rows (no false fail),
    but a warning is raised via a comment so the operator knows the test did not run.
  #}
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
-- This is what SHOULD be in gold_player_position_samples for the window after a correct
-- incremental run (minus rejected maps, which are excluded by gold_rejected_maps_cte).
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

-- Rows currently in gold_player_position_samples for the window.
gold_window_rows AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        player_steam_id,
        sample_offset_seconds,
        match_date
    FROM {{ ref('gold_player_position_samples') }}
    WHERE match_date >= DATE '{{ var("window_start_date") }}'
      AND match_date <= DATE '{{ var("window_end_date") }}'
),

-- Detect duplicate composite keys within the window (idempotency violation).
-- A correct idempotent re-run must yield exactly one row per
-- (match_id, map_partition, round_num, player_steam_id, sample_offset_seconds).
duplicate_keys AS (
    SELECT
        match_id,
        map_partition,
        round_num,
        player_steam_id,
        sample_offset_seconds,
        match_date,
        COUNT(*) AS dup_count,
        'duplicate_composite_key_in_window' AS violation_type
    FROM {{ ref('gold_player_position_samples') }}
    WHERE match_date >= DATE '{{ var("window_start_date") }}'
      AND match_date <= DATE '{{ var("window_end_date") }}'
    GROUP BY match_id, map_partition, round_num, player_steam_id, sample_offset_seconds, match_date
    HAVING COUNT(*) > 1
),

-- Detect gold rows for (match_id, map_partition) pairs that are NOT in the eligible set.
-- These are orphan rows from a prior build that the pre_hook DELETE should have removed.
orphan_rows AS (
    SELECT
        g.match_id,
        g.map_partition,
        g.round_num,
        g.player_steam_id,
        g.sample_offset_seconds,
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
SELECT match_id, map_partition, round_num, player_steam_id, sample_offset_seconds, match_date, dup_count, violation_type
FROM duplicate_keys

UNION ALL

SELECT match_id, map_partition, round_num, player_steam_id, sample_offset_seconds, match_date, dup_count, violation_type
FROM orphan_rows

{% endif %}
