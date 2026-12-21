{#
  Window-scoped generic DQ tests for the gold_v2 int intermediates
  (specs/int_intermediates.md §6).

  Every v2 DQ test MUST be window-scoped (specs/_crosscutting.md DQ
  conventions): unwindowed tests compile to full-history scans. These three
  generic tests wrap the standard not_null / unique-combination /
  accepted_values checks in gold_scope_predicate_optional() — windowed runs
  (DBT_WINDOW_START_DATE / DBT_WINDOW_END_DATE set) prune to the window; a
  run without a window emits `true` (full history over the window-local table, safe
  because the ints are windowed rebuilds). All v2 ints carry match_date, which
  is the predicate column.

  No dbt packages exist in this project (no packages.yml) — this follows the
  existing custom-macro convention (test_no_rejected_map_leakage.sql,
  test_schema_contract.sql) instead of dbt_utils.
#}

{% test not_null_windowed(model, column_name) %}

SELECT
    {{ column_name }}
FROM {{ model }}
WHERE {{ gold_scope_predicate_optional() }}
    AND {{ column_name }} IS NULL

{% endtest %}


{% test unique_combination_windowed(model, column_names) %}

SELECT
    {{ column_names | join(', ') }},
    COUNT(*) AS duplicate_count
FROM {{ model }}
WHERE {{ gold_scope_predicate_optional() }}
GROUP BY {{ column_names | join(', ') }}
HAVING COUNT(*) > 1

{% endtest %}


{% test accepted_values_windowed(model, column_name, values) %}

SELECT DISTINCT
    {{ column_name }} AS offending_value
FROM {{ model }}
WHERE {{ gold_scope_predicate_optional() }}
    AND {{ column_name }} IS NOT NULL
    AND {{ column_name }} NOT IN ('{{ values | join("', '") }}')

{% endtest %}


{% test identity_canonical_coverage_windowed(model, column_name, nonnull_floor, dangling_ceiling, dim_ref, dim_key) %}

{#
  Window-scoped v2 variant of test_identity_canonical_coverage.sql.
  Identical rate semantics (null rate <= 100 - nonnull_floor;
  dangling rate <= dangling_ceiling; 0 rows = PASS), with two deliberate v2
  deltas:
    * the measured population is window-scoped via
      gold_scope_predicate_optional() (every v2 DQ test MUST be window-scoped
      — specs/_crosscutting.md DQ conventions; the legacy macro scans full
      history and stays untouched for the frozen legacy suite);
    * dim_ref points at the gold_v2 platform_pg dim mirrors
      (platform_pg_dim_players / platform_pg_dim_team), NOT the legacy dim_players /
      dim_team dbt models — ref'ing the legacy models would pull them into
      the +tag:gold_v2 ancestor selection and rebuild them into the FROZEN
      warehouse/gold/ prefix.
  Thresholds are rates-only, re-derived from measured v2 builds with a 5pp
  margin (never the legacy literals — spec card DQ sections).
#}

WITH scoped_rows AS (
    SELECT {{ column_name }} AS identity_id
    FROM {{ model }}
    WHERE {{ gold_scope_predicate_optional() }}
),
coverage_metrics AS (
    SELECT
        COUNT(*) AS total_rows,
        SUM(CASE WHEN identity_id IS NULL THEN 1 ELSE 0 END) AS null_rows
    FROM scoped_rows
),
dangling_metrics AS (
    SELECT COUNT(*) AS dangling_rows
    FROM scoped_rows AS m
    LEFT JOIN {{ ref(dim_ref) }} AS d
        ON m.identity_id = d.{{ dim_key }}
    WHERE m.identity_id IS NOT NULL
      AND d.{{ dim_key }} IS NULL
)
SELECT
    cm.total_rows,
    cm.null_rows,
    CAST(cm.null_rows AS DOUBLE) * 100.0 / NULLIF(cm.total_rows, 0) AS null_pct,
    {{ nonnull_floor }} AS nonnull_floor,
    dr.dangling_rows,
    CAST(dr.dangling_rows AS DOUBLE) * 100.0 / NULLIF(cm.total_rows, 0) AS dangling_pct,
    {{ dangling_ceiling }} AS dangling_ceiling,
    '{{ column_name }}' AS identity_column,
    '{{ dim_ref }}' AS dim_ref_name
FROM coverage_metrics AS cm
CROSS JOIN dangling_metrics AS dr
WHERE CAST(cm.null_rows AS DOUBLE) * 100.0 / NULLIF(cm.total_rows, 0) > (100.0 - {{ nonnull_floor }})
   OR CAST(dr.dangling_rows AS DOUBLE) * 100.0 / NULLIF(cm.total_rows, 0) > {{ dangling_ceiling }}

{% endtest %}


{% test mnar_null_rate_monitor_windowed(model, column_name, warn_ceiling) %}

{#
  Window-scoped MNAR coverage monitor (fact_trade card §6 +
  specs/_crosscutting.md known structural caveats).

  Measures the in-window NULL rate (%) of `column_name` — for
  int_kills_clean.round_time_from_freeze_end this IS the
  excluded-from-trade-pairing population share (both NOT-NULL join clauses in
  the fact_trade pair self-join). The missingness is MNAR (concentrated in
  early event coverage), so a window-over-window spike is a coverage-regression
  SIGNAL, not a DQ failure.

  Fail-on-rows shape (0 rows = PASS): the query returns ONE report row
  (total/null counts + the measured rate + the ceiling) only when the measured
  rate exceeds `warn_ceiling`. Wire it with `config: {severity: warn}` so a
  breach surfaces as a dbt WARN — monitor-only, never a hard fail. 0 in-window
  rows emits nothing (vacuous-by-absence is correct here: there is no pairing
  population to monitor).
#}

WITH scoped AS (
    SELECT {{ column_name }} AS monitored_value
    FROM {{ model }}
    WHERE {{ gold_scope_predicate_optional() }}
)
SELECT
    COUNT(*) AS total_rows,
    SUM(CASE WHEN monitored_value IS NULL THEN 1 ELSE 0 END) AS null_rows,
    CAST(SUM(CASE WHEN monitored_value IS NULL THEN 1 ELSE 0 END) AS DOUBLE) * 100.0
        / NULLIF(COUNT(*), 0) AS null_pct,
    {{ warn_ceiling }} AS warn_ceiling,
    '{{ column_name }}' AS monitored_column
FROM scoped
HAVING CAST(SUM(CASE WHEN monitored_value IS NULL THEN 1 ELSE 0 END) AS DOUBLE) * 100.0
        / NULLIF(COUNT(*), 0) > {{ warn_ceiling }}

{% endtest %}


{% test no_rows_where_windowed(model, predicate) %}

{#
  Window-scoped consistency invariant: fails when any in-window
  row satisfies `predicate` (the predicate expresses a VIOLATION, e.g.
  "kast_round <> greatest(has_kill, has_assist, survived, got_traded)").
  Used for the spec cards' cross-column consistency DQ where no generic
  not_null/accepted_values shape fits.
#}

SELECT
    1 AS violation_marker
FROM {{ model }}
WHERE {{ gold_scope_predicate_optional() }}
    AND ({{ predicate }})

{% endtest %}


{% test distinct_values_per_group_windowed(model, column_name, group_by, expected_count=none) %}

{#
  Window-scoped group cardinality invariant: fails for every group
  of `group_by` whose number of DISTINCT `column_name` values (NULL counts as
  a value) differs from `expected_count`. When `expected_count` is omitted the
  expectation is the group's row count, i.e. "no two rows of the group share a
  value" (used for the round-level team_identity_key collision check, which
  must tolerate the few rounds whose source has a single team row). The window
  is a match_date window and a map lies wholly inside one window (match_date is
  a per-map attribute in silver), so map-level groups are never cut by the
  window edge.
#}

SELECT
    {{ group_by | join(', ') }},
    COUNT(*) AS row_count,
    COUNT(DISTINCT COALESCE(CAST({{ column_name }} AS VARCHAR), '<NULL>')) AS distinct_values
FROM {{ model }}
WHERE {{ gold_scope_predicate_optional() }}
GROUP BY {{ group_by | join(', ') }}
HAVING COUNT(DISTINCT COALESCE(CAST({{ column_name }} AS VARCHAR), '<NULL>'))
    <> {{ expected_count if expected_count is not none else 'COUNT(*)' }}

{% endtest %}
