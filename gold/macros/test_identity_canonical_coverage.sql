{% test identity_canonical_coverage(model, column_name, nonnull_floor, dangling_ceiling, dim_ref, dim_key, row_scope=none) %}

{#
  Generic DQ test — canonical identity coverage above threshold.
  ==============================================================
  Assert, for one canonical identity id column of one gold mart:
    * null rate   <= 100 - nonnull_floor   (i.e. non-null rate >= theta_nonnull);
    * dangling rate <= dangling_ceiling    (non-null ids that miss the dim join).
  Thresholds are instantiated per mart/column from
  gold/docs/reports/identity_coverage_report.md §6 (theta_nonnull = measured
  resolvable fraction - 5pp MARGIN; theta_dangling = measured dangling + 5pp
  MARGIN). RATES ONLY — never exact-row-count pinning (report §6 rationale 2):
  dataset growth scales numerator and denominator together.

  row_scope (optional): a raw SQL predicate narrowing the measured population.
  Used where the id column is meaningful only on a row subset — e.g. the
  objective-event actor ids exist only on attempted rows (report §3 Q19 and
  Section B measure planting/defusing clan on "attempted rows only"); measuring
  the whole mart would drown the signal in rows where no attempt occurred.

  Direction/bound semantics: 0 rows returned = PASS; any rows = FAIL (severity is
  the caller's choice; the schema_*.yml instantiations default to error so a
  sustained identity-resolution regression hard-blocks, matching the raw-leak gates).

  A boundary-safe design point: because thresholds carry a 5pp MARGIN, floating
  point rounding at the comparison cannot flip a result near the bound.
#}

WITH scoped_rows AS (
    SELECT {{ column_name }} AS identity_id
    FROM {{ model }}
    {% if row_scope %}
    WHERE {{ row_scope }}
    {% endif %}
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
