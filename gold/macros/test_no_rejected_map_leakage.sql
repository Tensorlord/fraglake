{% test no_rejected_map_leakage(model, column_name=None) %}

{#
  Generic DQ test — no rejected-map leakage into gold marts.
  ============================================================
  Replaces the monolithic tests/gold/gold_no_rejected_map_leakage.sql which combined 13
  gold mart scans in one UNION ALL, causing ~222 Trino distributed-plan fragments
  (TOO_MANY_REQUESTS_FAILED).

  This test applies to ONE model at a time (via schema.yml tests: entries on each of the
  13 gold marts). Each invocation is a single gold scan ⨝ the small rejected-keys table —
  ~2-4 Trino fragments, no stage explosion.

  CONTRACT
  --------
  Returns offending (match_id, map_partition) rows from `model` that belong to a map
  rejected for any reason in gold_rejected_maps_keys. Fail-on-rows: 0 rows = PASS,
  any rows = FAIL.
  This is equivalent to the original check (the original returned COUNT > 0; this returns
  the actual offending keys, which is strictly more diagnostic for store_failures).

  DESIGN
  ------
  - EXISTS semi-join against ref('gold_rejected_maps_keys') (a materialized TABLE, not an
    inline CTE): Trino join side is ~1 fragment (single compacted file, 397 rows), not the
    16-fragment DISTINCT scan of the raw fragmented Delta table. The keys table always holds
    the FULL rejected-key set (unscoped by design — see gold_rejected_maps_keys.sql header).
  - gold_scope_predicate_optional('g') on the gold side: on windowed runs adds a
    match_date BETWEEN predicate that enables partition pruning of the gold scan;
    full-history runs emit `true` (unchanged correctness, full coverage). Windowing is
    applied here on the gold side only — NOT in the keys model.
  - column_name is accepted for generic-test signature compatibility but is unused — this
    is a table-level probe, not a column-level check.
#}

SELECT
    g.match_id,
    g.map_partition
FROM {{ model }} AS g
WHERE {{ gold_scope_predicate_optional('g') }}
  AND EXISTS (
      SELECT 1
      FROM {{ ref('gold_rejected_maps_keys') }} AS rm
      WHERE rm.match_id    = g.match_id
        AND rm.map_partition = g.map_partition
  )

{% endtest %}
