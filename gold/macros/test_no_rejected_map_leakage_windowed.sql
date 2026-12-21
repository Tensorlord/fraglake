{% test no_rejected_map_leakage_windowed(model, column_name=None) %}

{#
  Generic DQ test — no rejected-map leakage into a gold_v2 model.
  ================================================================
  Returns the (match_id, map_partition) rows of `model` that belong to a map in the
  window's int_rejected_map_keys. Fail-on-rows: 0 rows = PASS.

  Both sides are window-scoped: the key set holds the rejected maps of the window
  (every map has one match_date), and the gold side carries the same predicate, so a
  row is compared with exactly the keys that can match it. A run without a window
  does not build int_rejected_map_keys, so this test needs the window.

  The legacy marts keep no_rejected_map_leakage, which reads the unwindowed
  gold_rejected_maps_keys.

  column_name is accepted for generic-test signature compatibility but is unused: this
  is a table-level probe, not a column-level check.
#}

SELECT
    g.match_id,
    g.map_partition
FROM {{ model }} AS g
WHERE {{ gold_scope_predicate('g') }}
  AND EXISTS (
      SELECT 1
      FROM {{ ref('int_rejected_map_keys') }} AS rm
      WHERE rm.match_id = g.match_id
        AND rm.map_partition = g.map_partition
  )

{% endtest %}
