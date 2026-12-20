{{ config(materialized='table', tags=['gold', 'dq']) }}

{#
  Count distinct maps that the shared gold exclusion keys remove because
  round_events.map_incomplete is true. This makes the intentional exclusion
  visible in the gold data-quality output without treating it as a failed test.
#}

WITH incomplete_maps AS (
    SELECT DISTINCT
        re.match_id,
        re.map_partition
    FROM {{ source('silver', 'round_events') }} AS re
    WHERE COALESCE(re.map_incomplete, FALSE)
),
shared_excluded_maps AS (
    SELECT
        keys.match_id,
        keys.map_partition
    FROM {{ ref('gold_rejected_maps_keys') }} AS keys
)
SELECT
    'map_incomplete' AS exclusion_reason,
    COUNT(*) AS excluded_map_count
FROM incomplete_maps AS incomplete
INNER JOIN shared_excluded_maps AS excluded
    ON incomplete.match_id = excluded.match_id
    AND incomplete.map_partition = excluded.map_partition
