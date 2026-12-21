{{ config(tags=['gold_v2', 'dq'], severity='error') }}

-- The maps of the window whose partition is above the best_of of their match. Reads the window
-- slice of silver the run prefetched (silver_window) and requires the window, like the other
-- gold_v2 queries over silver: every window of the chain is checked, so history is covered
-- by the windows, and a run without a window fails instead of reading another window's slice.

SELECT DISTINCT
    metadata.match_id, metadata.map_partition, matches.best_of
FROM {{ source('silver_window', 'match_metadata') }} AS metadata
INNER JOIN {{ ref('platform_pg_dim_matches') }} AS matches
    ON metadata.match_id = matches.hltv_match_id
WHERE {{ gold_scope_predicate('metadata') }}
    AND metadata.map_partition > matches.best_of
