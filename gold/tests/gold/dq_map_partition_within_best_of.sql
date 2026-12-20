{{ config(tags=['gold', 'gold_v2', 'dq'], severity='error') }}

SELECT DISTINCT
    metadata.match_id, metadata.map_partition, matches.best_of
FROM {{ source('silver', 'match_metadata') }} AS metadata
INNER JOIN {{ ref('platform_pg_dim_matches') }} AS matches
    ON metadata.match_id = matches.hltv_match_id
WHERE metadata.map_partition > matches.best_of
