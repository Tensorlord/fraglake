{{ config(tags=['gold', 'gold_v2', 'dq'], severity='error') }}

-- A team never spends a negative amount in the freeze time: every
-- freeze_spend is NULL or >= 0. Window-scoped on the mart.
SELECT
    mart.match_id, mart.map_partition, mart.round_num, mart.team_id,
    mart.freeze_spend
FROM {{ ref('fact_economy_round') }} AS mart
WHERE {{ gold_scope_predicate_optional('mart') }}
AND mart.freeze_spend < 0
