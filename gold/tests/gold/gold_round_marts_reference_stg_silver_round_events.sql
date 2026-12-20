{% set round_grain_models = [
    'gold_player_round_stats',
    'gold_team_round_stats',
    'gold_opening_duels',
    'gold_trades',
    'gold_objective_events',
    'gold_economy_round',
    'gold_round_timeline_summary',
    'gold_damage_sources',
    'gold_utility_impact',
    'gold_weapon_usage',
    'gold_clutch_events',
] %}

WITH rounds AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        round_num
    FROM {{ source('silver', 'round_events') }}
)

{% for model_name in round_grain_models %}
SELECT DISTINCT
    '{{ model_name }}' AS model_name,
    g.match_id,
    g.map_partition,
    g.round_num
FROM {{ ref(model_name) }} AS g
LEFT JOIN rounds AS r
    ON g.match_id = r.match_id
    AND g.map_partition = r.map_partition
    AND g.round_num = r.round_num
WHERE r.match_id IS NULL
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
