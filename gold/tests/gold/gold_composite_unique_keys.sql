{% set unique_key_tests = [
    {'model': 'gold_player_round_stats', 'columns': ['match_id', 'map_partition', 'round_num', 'player_steam_id']},
    {'model': 'gold_team_round_stats', 'columns': ['match_id', 'map_partition', 'round_num', 'team_id']},
    {'model': 'gold_opening_duels', 'columns': ['match_id', 'map_partition', 'round_num']},
    {'model': 'gold_trades', 'columns': ['trade_event_key', 'death_event_key']},
    {'model': 'gold_objective_events', 'columns': ['match_id', 'map_partition', 'round_num']},
    {'model': 'gold_economy_round', 'columns': ['match_id', 'map_partition', 'round_num', 'team_id']},
    {'model': 'gold_player_position_samples', 'columns': ['match_id', 'map_partition', 'round_num', 'player_steam_id', 'sample_offset_seconds']},
    {'model': 'gold_round_timeline_summary', 'columns': ['match_id', 'map_partition', 'round_num']},
    {'model': 'gold_damage_sources', 'columns': ['match_id', 'map_partition', 'round_num', 'player_steam_id', 'weapon', 'weapon_class_name']},
    {'model': 'gold_utility_impact', 'columns': ['match_id', 'map_partition', 'round_num', 'player_steam_id']},
    {'model': 'gold_weapon_usage', 'columns': ['match_id', 'map_partition', 'round_num', 'player_steam_id', 'weapon', 'weapon_class_name']},
    {'model': 'gold_clutch_events', 'columns': ['match_id', 'map_partition', 'round_num', 'player_steam_id']},
    {'model': 'gold_match_player_summary', 'columns': ['match_id', 'map_partition', 'player_steam_id']},
    {'model': 'gold_match_team_summary', 'columns': ['match_id', 'map_partition', 'team_identity_key', 'side_stint_number', 'team_side']},
    {'model': 'gold_player_position_coverage', 'columns': ['team_hltv_id', 'player_steam_id', 'map_name', 'side', 'place']},
    {'model': 'gold_player_position_density', 'columns': ['team_hltv_id', 'player_steam_id', 'map_name', 'side', 'match_date', 'x_bin', 'y_bin']},
    {'model': 'gold_player_position_density_total', 'columns': ['team_hltv_id', 'player_steam_id', 'map_name', 'side', 'x_bin', 'y_bin']},
] %}

{% for unique_key_test in unique_key_tests %}
SELECT
    '{{ unique_key_test.model }}' AS model_name,
    '{{ unique_key_test.columns | join(",") }}' AS key_columns,
    CONCAT_WS(
        '|'
        {%- for column in unique_key_test.columns -%}
        , COALESCE(CAST({{ column }} AS varchar), '__dbt_null__')
        {%- endfor -%}
    ) AS key_values,
    COUNT(*) AS duplicate_count
FROM {{ ref(unique_key_test.model) }}
GROUP BY
    {%- for column in unique_key_test.columns %}
    {{ column }}{% if not loop.last %},{% endif %}
    {%- endfor %}
HAVING COUNT(*) > 1
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
