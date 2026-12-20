{% set clan_identity_checks = [
    ('gold_team_round_stats', 'team_clan_name'),
    ('gold_player_round_stats', 'player_clan_name'),
    ('gold_economy_round', 'clan_name'),
    ('gold_match_team_summary', 'team_clan_name'),
    ('gold_match_player_summary', 'player_clan_name'),
] %}

WITH blank_identity AS (
{% for model_name, column_name in clan_identity_checks %}
    SELECT
        '{{ model_name }}' AS model_name,
        '{{ column_name }}' AS column_name,
        COUNT(*) AS blank_row_count
    FROM {{ ref(model_name) }}
    WHERE {{ column_name }} IS NULL
        OR TRIM(CAST({{ column_name }} AS varchar)) = ''
{% if not loop.last %}
    UNION ALL
{% endif %}
{% endfor %}
)

SELECT
    model_name,
    column_name,
    blank_row_count
FROM blank_identity
WHERE blank_row_count > 0
