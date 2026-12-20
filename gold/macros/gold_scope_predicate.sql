{% macro _gold_sql_literal(value) -%}
    {%- if value is number -%}
        {{ value }}
    {%- else -%}
        '{{ value | string | replace("'", "''") }}'
    {%- endif -%}
{%- endmacro %}

{% macro gold_scope_predicate(alias=None) -%}
    {%- set column_prefix = '' -%}
    {%- if alias is not none and (alias | string | trim) != '' -%}
        {%- set column_prefix = (alias | string | trim) ~ '.' -%}
    {%- endif -%}
    {%- set window_start_date = var('window_start_date') -%}
    {%- set window_end_date = var('window_end_date') -%}
    {%- set match_id = var('match_id', none) -%}
    {%- set map_partition = var('map_partition', none) -%}
(
    {{ column_prefix }}match_date >= DATE '{{ window_start_date | string | replace("'", "''") }}'
    AND {{ column_prefix }}match_date <= DATE '{{ window_end_date | string | replace("'", "''") }}'
    {%- if match_id is not none and (match_id | string | length) > 0 %}
    AND {{ column_prefix }}match_id = {{ _gold_sql_literal(match_id) }}
    {%- endif %}
    {%- if map_partition is not none and (map_partition | string | length) > 0 %}
    AND {{ column_prefix }}map_partition = {{ _gold_sql_literal(map_partition) }}
    {%- endif %}
)
{%- endmacro %}
