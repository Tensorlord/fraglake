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
    {%- set window_start_date = gold_window_start_date() -%}
    {%- set window_end_date = gold_window_end_date() -%}
    {%- if execute and (window_start_date | length == 0 or window_end_date | length == 0) -%}
        {{- exceptions.raise_compiler_error('gold_scope_predicate requires DBT_WINDOW_START_DATE and DBT_WINDOW_END_DATE') -}}
    {%- endif -%}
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
