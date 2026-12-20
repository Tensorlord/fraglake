{#
  Full-history-safe wrapper around gold_scope_predicate. Emits the windowed
  match_date predicate when window vars are supplied (per-window runs), else
  `true` so the same SQL runs over full history (e.g. the rebuild's final
  `dbt test --select +tag:gold`, which passes no vars). Mirrors the guard in
  the staging views (stg_silver_player_states).
  Use ONLY in tests / full-history-safe relations — NOT in the incremental
  marts, whose pre_hooks intentionally require window vars.
#}
{% macro gold_scope_predicate_optional(alias=None) -%}
    {%- if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
        {{ gold_scope_predicate(alias) }}
    {%- else -%}
        true
    {%- endif -%}
{%- endmacro %}
