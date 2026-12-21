{#
  Full-history-safe wrapper around gold_scope_predicate. Emits the windowed
  match_date predicate when the window is set (per-window runs, see
  gold_window.sql), else `true` so the same SQL runs over full history (e.g. the
  rebuild's final `dbt test --select +tag:gold`, which sets no window). Mirrors the guard in
  the staging views (stg_silver_player_states).
  Use ONLY in tests / full-history-safe relations — NOT in the incremental
  marts, which intentionally require the window.
#}
{% macro gold_scope_predicate_optional(alias=None) -%}
    {%- if gold_window_is_set() -%}
        {{ gold_scope_predicate(alias) }}
    {%- else -%}
        true
    {%- endif -%}
{%- endmacro %}
