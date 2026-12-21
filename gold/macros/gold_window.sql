{#
  The build window of a gold run.

  The driver hands the window to dbt through the process environment
  (DBT_WINDOW_START_DATE / DBT_WINDOW_END_DATE, the same variables the python
  models read through gold_pipeline.model_bootstrap), not through --vars.

  The environment is read only when dbt compiles or runs a node (`execute`),
  never while it parses the project. Parsing is therefore the same for every
  window: nothing in the saved parse (target/partial_parse.msgpack, the
  manifest) depends on a window, so one parse serves every phase and every
  window, and a window cannot survive from an earlier run into a later one.
  (--vars would force a full re-parse whenever the value changes; an env_var
  read at parse time would reparse every file that renders it.)

  Parsing renders the windowed branch of a model, as a run with --vars did: the
  parse then records the same refs, which keeps the dependency graph (and the
  tests that hang off it) the same for every window.

  A blank or unset variable means "no window": the model reads full history.
  Setting only one of the two is an error when compiling or running.

  The macros return text: a date, or an empty string for "no window". Test the
  result with `| length`, or use gold_window_is_set() as a condition.
#}

{% macro gold_window_start_date() -%}
    {%- if execute -%}{{- env_var('DBT_WINDOW_START_DATE', '') | trim -}}{%- endif -%}
{%- endmacro %}

{% macro gold_window_end_date() -%}
    {%- if execute -%}{{- env_var('DBT_WINDOW_END_DATE', '') | trim -}}{%- endif -%}
{%- endmacro %}

{#
  "true" when a window is set (always while parsing, see above), "" when neither
  date is. Only one of the two is an error, never a silent full-history read.
#}
{% macro gold_window_is_set() -%}
    {%- if not execute -%}
        true
    {%- else -%}
        {%- set has_start = gold_window_start_date() | length > 0 -%}
        {%- set has_end = gold_window_end_date() | length > 0 -%}
        {%- if has_start != has_end -%}
            {{- exceptions.raise_compiler_error('DBT_WINDOW_START_DATE and DBT_WINDOW_END_DATE must be set together') -}}
        {%- endif -%}
        {%- if has_start -%}true{%- endif -%}
    {%- endif -%}
{%- endmacro %}
