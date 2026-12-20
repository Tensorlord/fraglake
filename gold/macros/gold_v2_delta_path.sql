{#
  Jinja mirror of gold_pipeline/duckdb_paths.py::gold_v2_delta_path().
  ================================================================
  Builds the fully-qualified s3:// path for a gold_v2 Delta table so the
  schema_contract DQ test can DESCRIBE the ON-DISK v2 Delta table — the v2
  terminal marts write to the PARALLEL prefix warehouse/gold_v2/ (never the
  frozen legacy warehouse/gold/ prefix that the sibling gold_delta_path()
  macro resolves).

  Resolution mirrors the Python helper's env-var contract exactly:
    GOLD_V2_BUCKET (optional override) -> OVH_S3_BUCKET (required, no default;
        shared object-storage contract, validated by lake_s3_bucket())
    GOLD_V2_PREFIX (default: warehouse/gold_v2)
  and matches the per-mart default `<MART>_DELTA_PATH` values the v2 python
  models compute via gold_v2_delta_path(). Per-mart *_DELTA_PATH env overrides
  are intentionally NOT consulted here (same rationale as gold_delta_path: in
  the production build those overrides are unset).
#}
{% macro gold_v2_delta_path(table_name) -%}
    {%- set bucket = env_var('GOLD_V2_BUCKET', '') | trim -%}
    {%- if bucket == '' -%}
        {%- set bucket = lake_s3_bucket() -%}
    {%- endif -%}
    {%- set prefix = env_var('GOLD_V2_PREFIX', 'warehouse/gold_v2') | trim('/') -%}
    {{- 's3://' ~ bucket ~ '/' ~ prefix ~ '/' ~ table_name -}}
{%- endmacro %}
