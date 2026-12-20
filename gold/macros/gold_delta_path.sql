{#
  Jinja mirror of gold_pipeline/duckdb_paths.py::gold_delta_path().
  ================================================================
  Builds the fully-qualified s3:// path for a gold Delta table so tests /
  macros can introspect the ON-DISK Delta table (what consumers actually read
  via Trino/Evidence and CS_ML), rather than a dbt in-memory relation.

  Resolution mirrors the Python helper's env-var contract exactly:
    OVH_S3_BUCKET  (required, no default; shared object-storage contract;
                    a missing or blank value fails naming the variable)
    GOLD_PREFIX    (default: warehouse/gold; same name and default as
                    gold_pipeline/duckdb_paths.gold_prefix())
  so the result equals the python models' write target
  (s3://<OVH_S3_BUCKET>/warehouse/gold/<table_name>). The
  per-mart `*_DELTA_PATH` env OVERRIDES used by the models are intentionally NOT
  consulted here: in the production build those overrides are unset, so this
  reconstruction equals the real write target. When a caller needs a non-default
  path (e.g. an isolated proof against a scratch prefix), pass an explicit
  `delta_path` argument to the schema_contract test instead.
#}
{% macro gold_delta_path(table_name) -%}
    {%- set bucket = lake_s3_bucket() -%}
    {%- set prefix = env_var('GOLD_PREFIX', 'warehouse/gold') | trim('/') -%}
    {{- 's3://' ~ bucket ~ '/' ~ prefix ~ '/' ~ table_name -}}
{%- endmacro %}
