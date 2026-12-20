{#
  OVH object-storage contract, dbt side (docs/development.md#configuration-and-secrets).
  ============================================================================
  dbt cannot import cs_platform_common.lake_access, so the two values the dbt
  project derives from the contract are validated here, by the same rules:

    lake_s3_bucket()         OVH_S3_BUCKET, required, not blank; surrounding whitespace is
                             stripped, then 3-63 characters of a-z 0-9 . - starting and ending
                             with a letter or digit (lake_access.settings._BUCKET_RE).
    lake_s3_endpoint_host()  the bare HOST[:PORT] of OVH_S3_ENDPOINT_URL for the
                             DuckDB secret's ENDPOINT (USE_SSL is a separate flag).

  The endpoint rule mirrors lake_access.settings._endpoint_check as reached
  through LakeSettings.from_environment: surrounding whitespace is stripped
  first; the value is then https://HOST[:PORT] (scheme in any case) or a bare
  HOST[:PORT]; one trailing "/" is tolerated. Blank, a '<...>' placeholder,
  quote-wrapped, any other scheme (http included), user-info, path, query,
  fragment, IPv6 literal, bad host characters and a port outside 1-65535 are
  rejected. The host is lower-cased. The host regex is a copy of
  lake_access.settings._HOST_PORT_RE; gold/tests/test_gold_s3_env_derivation.py
  compares this macro with lake_access on a table of inputs, so a drift fails
  there. Errors name the variable and the defect, never the value.
#}
{% macro lake_s3_bucket() -%}
    {%- set bucket = env_var('OVH_S3_BUCKET') | trim -%}
    {%- if bucket == '' -%}
        {{- exceptions.raise_compiler_error('OVH_S3_BUCKET is blank or whitespace-only (required by the shared object-storage contract)') -}}
    {%- endif -%}
    {%- if not modules.re.fullmatch('[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket) -%}
        {{- exceptions.raise_compiler_error("OVH_S3_BUCKET contains characters outside the S3 bucket-name charset or is shorter than 3 / longer than 63 characters (lowercase letters, digits, '.', '-' only; no '/')") -}}
    {%- endif -%}
    {{- bucket -}}
{%- endmacro %}

{% macro lake_s3_endpoint_host(value) -%}
    {%- set name = 'OVH_S3_ENDPOINT_URL' -%}
    {%- set text = value | trim -%}
    {%- if text == '' -%}
        {{- exceptions.raise_compiler_error(name ~ ' is blank or whitespace-only') -}}
    {%- endif -%}
    {%- if modules.re.search('<[^>]*>', text) -%}
        {{- exceptions.raise_compiler_error(name ~ " still contains an unsubstituted '<...>' runbook placeholder") -}}
    {%- endif -%}
    {%- if modules.re.match('(?s)^([\'"]).*\\1$', text) -%}
        {{- exceptions.raise_compiler_error(name ~ ' is wrapped in quote characters (strip them)') -}}
    {%- endif -%}
    {%- set remainder = text -%}
    {%- if '://' in text -%}
        {%- set parts = text.split('://', 1) -%}
        {%- if parts[0] | lower != 'https' -%}
            {{- exceptions.raise_compiler_error(name ~ ' must use the https:// scheme (OVH S3 endpoints are HTTPS-only)') -}}
        {%- endif -%}
        {%- set remainder = parts[1] -%}
    {%- endif -%}
    {%- if remainder.endswith('/') -%}
        {%- set remainder = remainder[:-1] -%}
    {%- endif -%}
    {%- if remainder == '' -%}
        {{- exceptions.raise_compiler_error(name ~ ' has no host after the https:// scheme') -}}
    {%- endif -%}
    {%- set label = '[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?' -%}
    {%- set match = modules.re.fullmatch('(?P<host>' ~ label ~ '(?:\\.' ~ label ~ ')*)(?::(?P<port>[0-9]{1,5}))?', remainder) -%}
    {%- if not match -%}
        {{- exceptions.raise_compiler_error(name ~ ' must be a plain host[:port] (no user-info, path, query, fragment, IPv6 literal or stray characters)') -}}
    {%- endif -%}
    {%- set port = match.group('port') -%}
    {%- if port is not none and (port | int < 1 or port | int > 65535) -%}
        {{- exceptions.raise_compiler_error(name ~ ' has a port outside 1-65535') -}}
    {%- endif -%}
    {{- remainder | lower -}}
{%- endmacro %}
