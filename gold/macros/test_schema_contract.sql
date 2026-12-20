{% test schema_contract(model, columns, strict=true, delta_path=none) %}

{#
  Generic DQ test — schema contract enforcement for dbt PYTHON models.
  ====================================================================
  REQUIRES the DuckDB target, which is the default and only target in
  profiles.yml.example. This test uses delta_scan() and the on-run-start
  _minio_gold PERSISTENT SECRET (legacy name; built from the OVH_S3_* contract), both
  of which are DuckDB-only. Run it as `dbt test --select tag:schema_contract`; on any
  non-DuckDB target it will error (loudly — never silently non-enforcing).

  WHY THIS EXISTS
  -----------------------------------
  Native dbt `contract: {enforced: true}` cannot be used on this project's terminal
  gold marts: all of them are dbt PYTHON models (.py), and dbt
  hard-rejects contracts on python models — SchemaParser._validate_constraint_prerequisites
  raises ParsingError("Expected 'sql' but found 'python'") at parse time. Separately,
  dbt-duckdb's py_write_table never reads config.contract even if parsing were coaxed
  past that check, so a native contract would be silently unenforced at write time too.

  This generic test is the equivalent enforcement mechanism: it introspects the REAL
  schema of the ON-DISK Delta table and fails the row-count test if it has drifted from
  the declared `columns:` contract. Because generic tests run at `dbt test` / `dbt build`
  time (after the python model has materialized the Delta table), this catches drift a
  native contract would have caught at parse/compile time, just one stage later in the DAG.

  INTROSPECTION BASIS (critical — must match the contract's basis)
  ----------------------------------------------------------------
  Contracts are declared from the ON-DISK Delta table schema (DESCRIBE via delta_scan
  against s3://<bucket>/<prefix>/<mart>) — the exact bytes CS_ML feature loaders and the
  Evidence/dashboard serving layer read. This test therefore ALSO introspects the on-disk
  Delta table (same DESCRIBE), NOT adapter.get_columns_in_relation(model).

  Rationale: adapter.get_columns_in_relation(model) returns the dbt in-memory relation
  registered immediately after the python model's `return arrow_table` — BEFORE
  gold_pipeline/delta_writer.py::write_gold_delta() runs its _cast_ntz_timestamps_to_utc()
  step. That pre-write snapshot reports tz-naive TIMESTAMP for match_datetime, while the
  written Delta table (and every consumer) sees tz-aware TIMESTAMP WITH TIME ZONE. Using
  the in-memory relation as the comparison basis produced a false-positive match_datetime
  type_mismatch on all 10 marts on every real build (orchestrator review
  blocker). Introspecting the on-disk Delta table makes the test basis identical to the
  contract basis, so a correct/unmodified build yields ZERO violations.

  CONTRACT
  --------
  Args:
    model      - the dbt relation under test (injected automatically by the `tests:` block).
                 Used only to derive the default Delta path from its identifier.
    columns    - REQUIRED list of {name: <col>, data_type: <duckdb type string>} dicts
                 declaring the frozen contract for this mart. Single source of truth for
                 "what this mart is allowed to look like" — see
                 docs/schema_evolution_policy.md for the change process.
    strict     - when true (default), an UNDECLARED extra column on the live table is
                 also a violation (catches silent additive drift, not just breaking drift).
    delta_path - optional explicit s3:// path override. Defaults to the standard
                 gold_delta_path(model.identifier) convention
                 (s3://<OVH_S3_BUCKET>/warehouse/gold/<mart>). Pass an override only for
                 isolated proofs against a scratch prefix.

  Returns one violation row per problem found:
    - missing_column:    declared column absent from the on-disk table.
    - type_mismatch:     declared column present but with a different data_type.
    - undeclared_column: (strict=true only) on-disk column not present in the contract.
    - table_unreadable:  the mart's Delta table could not be read (does not exist / bad
                         path / MinIO unreachable). Emitted as a single loud violation so
                         the failure names the mart + path instead of surfacing a raw
                         DeltaKernel InvalidTableLocationError with no context. NEVER a
                         vacuous pass.
  Fail-on-rows semantics: 0 rows = PASS, any rows = FAIL (standard dbt generic test).

  DESIGN NOTES
  ------------
  - Introspection runs once at compile time via run_query("DESCRIBE SELECT * FROM
    delta_scan('<path>')") inside `{% if execute %}`, matching the
    macros/test_no_rejected_map_leakage.sql precedent of putting logic in the test macro.
    The MinIO S3 secret is available because dbt_project.yml on-run-start creates the
    _minio_gold PERSISTENT SECRET before any node runs (DuckDB target only — see the
    REQUIRES note at the top). The final compiled SQL is a trivial VALUES literal (or a
    zero-row SELECT) — cheap regardless of mart size, since it introspects only the Delta
    metadata/schema, never scanning the mart's data.
  - data_type comparison is case-insensitive. It is EXACT except that parametrization is
    stripped ONLY for a whitelist of length-parametrized bases (VARCHAR, CHAR) — so
    VARCHAR(256) matches a declared VARCHAR, but everything else is compared as its full
    normalized string. This is deliberate: a naive `split('(')[0]` would also collapse
    DECIMAL(10,2) vs DECIMAL(38,0) and STRUCT(...) internals to just DECIMAL / STRUCT and
    silently miss precision/scale or nested-type drift (a latent false-negative). None of
    the 10 contracted marts use DECIMAL or nested types today, but the comparison is kept
    genuinely exact so a future one is caught. Contracts should declare DuckDB's canonical
    type names as reported by DESCRIBE on the Delta table (BIGINT, VARCHAR, DOUBLE,
    BOOLEAN, DATE, INTEGER, TIMESTAMP WITH TIME ZONE, ...). NOTE: "TIMESTAMP WITH TIME
    ZONE" has spaces but no parenthesis, so it is compared in full and is unaffected by the
    VARCHAR/CHAR paren-stripping.
  - No dbt packages exist in this project (no packages.yml) — dbt_utils/dbt_expectations
    are deliberately not introduced; this generic test follows the existing
    no_rejected_map_leakage custom-macro convention instead.
#}

{%- set _paren_stripped_bases = ['VARCHAR', 'CHAR'] -%}

{% if execute %}
    {%- set resolved_path = delta_path if delta_path is not none else gold_delta_path(model.identifier) -%}
    {%- set violations = [] -%}

    {#-
      Non-raising existence probe FIRST: glob the Delta transaction log. A missing table
      returns 0 (does not raise), whereas delta_scan() on a missing table raises a raw
      DeltaKernel InvalidTableLocationError / "No files in log segment" with no context.
      Jinja has no try/except, so this glob precheck lets us emit a named table_unreadable
      violation instead. (If MinIO itself is unreachable, this run_query raises — an
      appropriate loud infra failure, not a silent pass.)
    -#}
    {%- set probe_sql -%}
        SELECT count(*) AS n FROM glob('{{ resolved_path }}/_delta_log/*.json')
    {%- endset -%}
    {%- set probe = run_query(probe_sql) -%}
    {%- set log_file_count = probe.rows[0]['n'] if probe.rows | length > 0 else 0 -%}

    {%- if log_file_count | int == 0 -%}
        {#- Table is not readable — fail loudly, naming the mart + path. -#}
        {%- do violations.append({
            'violation_type': 'table_unreadable',
            'column_name': model.identifier,
            'declared_data_type': resolved_path,
            'live_data_type': none,
        }) -%}
    {%- else -%}
        {#- Introspect the ON-DISK Delta table schema (same basis the contract was derived from). -#}
        {%- set describe_sql -%}
            DESCRIBE SELECT * FROM delta_scan('{{ resolved_path }}')
        {%- endset -%}
        {%- set results = run_query(describe_sql) -%}

        {%- set live_by_name = {} -%}
        {%- for row in results.rows -%}
            {%- do live_by_name.update({row['column_name'] | lower: row['column_type'] | upper | trim}) -%}
        {%- endfor -%}

        {%- set declared_by_name = {} -%}
        {%- for col in columns -%}
            {%- do declared_by_name.update({col.name | lower: col.data_type | upper | trim}) -%}
        {%- endfor -%}

        {#- Missing columns + type mismatches (declared contract vs. on-disk table). -#}
        {%- for name, declared_type in declared_by_name.items() -%}
            {%- if name not in live_by_name -%}
                {%- do violations.append({
                    'violation_type': 'missing_column',
                    'column_name': name,
                    'declared_data_type': declared_type,
                    'live_data_type': none,
                }) -%}
            {%- else -%}
                {%- set live_type = live_by_name[name] -%}
                {#-
                  EXACT comparison, except strip length-parametrization ONLY for a
                  whitelist of known length-parametrized bases (VARCHAR, CHAR): a declared
                  VARCHAR must match on-disk VARCHAR(256). Everything else — including
                  DECIMAL(p,s) and STRUCT(...) internals — is compared as its full
                  normalized string so precision/scale and nested-type drift is caught.
                -#}
                {%- set declared_head = declared_type.split('(')[0] | trim -%}
                {%- set live_head = live_type.split('(')[0] | trim -%}
                {%- if declared_head in _paren_stripped_bases and live_head in _paren_stripped_bases -%}
                    {%- set declared_cmp = declared_head -%}
                    {%- set live_cmp = live_head -%}
                {%- else -%}
                    {%- set declared_cmp = declared_type -%}
                    {%- set live_cmp = live_type -%}
                {%- endif -%}
                {%- if declared_cmp != live_cmp -%}
                    {%- do violations.append({
                        'violation_type': 'type_mismatch',
                        'column_name': name,
                        'declared_data_type': declared_type,
                        'live_data_type': live_type,
                    }) -%}
                {%- endif -%}
            {%- endif -%}
        {%- endfor -%}

        {#- Undeclared extra columns (strict mode only). -#}
        {%- if strict -%}
            {%- for name, live_type in live_by_name.items() -%}
                {%- if name not in declared_by_name -%}
                    {%- do violations.append({
                        'violation_type': 'undeclared_column',
                        'column_name': name,
                        'declared_data_type': none,
                        'live_data_type': live_type,
                    }) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endif -%}
{% endif %}

{#- Compile a trivial, cheap SELECT: one literal row per violation, zero rows when clean. -#}
{% if execute and violations | length > 0 %}
SELECT * FROM (
    VALUES
    {%- for v in violations %}
        ('{{ v.violation_type }}', '{{ v.column_name }}', {{ "'" ~ v.declared_data_type ~ "'" if v.declared_data_type is not none else "NULL" }}, {{ "'" ~ v.live_data_type ~ "'" if v.live_data_type is not none else "NULL" }}){%- if not loop.last %},{% endif %}
    {%- endfor %}
) AS violations(violation_type, column_name, declared_data_type, live_data_type)
{% else %}
SELECT
    NULL AS violation_type,
    NULL AS column_name,
    NULL AS declared_data_type,
    NULL AS live_data_type
WHERE false
{% endif %}

{% endtest %}
