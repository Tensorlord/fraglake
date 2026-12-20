# Run Telemetry Triage Queries

Use these snippets against Databricks SQL (or Spark SQL) to triage runtime and volume regressions quickly.

Sections 1-4 below (and the first two "Suggested
Dashboard Panels" bullets) query `main.logs.gold_pipeline_model_runs`,
`gold_pipeline_runs`, and `gold_dq_events` — the Trino control-plane tables
written by the retired `local_runner.py`/`GoldLocalOrchestrator` orchestrator.
Those tables are no longer written by any active build path and these
queries will return stale or empty results. For current per-window run
telemetry see `OPERATIONS_RUNBOOK.md` §3b (Observability After a Run) and
`dbt`'s own `target/run_results.json`. Section 5 (Power BI freshness SLO) was
also retired for the same reason — its source view read
`gold_pipeline_runs` too. Sections 6-8 (Power BI query/regression views and
identity-quality profiling) remain live and unaffected.

## 1) Latest model failures with context (RETIRED — see note above)

```sql
SELECT
  run_date,
  run_id,
  model_name,
  model_state,
  duration_seconds,
  attempts,
  row_delta,
  dq_failed_checks,
  guardrail_failed_checks,
  guardrail_failed_rules,
  error_message
FROM main.logs.gold_pipeline_model_runs
WHERE model_state = 'failed'
ORDER BY run_started_at DESC
LIMIT 100;
```

## 2) Runtime growth versus recent baseline (RETIRED — see note above)

```sql
WITH baseline AS (
  SELECT
    model_name,
    AVG(duration_seconds) AS baseline_duration_seconds
  FROM (
    SELECT
      model_name,
      duration_seconds,
      ROW_NUMBER() OVER (PARTITION BY model_name ORDER BY run_started_at DESC) AS rn
    FROM main.logs.gold_pipeline_model_runs
    WHERE model_state = 'success'
  ) ranked
  WHERE rn BETWEEN 2 AND 21
  GROUP BY model_name
), latest AS (
  SELECT
    model_name,
    run_id,
    duration_seconds,
    run_started_at,
    ROW_NUMBER() OVER (PARTITION BY model_name ORDER BY run_started_at DESC) AS rn
  FROM main.logs.gold_pipeline_model_runs
)
SELECT
  l.model_name,
  l.run_id,
  l.duration_seconds AS current_duration_seconds,
  b.baseline_duration_seconds,
  CASE
    WHEN b.baseline_duration_seconds > 0
      THEN l.duration_seconds / b.baseline_duration_seconds
    ELSE NULL
  END AS runtime_growth_ratio,
  l.run_started_at
FROM latest l
LEFT JOIN baseline b ON b.model_name = l.model_name
WHERE l.rn = 1
ORDER BY runtime_growth_ratio DESC NULLS LAST;
```

## 3) Volume drift versus recent baseline (RETIRED — see note above)

```sql
WITH baseline AS (
  SELECT
    model_name,
    AVG(row_delta) AS baseline_row_delta
  FROM (
    SELECT
      model_name,
      row_delta,
      ROW_NUMBER() OVER (PARTITION BY model_name ORDER BY run_started_at DESC) AS rn
    FROM main.logs.gold_pipeline_model_runs
    WHERE model_state = 'success'
      AND row_delta IS NOT NULL
  ) ranked
  WHERE rn BETWEEN 2 AND 21
  GROUP BY model_name
), latest AS (
  SELECT
    model_name,
    run_id,
    row_delta,
    run_started_at,
    ROW_NUMBER() OVER (PARTITION BY model_name ORDER BY run_started_at DESC) AS rn
  FROM main.logs.gold_pipeline_model_runs
)
SELECT
  l.model_name,
  l.run_id,
  l.row_delta AS current_row_delta,
  b.baseline_row_delta,
  CASE
    WHEN b.baseline_row_delta IS NULL OR ABS(b.baseline_row_delta) < 1 THEN NULL
    ELSE ABS(l.row_delta - b.baseline_row_delta) / ABS(b.baseline_row_delta)
  END AS row_delta_change_ratio,
  l.run_started_at
FROM latest l
LEFT JOIN baseline b ON b.model_name = l.model_name
WHERE l.rn = 1
ORDER BY row_delta_change_ratio DESC NULLS LAST;
```

## 4) Guardrail and DQ events for a run (RETIRED — see note above)

```sql
SELECT
  event_ts,
  run_id,
  model_name,
  severity,
  action,
  dq_rule,
  event_message,
  event_payload_json
FROM main.logs.gold_dq_events
WHERE run_id = '<run_id>'
ORDER BY event_ts;
```

## 5) Power BI freshness SLO status (RETIRED)

`v_powerbi_freshness_slo_status` read `main.logs.gold_pipeline_runs`, which is
also retired (see note at top of this doc) — the view has been dropped from
`pipeline/sql/powerbi_performance_slo_validation.sql`. For current freshness
checks see `OPERATIONS_RUNBOOK.md` §3b and `pipeline/POWERBI_PERFORMANCE_SLO.md`
Incident A.

## 6) Power BI query performance baseline versus optimized

```sql
SELECT
  query_name,
  baseline_latency_p95_ms,
  optimized_latency_p95_ms,
  baseline_scanned_bytes_p95,
  optimized_scanned_bytes_p95,
  latency_reduction_ratio,
  scanned_bytes_reduction_ratio,
  slo_status
FROM main.gold_powerbi.v_powerbi_query_performance_slo
ORDER BY query_name;
```

## 7) BI-critical model regression guardrails

```sql
SELECT
  model_name,
  run_id,
  runtime_growth_ratio,
  row_delta_change_ratio,
  regression_status
FROM main.gold_powerbi.v_powerbi_model_performance_regressions
ORDER BY regression_status DESC, runtime_growth_ratio DESC NULLS LAST;
```

## 8) Identity quality profiling for clan and canonical fields

Deploy or refresh the audit views from `pipeline/sql/gold_identity_quality_profiling.sql` after the gold marts and core Power BI semantic views are available. These checks are non-blocking: `status = 'needs_review'` means investigate before relying on affected slicers, not that the pipeline failed.

```sql
SELECT
  table_name,
  entity_type,
  metric_name,
  row_count,
  issue_count,
  issue_rate,
  status
FROM main.gold_powerbi.v_identity_quality_summary
WHERE status = 'needs_review'
ORDER BY issue_rate DESC, issue_count DESC, table_name, metric_name;
```

Use alias fragmentation to investigate cases where Power BI slicers split one real entity across raw parser aliases, such as player punctuation variants or team-name spacing variants.

```sql
SELECT
  table_name,
  entity_type,
  canonical_id,
  canonical_name,
  row_count,
  unresolved_rows,
  raw_name_alias_count,
  raw_clan_alias_count,
  raw_name_example_min,
  raw_name_example_max,
  raw_clan_example_min,
  raw_clan_example_max,
  fragmentation_status
FROM main.gold_powerbi.v_identity_alias_fragmentation
WHERE fragmentation_status <> 'ok'
ORDER BY unresolved_rows DESC, raw_name_alias_count DESC, raw_clan_alias_count DESC;
```

Use status distribution to track whether resolver coverage changes after parser, silver, or gold deployments.

```sql
SELECT
  table_name,
  entity_type,
  identity_status,
  row_count,
  total_rows,
  status_rate
FROM main.gold_powerbi.v_identity_status_distribution
ORDER BY table_name, entity_type, row_count DESC;
```

## Suggested Dashboard Panels

- ~~Run success/failure trend by day (`gold_pipeline_runs`)~~ — RETIRED, see note above.
- ~~Model duration p50/p95 trend by model (`gold_pipeline_model_runs`)~~ — RETIRED, see note above.
- ~~Row delta trend by model (`gold_pipeline_model_runs`)~~ — RETIRED, see note above.
- ~~Guardrail warnings/failures by rule (`gold_dq_events` where `dq_rule LIKE 'guardrail_%'`)~~ — RETIRED, see note above.
- ~~DQ warnings/failures by rule (`gold_dq_events` where `dq_rule NOT LIKE 'guardrail_%'`)~~ — RETIRED, see note above.
- Identity quality warnings by table and field (`v_identity_quality_summary`)
- Alias fragmentation by canonical player/team ID (`v_identity_alias_fragmentation`)
