# Power BI Performance and Freshness SLO

## Goal
Provide measurable controls for BI query performance and data freshness on `main.gold_powerbi`.

## SLO Definitions
- Query performance SLO:
  - For each representative query, capture `baseline` and `optimized` benchmark samples.
  - Pass condition: optimized p95 latency and p95 scanned bytes are each at least 30% better than baseline.
  - Source view: `main.gold_powerbi.v_powerbi_query_performance_slo`.
- Freshness SLO (RETIRED): current lag from latest successful pipeline
  run was required to be `<= 120` minutes, with at least 95% of intervals
  meeting that target once 5+ success intervals existed. The source view,
  `main.gold_powerbi.v_powerbi_freshness_slo_status`, read
  `main.logs.gold_pipeline_runs` -- a Trino control-plane table since retired
  with no live replacement -- and has been dropped.
  See Incident A below for the current freshness-check workflow.
- Regression guardrail:
  - BI-critical model runtime growth ratio warn/fail at `1.5` / `2.0`.
  - BI-critical model row-delta change ratio warn/fail at `0.75` / `1.5`.
  - Source view: `main.gold_powerbi.v_powerbi_model_performance_regressions`.

## Benchmark Workflow
1. Deploy semantic SQL and run `pipeline/sql/powerbi_representative_queries.sql` in benchmark mode.
2. Record each benchmark into `main.logs.gold_powerbi_query_benchmarks` with:
   - `query_name` from representative query IDs.
   - `query_variant` as `baseline` or `optimized`.
   - `latency_ms` and `scanned_bytes` from query profile output.
3. Validate the SLO views:

```sql
SELECT *
FROM main.gold_powerbi.v_powerbi_query_performance_slo
ORDER BY query_name;

SELECT *
FROM main.gold_powerbi.v_powerbi_model_performance_regressions
ORDER BY regression_status DESC, runtime_growth_ratio DESC NULLS LAST;
```

## Operational Incident Playbook
### Incident A: Freshness SLO breach (view retired, see above -- use this workflow instead)
- Trigger: manual/scheduled check of the current build window, since
  `v_powerbi_freshness_slo_status` no longer exists.
- Actions:
  - Check the latest `scripts/rebuild_gold_dbt_weekly.py` run output / `target/run_results.json` for failures (the old `main.logs.gold_pipeline_runs` Trino control table is retired and no longer written).
  - Inspect model failures and the per-window observability report (`OPERATIONS_RUNBOOK.md` §3b) for the same window.
  - Re-run the failed window first (`--resume-from` or a bounded `--start`/`--end`); run a full `--reset` rebuild only if a systemic history mismatch is confirmed.

### Incident B: Query latency/scanned-bytes SLO breach
- Trigger: any `v_powerbi_query_performance_slo.slo_status = 'fail'`.
- Actions:
  - Compare baseline vs optimized query text and date predicates.
  - Re-check join cardinality; aggregate before joining round-grain marts.
  - If required, materialize the heavy join into `main.gold_stage` and keep `main.gold_powerbi` views thin.

### Incident C: Model performance regression
- Trigger: `v_powerbi_model_performance_regressions.regression_status IN ('warn', 'fail')`.
- Actions:
  - Validate runtime growth against row-delta shift.
  - If row-delta is stable but runtime grows, inspect query plans and partition pruning.
  - If row-delta spikes, verify source volume change before tuning SQL.

## Tradeoffs
- Capturing query benchmarks adds small telemetry storage overhead in `main.logs`.
- Materializing heavy joins can reduce dashboard latency but increases pipeline compute and storage.
- Tight freshness SLO improves dashboard recency but can increase operational paging during upstream delays.
