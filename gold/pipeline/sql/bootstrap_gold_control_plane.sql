-- =============================================================================
-- PARTIALLY RETIRED (re-verified 2026-07-25)
-- =============================================================================
-- This bootstrap SQL originally created the Trino main.logs.* control-plane
-- tables (gold_pipeline_offsets, gold_pipeline_runs, gold_pipeline_model_runs,
-- gold_dq_events, gold_dq_metrics, gold_rejected_maps) used by the old
-- GoldLocalOrchestrator / watermark plane.
--
-- Gold builds run via dbt + DuckDB + Delta (not Trino).
-- The active driver is scripts/rebuild_gold_dbt_weekly.py
--   which manages its own window selection via --vars {window_start_date, window_end_date}.
--
-- Liveness of every table this file creates was re-verified (grep across
-- gold/ + pipeline/ for readers/writers):
--   * gold_pipeline_offsets, gold_dq_events, gold_dq_metrics: DEAD, zero
--     readers anywhere in the tree. DDL removed below.
--   * gold_pipeline_runs: DEAD (its last reader,
--     v_powerbi_freshness_slo_status, was removed in
--     pipeline/sql/powerbi_performance_slo_validation.sql). DDL removed below.
--   * gold_pipeline_model_runs: STILL READ by the live
--     v_powerbi_model_performance_regressions view
--     (pipeline/sql/powerbi_performance_slo_validation.sql). DDL KEPT.
--   * gold_rejected_maps: STILL READ extensively by gold_tables/*.sql,
--     pipeline/sql/powerbi_semantic_contract_validation.sql,
--     pipeline/sql/blank_clan_map_exclusion_acceptance.sql, and asserted-on by
--     several gold/tests/*.py files. DDL KEPT (liveness of that broader
--     gold_tables/ call chain is a separate, larger question -- out of scope
--     here; a follow-up was filed).
--   * gold_powerbi_query_benchmarks: never retired -- still the write target
--     for the live Power BI query-performance benchmark workflow
--     (POWERBI_PERFORMANCE_SLO.md). DDL KEPT.
--
-- DO NOT run this bootstrap in production without first re-confirming which
-- tables you actually need; the CREATE SCHEMA statements and the three KEPT
-- tables below remain genuine setup DDL, not historical-only.
-- =============================================================================

-- =============================================================================
-- Gold Control Plane Bootstrap (idempotent)
-- =============================================================================
-- Operational assumptions:
--   * All watermark timestamps are persisted in UTC.
--   * Incremental runs read from watermark - lookback window to absorb late data.
--   * Late-arrival default policy: reprocess last N days (configured in pipeline config).
--
-- Clustering / partition guidance:
--   * gold_pipeline_model_runs: partition by run_date for model-level trend analysis.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS main.gold_stage
COMMENT 'Intermediate heavy transforms for silver -> gold pipeline.';

CREATE SCHEMA IF NOT EXISTS main.gold
COMMENT 'Materialized gold marts for analytics and ML.';

CREATE SCHEMA IF NOT EXISTS main.gold_ml
COMMENT 'Governed ML-ready feature views for downstream model training and scoring.';

CREATE SCHEMA IF NOT EXISTS main.gold_powerbi
COMMENT 'Thin semantic views for Power BI over main.gold tables.';

CREATE SCHEMA IF NOT EXISTS main.logs
COMMENT 'Operational logs, watermarks, and data quality telemetry.';

CREATE TABLE IF NOT EXISTS main.logs.gold_pipeline_model_runs (
  pipeline_name STRING COMMENT 'Logical pipeline identifier.',
  run_id STRING COMMENT 'Run identifier from gold_pipeline_runs.',
  model_name STRING COMMENT 'Model executed within the run.',
  trigger_mode STRING COMMENT 'manual|scheduled|backfill.',
  model_state STRING COMMENT 'success|failed.',
  run_started_at TIMESTAMP COMMENT 'Model execution start timestamp in UTC.',
  run_finished_at TIMESTAMP COMMENT 'Model execution end timestamp in UTC.',
  run_date DATE COMMENT 'Partition key derived from run_started_at.',
  window_start TIMESTAMP COMMENT 'Inclusive model processing window start in UTC.',
  window_end TIMESTAMP COMMENT 'Inclusive model processing window end in UTC.',
  duration_seconds DOUBLE COMMENT 'Model wall-clock duration.',
  attempts INT COMMENT 'Total SQL execution attempts for this model.',
  row_count_before BIGINT COMMENT 'Scoped target row count before execution.',
  row_count_after BIGINT COMMENT 'Scoped target row count after execution.',
  row_delta BIGINT COMMENT 'Scoped row_count_after - row_count_before.',
  failure_count INT COMMENT '1 when model_state=failed, else 0.',
  dq_passed_checks INT COMMENT 'Count of passed DQ checks.',
  dq_warn_checks INT COMMENT 'Count of warning DQ checks.',
  dq_failed_checks INT COMMENT 'Count of failed DQ checks.',
  guardrail_warn_checks INT COMMENT 'Count of warning guardrail checks.',
  guardrail_failed_checks INT COMMENT 'Count of failed guardrail checks.',
  guardrail_failed_rules STRING COMMENT 'Comma-separated failing guardrail rule names.',
  error_message STRING COMMENT 'Error context when model_state=failed.',
  created_at TIMESTAMP COMMENT 'Record creation timestamp in UTC.',
  CONSTRAINT pk_gold_pipeline_model_runs
    PRIMARY KEY (pipeline_name, run_id, model_name) NOT ENFORCED
)
USING DELTA
PARTITIONED BY (run_date)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
)
COMMENT 'Model-level run telemetry and regression guardrail history. Suggested retention: 400 days.';

CREATE TABLE IF NOT EXISTS main.logs.gold_rejected_maps (
  run_id STRING COMMENT 'Pipeline run id that detected this rejected map evidence.',
  match_id BIGINT COMMENT 'Rejected match identifier.',
  map_partition BIGINT COMMENT 'Rejected map partition within the match.',
  match_date DATE COMMENT 'Source match date used for run/window scoping.',
  rejection_reason STRING COMMENT 'Stable rejection reason, e.g. blank_clan_identity.',
  source_table STRING COMMENT 'Fully-qualified silver source table where the blank identity was observed.',
  source_column STRING COMMENT 'Clan identity source column with null or blank values.',
  blank_row_count BIGINT COMMENT 'Count of source rows with null or TRIM(value) = empty string for this map/source/column.',
  detected_at TIMESTAMP COMMENT 'UTC timestamp when the rejection evidence was detected.',
  CONSTRAINT pk_gold_rejected_maps
    PRIMARY KEY (run_id, match_id, map_partition, source_table, source_column, rejection_reason) NOT ENFORCED
)
USING DELTA
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
)
COMMENT 'Operational quarantine evidence for maps rejected from gold processing.';

ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS run_id STRING;
ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS match_id BIGINT;
ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS map_partition BIGINT;
ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS match_date DATE;
ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS rejection_reason STRING;
ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS source_table STRING;
ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS source_column STRING;
ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS blank_row_count BIGINT;
ALTER TABLE main.logs.gold_rejected_maps ADD COLUMN IF NOT EXISTS detected_at TIMESTAMP;

CREATE TABLE IF NOT EXISTS main.logs.gold_powerbi_query_benchmarks (
  benchmark_id STRING COMMENT 'Unique benchmark record id.',
  benchmark_ts TIMESTAMP COMMENT 'UTC benchmark timestamp.',
  benchmark_date DATE COMMENT 'Partition key derived from benchmark_ts.',
  query_name STRING COMMENT 'Canonical representative query identifier.',
  query_variant STRING COMMENT 'baseline|optimized.',
  query_signature STRING COMMENT 'Stable SQL signature/hash for reproducibility.',
  latency_ms DOUBLE COMMENT 'Measured query latency in milliseconds.',
  scanned_bytes BIGINT COMMENT 'Reported bytes scanned from query profile.',
  rows_returned BIGINT COMMENT 'Rows returned by query execution.',
  filter_window_start DATE COMMENT 'Date filter lower bound used during benchmark.',
  filter_window_end DATE COMMENT 'Date filter upper bound used during benchmark.',
  engine_warehouse STRING COMMENT 'Warehouse/cluster used to execute benchmark.',
  measured_by STRING COMMENT 'Actor who executed the benchmark.',
  notes STRING COMMENT 'Optional benchmark context (cache warmup, retries, etc.).',
  created_at TIMESTAMP COMMENT 'Record creation timestamp in UTC.',
  CONSTRAINT pk_gold_powerbi_query_benchmarks
    PRIMARY KEY (benchmark_id) NOT ENFORCED
)
USING DELTA
PARTITIONED BY (benchmark_date)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
)
COMMENT 'Query-level performance telemetry for representative Power BI workloads.';
