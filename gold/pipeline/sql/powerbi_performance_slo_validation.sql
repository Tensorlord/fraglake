-- =============================================================================
-- Power BI Performance + Freshness SLO Validation
-- =============================================================================
-- Purpose:
--   1) Convert query benchmark telemetry into baseline-vs-optimized SLO checks.
--   2) Detect model-level runtime/volume regressions impacting BI freshness.
-- =============================================================================
-- The freshness-lag SLO view (v_powerbi_freshness_slo_status) that
-- used to live here has been REMOVED. It read `main.logs.gold_pipeline_runs`,
-- a Trino control-plane table retired with the dbt + DuckDB build and no longer
-- written by any active build path -- deploying that CREATE VIEW would fail
-- (source table does not exist). Current per-window freshness observability:
-- OPERATIONS_RUNBOOK.md Sec3b (gold_pipeline.gold_metrics.gold_observability_report)
-- and `scripts/rebuild_gold_dbt_weekly.py` / dbt `target/run_results.json`.
-- =============================================================================

CREATE OR REPLACE VIEW main.gold_powerbi.v_powerbi_query_performance_slo AS
WITH expected_queries AS (
  SELECT *
  FROM VALUES
    ('team_kpi_board'),
    ('player_performance_page'),
    ('economy_outcome_trend'),
    ('opening_duel_impact'),
    ('objective_outcome_trend')
  AS expected(query_name)
),
ranked AS (
  SELECT
    query_name,
    LOWER(query_variant) AS query_variant,
    latency_ms,
    scanned_bytes,
    benchmark_ts,
    ROW_NUMBER() OVER (
      PARTITION BY query_name, LOWER(query_variant)
      ORDER BY benchmark_ts DESC
    ) AS rn
  FROM main.logs.gold_powerbi_query_benchmarks
  WHERE query_name IS NOT NULL
    AND query_variant IS NOT NULL
),
baseline AS (
  SELECT
    query_name,
    COUNT(*) AS baseline_sample_size,
    percentile_approx(latency_ms, 0.95) AS baseline_latency_p95_ms,
    percentile_approx(CAST(scanned_bytes AS DOUBLE), 0.95) AS baseline_scanned_bytes_p95
  FROM ranked
  WHERE query_variant = 'baseline'
    AND rn <= 10
  GROUP BY query_name
),
optimized AS (
  SELECT
    query_name,
    COUNT(*) AS optimized_sample_size,
    percentile_approx(latency_ms, 0.95) AS optimized_latency_p95_ms,
    percentile_approx(CAST(scanned_bytes AS DOUBLE), 0.95) AS optimized_scanned_bytes_p95
  FROM ranked
  WHERE query_variant = 'optimized'
    AND rn <= 10
  GROUP BY query_name
),
scored AS (
  SELECT
    e.query_name,
    b.baseline_sample_size,
    b.baseline_latency_p95_ms,
    CAST(b.baseline_scanned_bytes_p95 AS BIGINT) AS baseline_scanned_bytes_p95,
    o.optimized_sample_size,
    o.optimized_latency_p95_ms,
    CAST(o.optimized_scanned_bytes_p95 AS BIGINT) AS optimized_scanned_bytes_p95,
    CASE
      WHEN b.baseline_latency_p95_ms IS NULL THEN NULL
      ELSE b.baseline_latency_p95_ms * 0.70
    END AS latency_target_p95_ms,
    CASE
      WHEN b.baseline_scanned_bytes_p95 IS NULL THEN NULL
      ELSE CAST(b.baseline_scanned_bytes_p95 * 0.70 AS BIGINT)
    END AS scanned_bytes_target_p95,
    CASE
      WHEN b.baseline_latency_p95_ms IS NULL OR b.baseline_latency_p95_ms <= 0 THEN NULL
      ELSE (b.baseline_latency_p95_ms - o.optimized_latency_p95_ms) / b.baseline_latency_p95_ms
    END AS latency_reduction_ratio,
    CASE
      WHEN b.baseline_scanned_bytes_p95 IS NULL OR b.baseline_scanned_bytes_p95 <= 0 THEN NULL
      ELSE (b.baseline_scanned_bytes_p95 - o.optimized_scanned_bytes_p95) / b.baseline_scanned_bytes_p95
    END AS scanned_bytes_reduction_ratio
  FROM expected_queries e
  LEFT JOIN baseline b
    ON e.query_name = b.query_name
  LEFT JOIN optimized o
    ON e.query_name = o.query_name
)
SELECT
  query_name,
  baseline_sample_size,
  baseline_latency_p95_ms,
  baseline_scanned_bytes_p95,
  optimized_sample_size,
  optimized_latency_p95_ms,
  optimized_scanned_bytes_p95,
  latency_target_p95_ms,
  scanned_bytes_target_p95,
  latency_reduction_ratio,
  scanned_bytes_reduction_ratio,
  CASE
    WHEN baseline_sample_size IS NULL OR baseline_sample_size < 5 THEN 'insufficient_baseline'
    WHEN optimized_sample_size IS NULL OR optimized_sample_size < 5 THEN 'missing_optimized_measurement'
    WHEN optimized_latency_p95_ms <= latency_target_p95_ms
      AND optimized_scanned_bytes_p95 <= scanned_bytes_target_p95
      THEN 'pass'
    ELSE 'fail'
  END AS slo_status
FROM scored;

CREATE OR REPLACE VIEW main.gold_powerbi.v_powerbi_model_performance_regressions AS
WITH bi_critical_models AS (
  SELECT *
  FROM VALUES
    ('gold_team_round_stats'),
    ('gold_economy_round'),
    ('gold_opening_duels'),
    ('gold_objective_events'),
    ('gold_match_team_summary'),
    ('gold_match_player_summary')
  AS models(model_name)
),
ranked AS (
  SELECT
    mr.model_name,
    mr.run_id,
    mr.run_started_at,
    mr.duration_seconds,
    mr.row_delta,
    ROW_NUMBER() OVER (
      PARTITION BY mr.model_name
      ORDER BY mr.run_started_at DESC
    ) AS rn
  FROM main.logs.gold_pipeline_model_runs mr
  INNER JOIN bi_critical_models m
    ON mr.model_name = m.model_name
  WHERE mr.model_state = 'success'
),
baseline AS (
  SELECT
    model_name,
    COUNT(*) AS baseline_sample_size,
    AVG(duration_seconds) AS baseline_duration_seconds,
    AVG(CAST(row_delta AS DOUBLE)) AS baseline_row_delta
  FROM ranked
  WHERE rn BETWEEN 2 AND 21
  GROUP BY model_name
),
latest AS (
  SELECT
    model_name,
    run_id,
    run_started_at,
    duration_seconds AS current_duration_seconds,
    row_delta AS current_row_delta
  FROM ranked
  WHERE rn = 1
),
scored AS (
  SELECT
    l.model_name,
    l.run_id,
    l.run_started_at,
    l.current_duration_seconds,
    b.baseline_duration_seconds,
    CASE
      WHEN b.baseline_duration_seconds IS NULL OR b.baseline_duration_seconds <= 0 THEN NULL
      ELSE l.current_duration_seconds / b.baseline_duration_seconds
    END AS runtime_growth_ratio,
    l.current_row_delta,
    b.baseline_row_delta,
    CASE
      WHEN b.baseline_row_delta IS NULL OR ABS(b.baseline_row_delta) < 1 THEN NULL
      ELSE ABS(l.current_row_delta - b.baseline_row_delta) / ABS(b.baseline_row_delta)
    END AS row_delta_change_ratio,
    b.baseline_sample_size
  FROM latest l
  LEFT JOIN baseline b
    ON l.model_name = b.model_name
)
SELECT
  model_name,
  run_id,
  run_started_at,
  current_duration_seconds,
  baseline_duration_seconds,
  runtime_growth_ratio,
  current_row_delta,
  baseline_row_delta,
  row_delta_change_ratio,
  baseline_sample_size,
  CASE
    WHEN baseline_sample_size IS NULL OR baseline_sample_size < 5 THEN 'insufficient_baseline'
    WHEN runtime_growth_ratio >= 2.0 OR row_delta_change_ratio >= 1.5 THEN 'fail'
    WHEN runtime_growth_ratio >= 1.5 OR row_delta_change_ratio >= 0.75 THEN 'warn'
    ELSE 'pass'
  END AS regression_status
FROM scored;
