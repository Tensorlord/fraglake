# Gold Pipeline Operational Assumptions

Rewritten for the current dbt + DuckDB build
(`scripts/rebuild_gold_dbt_weekly.py`). The Trino-backed watermark plane
(`ControlPlaneStore`, `main.logs.gold_pipeline_offsets`) and the
`GoldLocalOrchestrator` that read/wrote it are retired and deleted — there is
no watermark lookup in the current build.

## Windowing (replaces watermark semantics)
- The dbt driver walks history in explicit weekly `match_date` windows
  (`--window-days`, default 8-day inclusive weeks) passed to dbt through the
  `DBT_WINDOW_START_DATE` / `DBT_WINDOW_END_DATE` environment variables (not `--vars`) — there is no per-model
  high-water-mark lookup.
- Every gold mart is `materialized='incremental'` with an `is_incremental()`-guarded
  pre-hook that `DELETE`s the current window's `match_date` range before the
  windowed `SELECT` re-appends, so re-running any window is idempotent by
  construction (no lookback/replay-safety window is needed the way the old
  watermark plane needed one).
- All window boundaries are UTC dates (`match_date`).

## Late Arrival Policy
- Reprocess the affected window explicitly: `python scripts/rebuild_gold_dbt_weekly.py --start <YYYY-MM-DD> --end <YYYY-MM-DD>` (no `--reset`, so history outside the window is untouched).
- There is no automatic lookback reconsideration; late-arriving records are picked up the next time their window is explicitly rebuilt.

## Retention Guidance (historical — retired tables)
The tables below were written by the retired Trino orchestrator and are no
longer produced. This section is kept only so historical retention decisions
made while those tables existed remain traceable; do not use it to justify
new retention policy.
- `main.logs.gold_pipeline_offsets`, `gold_pipeline_runs`, `gold_pipeline_model_runs`, `gold_dq_events`, `gold_dq_metrics`: retired, no longer written.

## Current Observability
- Per-window row-count/freshness observability is logged by
  `gold_pipeline.gold_metrics.gold_observability_report` (see
  `OPERATIONS_RUNBOOK.md` §3b) — no separate guardrail config section exists
  today; anomaly detection is table-scoped, not per-model runtime/row-delta
  baselining.
