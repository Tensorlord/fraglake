# Gold Pipeline Operations Runbook

This runbook is the day-2 operating guide for diagnosing failures, replaying late-arriving updates, and executing safe backfills for the gold pipeline.

This runbook was rewritten for the dbt-native DuckDB build
path (`scripts/rebuild_gold_dbt_weekly.py`). The old `pipeline/local_runner.py`
Python orchestrator, its `--executor trino` bootstrap/execution mode, and the
Trino control-plane tables it wrote to (`main.logs.gold_pipeline_offsets`,
`gold_pipeline_runs`, `gold_pipeline_model_runs`, `gold_rejected_maps`) are
retired and deleted — do not follow any instructions referencing them. No Trino
service or profile target remains.

**Where gold_v2 runs:** on the batch host through `lake_runs` (`silver/RUNBOOK_windowed_silver_gold_rebuild.md`). The commands below drive
`rebuild_gold_dbt_weekly.py`, which builds the frozen legacy gold layer: do not
rebuild that layer on the live lake.

## Ownership and Escalation

- Primary owner: Gold Layer Team (`#gold-layer`)
- Secondary owner: Analytics / BI Team (`#analytics-bi`)
- Incident tracker: create/update an issue

Escalate immediately when any of these are true:

- A production run fails for more than one model in the same execution.
- `dbt test` reports failures for any gold model.
- The per-window observability report (see [3) Observability After a Run](#3-observability-after-a-run)) flags an anomaly.
- BI freshness SLA is at risk because no successful run is available for the expected refresh cycle.

## Prerequisites

- Repository checked out with current branch and latest `main` merged/rebased.
- Host Python venv with `dbt-core` + `dbt-duckdb` installed (`pip install -r requirements-dbt.txt`).
- The five `OVH_S3_*` variables of the lake-access contract (`docs/development.md#configuration-and-secrets`) (consumed by the `_minio_gold` DuckDB secret created in `dbt_project.yml` `on-run-start`).
- `~/.dbt/profiles.yml` configured from `profiles.yml.example` with the `duckdb` target active (`DBT_TARGET=duckdb`).
- Driver help/usage:

```bash
python scripts/rebuild_gold_dbt_weekly.py --help
```

## 1) Diagnose Failed Model Runs

1. Re-run the failing window with `--dry-run` first to confirm the exact `dbt` command and window boundaries the driver will issue.
2. Re-run for real and inspect `dbt`'s own output plus `target/run_results.json` for the failing model's `status`/`message`.
3. Check whether the failure is:
   - an execution failure (SQL/runtime error surfaced by `dbt`),
   - a `dbt test` failure (schema/data test on a gold model or intermediate), or
   - an observability anomaly flagged by the per-window report (row-count/freshness drift — see below).
4. Decide mitigation path (targeted window re-run, bounded backfill via `--start`/`--end`, or rollback).

## 2) Core Gold Build / Backfill

The driver walks the full history in weekly windows and is idempotent by
construction (each window `DELETE`s its own `match_date` range before
re-appending — see the module docstring in
`scripts/rebuild_gold_dbt_weekly.py` for the full idempotency argument).

### Dry run (always do this first)

```bash
python scripts/rebuild_gold_dbt_weekly.py --dry-run
```

This prints the window list and the exact `dbt` command per window without touching `dbt`, DuckDB, or storage.

### Initial full rebuild / cutover

`--reset` is destructive for window 1 only (it uses `--full-refresh`, which
recreates every `tag:gold` table from that window's data). Only pass it for
the initial full build; omit it for every subsequent run.

```bash
python scripts/rebuild_gold_dbt_weekly.py --reset
```

### Bounded backfill / targeted replay for late-arriving data

Scope with `--start`/`--end` to a narrow date range, validate, then expand:

```bash
python scripts/rebuild_gold_dbt_weekly.py --start 2026-03-10 --end 2026-03-17
```

### Resume after a partial failure

```bash
python scripts/rebuild_gold_dbt_weekly.py --resume-from 2026-03-10
```

`--resume-from` never uses `--full-refresh` (the tables already exist), so it
is always safe to re-run after fixing the underlying cause of a failure.

### Full model + test validation per window (slower, use for release validation)

```bash
python scripts/rebuild_gold_dbt_weekly.py --test-each-window --start 2026-03-10 --end 2026-03-17
```

Default behavior (no `--test-each-window`) is `dbt run` per window followed by
a single `dbt test` over the full accumulated history at the end.

## 3a) Safe Backfill Execution Windows

Use bounded windows first, then expand only after validations pass.

1. Start with a single weekly window (`--start`/`--end` covering one week).
2. Validate the observability report and `dbt test` results.
3. Expand in fixed batches (for example: 4-week ranges).
4. Repeat until the full target range is complete.

Backfill safety rules:

- Do not run a broad backfill while another production run is active (only one process should hold the DuckDB file / write to the shared Delta location at a time).
- Do not expand batch size after a warning/failure until root cause is addressed.
- `--threads` is forced to `1`: local DuckDB/Delta writes are not safe for concurrent access — the driver overrides any other value and prints a warning.

## 3b) Observability After a Run

Each window prints a per-table observability line (row count for the window,
table-wide freshness watermark, and an anomaly flag against the previous
snapshot of that same window) via
`gold_pipeline.gold_metrics.gold_observability_report`. These lines are also
appended to the history log so drift is visible across repeated builds of the
same window. Treat a flagged anomaly the same way the old guardrail checks
were treated: investigate before trusting the affected mart, but it does not
block the run by itself.

After a successful run, also check:

1. `dbt`'s own summary output (models/tests run, pass/fail counts).
2. `target/run_results.json` for per-model timing and status detail.
3. A representative core mart has rows, via the DuckDB CLI or a quick `dbt show`:

```bash
dbt show --select gold_player_round_stats --limit 5 --target duckdb
```

## 4) Criteria: Safe Reprocessing vs Full Backfill

Use safe reprocessing (a bounded `--start`/`--end` window, no `--reset`) when all are true:

- Change is limited to late-arriving records or a small corrected subset.
- No schema change to gold tables/views.
- No historical logic rewrite (aggregations/business rules unchanged).
- The observability report is expected to remain stable.

Use a full `--reset` rebuild or a wide chunked backfill when any are true:

- Historical business logic changed.
- Model SQL changed in a way that affects previously materialized rows.
- Semantic contract changes require historical consistency.
- Observability drift indicates a systemic historical mismatch.

## 5) Rollback and Mitigation During Incident Response

Preferred order:

1. Roll forward with a fix and re-run the bounded scope (`--start`/`--end` or `--resume-from`).
2. If roll-forward is not ready, rollback to last known good commit and re-run the impacted scope.
3. If data cannot be trusted yet, pause consumer refresh and communicate the stale-data window.

Minimum mitigation checklist during an incident:

- Record the affected window(s), models, and impact window in the issue.
- Capture the failing `dbt` output / `run_results.json` evidence.
- Confirm whether BI semantic views (served via Trino) should be temporarily held from refresh.
- Document final resolution and the exact `rebuild_gold_dbt_weekly.py` command used to fix it.

## 6) Manual Identity Quality Audit

After deploying the Power BI semantic views, run `pipeline/sql/gold_identity_quality_profiling.sql` (against the serving Trino target) to create the identity audit views. Use these queries to measure slicer-splitting risk without blocking the pipeline:

```sql
SELECT *
FROM main.gold_powerbi.v_identity_quality_summary
WHERE status = 'needs_review'
ORDER BY issue_rate DESC, issue_count DESC;

SELECT *
FROM main.gold_powerbi.v_identity_alias_fragmentation
WHERE fragmentation_status <> 'ok'
ORDER BY unresolved_rows DESC, raw_name_alias_count DESC, raw_clan_alias_count DESC;

SELECT *
FROM main.gold_powerbi.v_identity_status_distribution
ORDER BY table_name, entity_type, row_count DESC;
```

Treat blank clan fields, unresolved canonical IDs, and multiple raw aliases per canonical ID as cleanup leads for parser/silver identity decisions or BI slicer audits. Do not convert these audit warnings into hard gates without an approved threshold.
