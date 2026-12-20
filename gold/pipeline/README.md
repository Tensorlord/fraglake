# Gold Pipeline Local Foundation

The Python local runner (`local_runner.py`) and the
Trino-backed control-plane bootstrap/orchestrator it drove were retired and
deleted. Gold builds now run through `scripts/rebuild_gold_dbt_weekly.py`
(dbt + DuckDB) — see `OPERATIONS_RUNBOOK.md` for the current operational
flow. `config_local.yaml`'s 13 entries for marts that finished
migrating to live dbt Python models (`models/marts/gold/*.py`) — along with
their `../gold_tables/*.sql` sources — were deleted, once the several
`tests/test_*_sql.py` files that read that dead SQL/config content directly
were migrated to assert against the live `.py` models instead.
`config_local.yaml` itself is NOT fully deleted: its remaining scope is the
still-pending sniper feature migration (`gold_sniper_*` models, still
`enabled: false`, not yet ported to dbt) — those `../gold_tables/sniper_features/*.sql`
sources are real, gated-but-live downstream consumers are already wired up
waiting on them (see `SNIPER_PARITY_RECONCILIATION.md` and
`../gold_tables/sniper_features/MIGRATION.md`), so they were NOT deleted.
`gold_pipeline/config_loader.py` itself is now fully orphaned as a parser (no
production code calls `load_config` any more; only
`tests/test_config_loader.py`'s synthetic-fixture tests and the sniper
registry-text tests remain) — its removal is tracked as a separate
follow-up.

## Files
- `config_local.yaml`: pending-migration model registry for the still-unported sniper features (see note above); no longer covers the already-migrated marts.
- `run_summaries/`: JSON artifacts historically emitted per run by the retired local runner (kept for any still-archived summaries; the dbt driver does not write here).
- `OPERATIONS.md`: timezone, watermark, and late-arrival assumptions.
- `OPERATIONS_RUNBOOK.md`: incident triage, replay/backfill procedures, and rollback/mitigation playbook for the current dbt+DuckDB build.
- `DBT_MIGRATION_DESIGN.md`: SUPERSEDED — early `dbt-trino` design doc, kept for historical context only.
- `DBT_RUNBOOK.md`: local dbt setup/validation commands (`dbt debug`/`dbt parse`/`dbt build`).
- `RELEASE_CHECKLIST.md`: CI + deployment gates for tests, DQ, and semantic contract checks.
- `RUN_TELEMETRY_QUERIES.md`: SQL snippets for BI/Power BI telemetry and identity-quality triage.
- `POWERBI_PERFORMANCE_SLO.md`: benchmark workflow, freshness SLO, and incident playbook for BI.
- `../gold_tables/sniper_features/MIGRATION.md`: governed-schema migration notes for the still-pending sniper SQL assets.
- `SNIPER_PARITY_RECONCILIATION.md`: parity sign-off workflow and legacy retirement timeline for sniper migration.
- `sql/sniper_feature_parity_validation.sql`: executable schema/value parity checks for sniper features.
- `POWERBI_SEMANTIC_CONTRACTS.md`: ownership, refresh assumptions, and deprecation policy for BI contracts.
- `sql/powerbi_semantic_contract_validation.sql`: executable column/type drift checks for semantic views.
- `sql/powerbi_representative_queries.sql`: report-like queries that validate gold_powerbi consumption patterns.
- `sql/powerbi_performance_slo_validation.sql`: executable SLO views for query performance, freshness, and model regressions.
- `sql/powerbi_sniper_semantic_validation.sql`: join-integrity and performance-safe validation checks for sniper semantic views.
- `ROUND_GRAIN_RECONCILIATION.md`: SQL checks for round-grain uniqueness and silver-vs-gold coverage.
- `EVENT_GRAIN_RECONCILIATION.md`: SQL checks and run-note checklist for event-derived marts.
- `MATCH_SUMMARY_RECONCILIATION.md`: SQL checks for match-level player/team summaries and historical refresh guidance.

## Quick Usage

```bash
python scripts/rebuild_gold_dbt_weekly.py --dry-run
python scripts/rebuild_gold_dbt_weekly.py --start 2026-03-10 --end 2026-03-17
python scripts/rebuild_gold_dbt_weekly.py --resume-from 2026-03-10
```

See `OPERATIONS_RUNBOOK.md` for the full command reference (initial rebuild,
bounded backfill, resume-after-failure, and per-window test validation).

## dbt Project

The gold build is a dbt project targeting **DuckDB** (`profiles.yml.example`
`duckdb` target, the default and only target; the Trino profile targets were
removed). gold_v2 builds against the lake run on the batch host through `lake_runs` (`silver/RUNBOOK_windowed_silver_gold_rebuild.md`). Install dbt dependencies with
`python -m pip install -r requirements-dbt.txt`, copy `profiles.yml.example`
to your dbt profiles directory, then run `dbt debug --target duckdb` and
`dbt parse` from the repo root. See `DBT_RUNBOOK.md` for the full local setup
and acceptance flow.
