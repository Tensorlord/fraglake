# Gold Pipeline Release Checklist

Use this checklist for every production release and incident-driven replay/backfill rollout.

This checklist was rewritten for the dbt + DuckDB build
(`scripts/rebuild_gold_dbt_weekly.py`). The old `local_runner.py`
Python orchestrator and its `--executor trino` bootstrap/execution mode are
retired and deleted.

## A. Pre-Release Gates

- [ ] Branch is up to date with latest `main` and release scope is documented in the issue or pull request.
- [ ] `dbt parse` is clean:

```bash
dbt parse --target duckdb
```

- [ ] Local test suite passes:

```bash
python -m pytest tests/ -q
```

- [ ] CI workflow is green for branch/PR: `.github/workflows/tests.yml`.
- [ ] Planned window/model scope is confirmed with a dry run:

```bash
python scripts/rebuild_gold_dbt_weekly.py --dry-run --start <YYYY-MM-DD> --end <YYYY-MM-DD>
```

## B. Pre-Deploy Validation (Dry Run First)

- [ ] Scoped dry-run executed with the explicit window:

```bash
python scripts/rebuild_gold_dbt_weekly.py --dry-run --start <YYYY-MM-DD> --end <YYYY-MM-DD>
```

- [ ] Dry-run window list and `dbt` command list reviewed for correctness.

## C. Deploy / Execute

- [ ] Initial full rebuild / cutover only (destructive for window 1 — see `OPERATIONS_RUNBOOK.md`):

```bash
python scripts/rebuild_gold_dbt_weekly.py --reset
```

- [ ] Bounded backfill / incremental release:

```bash
python scripts/rebuild_gold_dbt_weekly.py --start <YYYY-MM-DD> --end <YYYY-MM-DD>
```

- [ ] Run output (dbt summary + per-window observability report) is captured in the release notes or issue.

## D. Post-Deploy Data Quality and Telemetry Gates

- [ ] `dbt build`/`dbt test` reported zero failures for the run.
- [ ] The per-window observability report (see `OPERATIONS_RUNBOOK.md` §3b) shows no unreviewed anomalies.
- [ ] At least one representative core gold table has non-zero rows for the deployed window.
- [ ] Runtime and row-delta drift are reviewed using [RUN_TELEMETRY_QUERIES.md](RUN_TELEMETRY_QUERIES.md) (BI/Power BI semantic-layer sections only — the pipeline-run-telemetry sections describe the retired Trino control plane).

## E. Rollback Gate

If any post-deploy gate fails:

- [ ] Open/update incident issue with the failing window/model and impact.
- [ ] Choose mitigation path from [OPERATIONS_RUNBOOK.md](OPERATIONS_RUNBOOK.md) (roll forward, rollback, or bounded replay via `--resume-from`).
- [ ] Execute bounded verification run before resuming normal schedule.

## F. Release Sign-Off

- [ ] All checklist sections are complete.
- [ ] Incident/release notes include executed commands and validation outcomes.
- [ ] Ownership handoff is clear for next scheduled run window.
