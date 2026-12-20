# Sniper Parity and Compatibility Validation

This runbook defines the reproducible parity process for migrated sniper features (`main.gold_ml`) versus legacy sniper views (`main.silver`).

## Validation Windows

Run parity checks for both windows before sign-off:

1. Baseline window: `2026-02-01` to `2026-02-29`
2. Post-cutover smoke window: `2026-03-01` to `2026-03-10`

Update the `params` CTE in `pipeline/sql/sniper_feature_parity_validation.sql` for each window and rerun.

## Execute Parity Checks

```sql
-- 1) Create/refresh parity views
-- pipeline/sql/sniper_feature_parity_validation.sql

-- 2) Inspect all checks
SELECT *
FROM main.gold_ml.v_sniper_parity_validation_summary
ORDER BY check_group, view_name, check_name;

-- 3) Isolate failures
SELECT *
FROM main.gold_ml.v_sniper_parity_validation_summary
WHERE status = 'fail'
ORDER BY check_group, view_name, check_name;
```

## Sign-Off Criteria

All criteria must be met for each validation window:

1. `v_sniper_schema_parity_checks`: every check is `pass`.
2. `v_sniper_metric_parity_checks`: `row_count_delta = 0`.
3. `v_sniper_metric_parity_checks`: `key_missing_in_legacy = 0` and `key_missing_in_governed = 0`.
4. `v_sniper_metric_parity_checks`: `max_abs_metric_delta <= 0.000001` unless drift is approved through triage.
5. Approved consumers pass compatibility tests in `tests/test_sniper_parity_validation.py`.

## Drift Triage Categories

Every failed metric check must be classified as exactly one of:

- `bug`: SQL logic or join-key regression introduced during migration.
- `expected correction`: intentional logic fix from known legacy defect.
- `source data issue`: upstream data quality anomaly unrelated to migration logic.

Capture classification and evidence in run notes with:

- check name + object name
- affected window
- row/key impact
- proposed remediation owner

## Approved Consumers for Compatibility Checks

1. `notebooks/sniper_simple_poisson_nb_experiments.py`
2. Pipeline model registry declarations in `pipeline/config_local.yaml`

## Versioning and Legacy Retirement Timeline

Legacy sniper objects (`main.silver.gold_sniper_*`) follow this timeline:

1. `March 15, 2026`: parity sign-off freeze and migration communication complete.
2. `April 15, 2026`: legacy reads are soft-deprecated; compatibility alias usage is tracked.
3. `May 31, 2026`: remove remaining legacy sniper objects after zero-consumer confirmation.

If parity fails in either validation window, legacy retirement is paused until the failed checks are resolved and revalidated.

