# CS2 Tactics Pipeline Runbook

Use the end-to-end runner when you want reproducible backfills, incremental refreshes, validation evidence, and overlap parity checks in one command.

Full backfill on the current history:

```bash
python -m cs2_tactics.pipeline_runner \
  --source-dir tmp/cs2_tactics_source \
  --output-root tmp/cs2_tactics_pipeline \
  --mode full
```

Single-date incremental refresh with parity enabled:

```bash
python -m cs2_tactics.pipeline_runner \
  --source-dir tmp/cs2_tactics_source \
  --output-root tmp/cs2_tactics_pipeline \
  --mode incremental \
  --match-date 2026-04-15
```

Evidence written under `<output-root>/evidence/`:

- `latest_pipeline_run.json`
- `latest_validation.json`
- `latest_parity.json` for incremental runs unless `--skip-parity-check` is used

Validation evidence includes:

- row counts by asset and match_date scope
- join-completeness checks across base, window, spatial, and mart assets
- null-rate checks on required identity and schema columns
- scenario-rule sample checks for economy buckets, rush timing, score pressure, opening-duel CT loss, T disadvantage, and retake rows
