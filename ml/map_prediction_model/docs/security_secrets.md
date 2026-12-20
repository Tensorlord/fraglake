# Security: Secrets and DB Least Privilege

## Goals

- Keep DB credentials out of tracked code/config.
- Enforce separate DB roles for inference and training.
- Fail fast with explicit error codes when secret retrieval or rotation breaks.

## Runtime Secret Inputs

Use `map_prediction_model/config/runtime.example.env` as the template.

Inference workload accepts:

- `MAP_MODEL_INFER_DB_URL` (preferred direct secret injection), or
- `MAP_MODEL_INFER_DB_SECRET_PROVIDER=env` + `MAP_MODEL_INFER_DB_URL_SECRET_ENV`, or
- `MAP_MODEL_INFER_DB_SECRET_PROVIDER=file` + `MAP_MODEL_INFER_DB_URL_SECRET_FILE`.

Training workload accepts:

- `MAP_MODEL_TRAIN_DB_URL` (preferred direct secret injection), or
- `MAP_MODEL_TRAIN_DB_SECRET_PROVIDER=env` + `MAP_MODEL_TRAIN_DB_URL_SECRET_ENV`, or
- `MAP_MODEL_TRAIN_DB_SECRET_PROVIDER=file` + `MAP_MODEL_TRAIN_DB_URL_SECRET_FILE`.

Legacy fallback (`MAP_MODEL_DATABASE_URL` / `DATABASE_URL`) is disabled by default and can be toggled only for emergency rollback:

- `MAP_MODEL_ALLOW_LEGACY_DB_ENV=true|false` (default: `false` / strict mode).

## DB Role Boundaries

Least-privilege username checks are enforced against:

- `MAP_MODEL_INFER_DB_ROLE` (default: `map_model_infer_ro`)
- `MAP_MODEL_TRAIN_DB_ROLE` (default: `cs_platform_owner`)

If the resolved DB URL username does not match the expected role, startup/prediction/training fails with a typed error.

Suggested grants:

- `map_model_infer_ro`
  - `CONNECT` on DB
  - `USAGE` on `hltv_ml` schema
  - `SELECT` on views/functions needed for scoring + readiness probes
  - no DDL, no write grants
- `cs_platform_owner`
  - same read grants as inference
  - additional write/maintenance grants only where training pipeline requires them
  - no superuser privileges

## Error Model

Typed codes emitted by training/inference DB secret resolution:

- `secret_retrieval_failed`: secret source missing/inaccessible/misconfigured
- `secret_rotation_failed`: secret value present but malformed/empty after rotation
- `db_role_validation_failed`: DB URL username does not match expected role

Inference CLI/API surfaces these as contract errors; HTTP service maps these to `503`.

## Rotation Runbook

1. Rotate secret in secret manager (or mounted secret file).
2. Verify rotated value still forms a valid SQLAlchemy DB URL.
3. Verify URL username matches workload role:
   - inference -> `MAP_MODEL_INFER_DB_ROLE`
   - training -> `MAP_MODEL_TRAIN_DB_ROLE`
4. Restart workloads to pick up rotated material.
5. Confirm:
   - `/ready` returns `200` for inference service
   - training startup succeeds with no secret/role error codes
6. If rotation fails, rollback to previous known-good secret version and re-run readiness checks.

## Migration Completion Checklist

Use this checklist before removing legacy secret material from environments:

1. Inference runtime has one of:
   - `MAP_MODEL_INFER_DB_URL`, or
   - `MAP_MODEL_INFER_DB_SECRET_PROVIDER=env|file` with corresponding pointer vars.
2. Training runtime has one of:
   - `MAP_MODEL_TRAIN_DB_URL`, or
   - `MAP_MODEL_TRAIN_DB_SECRET_PROVIDER=env|file` with corresponding pointer vars.
3. `MAP_MODEL_ALLOW_LEGACY_DB_ENV=false` in runtime/deployment configuration.
4. No deployment manifest, CI workflow, or runtime env file exports:
   - `MAP_MODEL_DATABASE_URL`
   - `DATABASE_URL`
5. Readiness and training validation pass after legacy env vars are removed:
   - inference `/ready` returns `200`
   - retraining workflow/training startup succeeds

## Rollback Notes

- If a cutover incident occurs, temporarily set `MAP_MODEL_ALLOW_LEGACY_DB_ENV=true` and restore the last known-good legacy DB URL secret.
- Keep rollback window short and record incident context.
- After recovery, return `MAP_MODEL_ALLOW_LEGACY_DB_ENV=false`, remove restored legacy env vars, and re-run readiness checks.

## Local Development

- Prefer a local secret file path and `*_DB_SECRET_PROVIDER=file` over shell history with inline credentials.
- Keep runtime env files untracked; commit only sanitized examples.
