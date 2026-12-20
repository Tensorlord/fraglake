# Map Prediction Testing Strategy

## Scope

Inference safety checks are split into three layers:

- Unit tests validate strict feature-contract behavior, active v2 payload validation, normalization behavior, deterministic rank generation, and retired-family compatibility errors.
- Integration tests execute the end-to-end inference pipeline (`run_prediction`) with mocked DB and model artifacts to validate orchestration (`SQL fetch -> model load -> prediction output`).
- Service contract tests validate active v2 routes `/predict/team-pick/unordered-v2`, `/predict/team-pick/ordered-v2`, and `/predict/leftover-v2`; retired compatibility routes are covered only for typed `model_family_retired` behavior.
- Registry tests validate stage resolution, version pins, and MLflow model loading for active v2 targets.
- Regression tests compare deterministic predictions against checked-in JSON fixtures to catch contract drift.

## Probabilistic Tolerance Rationale

Two tolerance bands are used:

- `DECIDER_SUM_TOLERANCE = 1e-6` in runtime contract validation for `p_decider` normalization invariants.
- Fixture regression absolute tolerance of `1e-9` for deterministic test doubles, to avoid false positives from floating-point representation while still detecting behavior drift.

Use `pytest.approx(..., abs=<tolerance>)` for probability comparisons.

## Fixture Update Policy

Fixtures live in `map_prediction_model/tests/fixtures/*.json`.

Update fixtures only when one of the following is true:

- The model I/O contract intentionally changes.
- Feature preprocessing or ordering changes intentionally.
- Ranking or normalization logic changes intentionally.

When updating fixtures:

1. Recompute expected outputs from the new intended behavior.
2. Document why fixture values changed in the PR/task description.
3. Keep tolerances unchanged unless there is a concrete numeric reason to widen or tighten them.
4. Require review from at least one owner of map prediction inference contracts.

## Remote MLflow E2E CI Gate

CI includes a remote-MLflow integration gate in `.github/workflows/map_prediction_ci.yml` that validates:

- register candidate models to an MLflow server,
- promote versions from `None` to `Production`,
- stage-based registry load for inference,
- required registry tags used by inference contract validation:
  - `feature_contract_hash`
  - `preprocessing_contract_hash`

The gate runs:

```bash
pytest -q map_prediction_model/tests/test_registry_loader.py -k remote_mlflow_e2e_register_promote_and_registry_load_for_inference_contracts
```

with `MAP_MODEL_MLFLOW_E2E_ENABLED=1` and server-backed URIs (`MAP_MODEL_MLFLOW_TRACKING_URI` /
`MAP_MODEL_MLFLOW_REGISTRY_URI` naming the remote server).

## Current Contract Test Inventory

- `map_prediction_model/tests/test_predict_match_maps_contract.py`
  - retired-family request/response validation only where needed for compatibility-window errors
  - v2 request validation, including `best_of=1` `not_applicable` handling for team-pick targets
  - v2 response invariants for `team_pick_unordered_v2`, `team_pick_ordered_v2`, and `leftover_v2`
- `map_prediction_model/tests/test_service_app.py`
  - active HTTP routing for `POST /predict/team-pick/unordered-v2`
  - active HTTP routing for `POST /predict/team-pick/ordered-v2`
  - active HTTP routing for `POST /predict/leftover-v2`
  - readiness/error handling around registry availability and active v2 model failures
- `map_prediction_model/tests/test_registry_loader.py`
  - registry resolution and loading for v2 registered model names
  - stage selection and version-pin coverage for v2 targets

## Documentation Consistency Pass

When updating contract or runbook docs, verify them against the current implementation before merging:

```bash
python - <<'PY'
from pathlib import Path

files = [
    Path("map_prediction_model/predict_match_maps.py"),
    Path("map_prediction_model/service_app.py"),
    Path("map_prediction_model/config/mlflow.yaml"),
]
for path in files:
    print(f"checked {path}")
PY
```

Then confirm the exact route names, inference modes, and MLflow registered model names still match the docs.

### Failure Triage

On failure, inspect CI artifacts in `map-prediction-ci-gates`:

- `.gate-results/mlflow_e2e_gate.json`:
  - failure reason,
  - tail of pytest stdout/stderr,
  - targeted triage hints.
- `.gate-results/mlflow_server.log`:
  - MLflow startup/runtime/backend-store errors.
- `.gate-results/mlflow_e2e_pytest.log`:
  - full pytest output for the E2E gate.

Most common causes:

1. MLflow server startup/health probe failure.
2. Registry promotion/load flow failure (stage mismatch, missing version readiness).
3. Missing or mismatched inference contract tags on promoted model versions.
