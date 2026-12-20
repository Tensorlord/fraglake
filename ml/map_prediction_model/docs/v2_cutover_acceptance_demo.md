# V2 Cutover Acceptance Demo

Run this checklist from the repository root:

```powershell
python .\map_prediction_model\scripts\run_v2_cutover_acceptance_demo.py
```

Use JSON output when attaching machine-readable evidence:

```powershell
python .\map_prediction_model\scripts\run_v2_cutover_acceptance_demo.py --format json
```

The release-bundle check reads `report_bundle_index.json` and `<target>/report_bundle.json` from
`--release-bundle-root` (default: the committed `map_prediction_model/reports/v2_release_bundles`). Point it at the
`v2_release_bundles/` directory of a retraining run to check that run's bundles:

```powershell
python .\map_prediction_model\scripts\run_v2_cutover_acceptance_demo.py --release-bundle-root .\map_prediction_model\reports\retraining_runs\<run_id>\v2_release_bundles
```

The demo proves the active product path is v2-only:

- Active HTTP prediction routes are exactly `POST /predict/team-pick/unordered-v2`, `POST /predict/team-pick/ordered-v2`, and `POST /predict/leftover-v2`.
- Retired compatibility routes `POST /predict` and `POST /predict/ordered` return HTTP 410 with `model_family_retired`.
- CLI `legacy` and `ordered` modes fail through the shared retirement contract before artifact resolution.
- Desktop presenter modes are exactly `team_pick_unordered_v2`, `team_pick_ordered_v2`, and `leftover_v2`, with an automated sample prediction for each mode.
- Retraining defaults validate as one run per v2 target and manual promotion only.
- Release bundles under the release-bundle root contain MLflow `models:/` registry references and passing gate summaries for all three v2 targets, and a same-version candidate carries an already-current/no-op handoff.
- Promotion and rollback runbooks target v2 registered models and require manual approval.
- `map_prediction_model/artifacts` is verified as generated output only with no `.joblib` binaries.

## Committed release bundles are not a registered release

The committed bundles under `reports/v2_release_bundles/` are the output of the retraining on unified dust
data, run with MLflow off. They are `gate_decision=no_go` / `do_not_promote` with no registered
candidate, and `report_bundle_index.json` lists one target. Run against them, the demo's
`release_bundles_and_registry_refs` check fails with that blocker; this is the expected state until the next
registered release regenerates the bundles with `retrain_job` (MLflow on).

The tests in `tests/test_v2_cutover_acceptance_demo.py` therefore do not read the committed bundles. They build
passing bundles in a temporary directory, carrying the registry versions of the last registered release (below), pass
that directory as the release-bundle root, and also check that a `no_go` bundle, a failed gate, an unregistered
candidate, a same-version bundle without a no-op handoff, or a missing target fails the check.

The registry evidence export `reports/v2_registry_evidence/registry_evidence.json` (2026-05-18) and its cross-check
against the committed bundles are retired: it described the dust2-trained release, and no committed bundle matches it
any more. A new registered release records its registry versions in its release bundles.

## Last registered release (2026-05-18, dust2-trained)

Dry-run probes from the acceptance run:

- `team_pick_unordered_v2` promotion dry-run passed with candidate version `4`, previous version `3`, and `promotion_handoff.status=promotable_candidate`.
- `leftover_v2` promotion dry-run passed with candidate version `3`, previous version `2`, and `promotion_handoff.status=promotable_candidate`.
- `team_pick_ordered_v2` is an already-current/no-op handoff: the release bundle reports candidate version `1` and current production or rollback version `1`, includes `promotion_handoff.status=already_current_no_op`, and explicitly forbids calling `promote_v2_model.py promote` with identical versions.

If any checklist item fails, create a follow-up task linked to the cutover task and attach the failing checklist output before closing the cutover task.
