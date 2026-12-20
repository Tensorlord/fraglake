# Deprecation decision: v1 promote/rollback registry scripts

## Scope

- `scripts/promote_model.py` (v1 occurrence/decider promotion, free-text `--reason`)
- `scripts/rollback_model.py` (v1 occurrence/decider rollback, free-text `--reason`)

## Authorization

The ticket's description header originally read "DEFERRED -- requires owner
sign-off." Owner (Tensorlord) signed off in a 2026-07-08 comment on the ticket and
retargeted the task to **deprecate** (not delete/harden) these two scripts.

## Compat-confirmation search (mandatory gate, run before any code change)

Goal: prove no live production caller invokes `scripts/promote_model.py` or
`scripts/rollback_model.py` (by file path or `-m` module form), scoped per
repo search-scoping rules (never grep from the `C:\path\to\workspace` root).

Commands run (from a worktree of the repository):

```
grep -R "promote_model\.py|rollback_model\.py|promote_model\b|rollback_model\b" ml/
grep -R "promote_model\.py|rollback_model\.py" pipeline/
grep -R "promote_model\.py|rollback_model\.py" .github/
grep -R "promote_model\.py|rollback_model\.py" docs/
grep -R "promote_model|rollback_model" ml/map_prediction_model/**/*.yml
grep -R "promote_model|rollback_model" ml/map_prediction_model/**/*.yaml
find . -maxdepth 3 -iname "compose*.yml" -o -iname "docker-compose*.yml"
```

### Result: CLEAN — no live production caller found

All hits resolve to one of:

1. The two scripts themselves (definition).
2. `ml/map_prediction_model/registry_loader.py`, which defines the underlying
   `promote_model()` / `rollback_model()` **functions** (out of scope for this
   task — not touched; still used internally by the gated v2 path's shared
   plumbing and re-exported by `ml/map_winner_model/mw_registry_loader.py` as
   a thin function-level adapter, which is a Python import, not a CLI
   invocation of `scripts/promote_model.py` / `scripts/rollback_model.py`).
3. Test coverage only: `tests/test_registry_scripts.py`,
   `tests/test_registry_loader.py`, `tests/test_registry_loader_retry_p02.py`,
   `tests/test_v2_docs_config_namespace.py`. Tests do not count as a
   production caller per the task's compat-confirmation gate.
4. A code comment in `ml/map_winner_model/config/mlflow.yaml` referencing the
   *function* name `promote_model` in prose, not the script file path.
5. Audit/planning notes describing the same weaker-gate finding this
   deprecation acts on. These are historical findings, not operational
   runbooks, and do not instruct operators to invoke the v1 scripts.

No Airflow DAG, GitHub workflow, Makefile, compose file, or cron config
invokes either script. The `.github/workflows/` directory exists, but none of
its workflows reference the v1 scripts (they use `promote_v2_model.py` instead).
`pipeline/` has zero references to either script.

The active operational runbooks (`ml/map_prediction_model/docs/runbooks/deployment.md`,
`ml/map_prediction_model/docs/runbooks/rollback.md`,
`ml/map_prediction_model/docs/registry_promotion_workflow.md`) already
exclusively document the gated `scripts/promote_v2_model.py` path (`promote`
and `rollback` subcommands) for the three live v2 targets
(`team_pick_unordered_v2`, `team_pick_ordered_v2`, `leftover_v2`) and
explicitly state that the legacy `occurrence`/`decider`/`ordered_matrix`
families are not eligible for v2 promotion. None of them reference
`promote_model.py` / `rollback_model.py`, so no runbook edit was required.

## Decision

DEPRECATE (do not delete, do not change gate behavior). Both scripts remain
fully functional. On invocation they now emit a `DeprecationWarning` plus a
stderr message pointing operators to the gated `scripts/promote_v2_model.py`
path. Removal is deferred to a follow-up task after a deprecation window.
