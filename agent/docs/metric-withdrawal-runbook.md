# Metric Withdrawal Runbook

This runbook is the procedure an operator follows to stop a governed metric from
being served after it is found to be wrong, mis-specified, or otherwise unsafe to
keep exposing. It also documents, honestly, what the procedure does **not** do —
there is no runtime kill switch for a single metric.

## 1. What "withdrawing" a metric means

The catalog (`packages/cs2-semantic-registry/src/cs2_semantic_registry/data/registry/metrics.yaml`) tags every
metric with `acceptance.status`, either `accepted` or `staged`. Every governed
surface (API, CLI, MCP, the planner) filters the catalog through
`SemanticMetricRegistry`'s `include_staged` parameter, which in turn is driven
by `Settings.semantic_registry.include_staged_metrics` (default `False`). A
`staged` metric is invisible on every surface that runs with the default
`include_staged_metrics=False` — see [Section 3](#3-the-eval-hole-a-withdrawn-metric-can-still-look-green)
for the one surface where that is not true.

Withdrawal is therefore implemented as **demotion**: flip the metric's
`acceptance.status` from `accepted` to `staged` in `metrics.yaml`. This is the
same status a metric has before it graduates to production. There is no
separate "withdrawn" status — demoting back to `staged` is the withdrawal
mechanism, and re-promoting to `accepted` is how a metric comes back.

## 2. Procedure

1. **Identify the metric id** to withdraw (e.g. `player.combat_rating`).
2. **Edit the catalog.** In `packages/cs2-semantic-registry/src/cs2_semantic_registry/data/registry/metrics.yaml`,
   find the metric's `acceptance` block and set:
   ```yaml
   acceptance:
     status: staged
   ```
   Leave every other field (`summary`, `evidence`, …) untouched — the acceptance
   history should still be readable for whoever re-promotes the metric later.
3. **Re-pin the checksum.** `SemanticMetricRegistry` computes a checksum over the
   validated catalog content and `get_registry()` refuses to boot
   (`_verify_default_registry_checksum_pin` in
   `packages/cs2-semantic-registry/src/cs2_semantic_registry/registry.py`) if the packaged
   catalog's checksum does not match the one pinned in
   `packages/cs2-semantic-registry/src/cs2_semantic_registry/data/registry/registry.lock.json`. An
   `acceptance.status` flip changes catalog content, so it **always** changes
   the checksum. After editing `metrics.yaml`, regenerate the lock file with
   the runbook's one command:
   ```bash
   cd agent
   cs2-agent registry pin --write
   ```
   (Without an installed entry point, the equivalent is
   `PYTHONPATH=src;../common/src;packages/cs2-metric-contracts/src;packages/cs2-semantic-registry/src;packages/cs2-metric-compiler/src python -m cs2_analytics_agent registry pin --write`
   — all five src roots, since the CLI imports the registry and compiler
   distributions.)
   This rewrites `registry.lock.json` (`registry_version`, `checksum`,
   `metric_count`, `accepted_count`) from the current catalog. Commit the
   regenerated lock file in the same commit as the `metrics.yaml` edit, with a
   message explaining the withdrawal. Never edit the lock file by hand; the
   `--write` flag is deliberately opt-in and is the only supported way to move
   the pin.
4. **Run the mocked eval suite** (`cs2-agent eval run --mode mocked --suite all`)
   to confirm the demotion did not silently change other outcomes — this is the
   same step `catalog.py`'s own checksum-mismatch error message tells you to run.
5. **Commit, PR, merge.**

## 3. This is NOT immediate — there is no runtime kill switch

`metrics.yaml` (and its pin, `registry.lock.json`) is loaded once at process
start (`catalog.py` module import) and is **baked into the container image** —
`deploy/Dockerfile.agent` copies `packages/cs2-semantic-registry/` into its
builder stage and installs the built wheel (the YAML catalog and the lock file
ship as package data inside the `cs2_semantic_registry` wheel, into
site-packages) at build time. A demotion committed to `metrics.yaml` has
**zero effect on a running deployment** until a new image is built and
deployed.

The withdrawal timeline is therefore:

```
edit metrics.yaml -> cs2-agent registry pin --write -> REBUILD image -> REDEPLOY
```

This is the **same deploy cycle as an image rollback** — there is no
lighter-weight path. The blast radius is smaller than a full rollback (one
metric's `acceptance.status` line changes, nothing else about the deployed
code moves), but the mechanics and lead time are identical: a build, then a
deploy, then a restart of the running container(s).

`Settings.semantic_registry.include_staged_metrics` is **all-or-nothing** for a
deployment — it is a single boolean that either exposes every staged metric or
none of them. It is not a targeted kill switch:

* It cannot hide **one specific accepted metric** while leaving the rest of the
  catalog untouched — the only way to hide one metric is the demotion in
  Section 2.
* Flipping it to `True` on a running deployment does the opposite of
  withdrawal — it exposes every staged metric catalog-wide, including any
  other metrics that are staged for unrelated (e.g. not-yet-graduated)
  reasons.

**There is no environment variable, feature flag, or admin endpoint that hides
a single named metric without a rebuild.** If a metric is actively producing
harmful output, the immediate mitigation is the same one available for any
other code defect: pause/rollback the deployment, or block the metric at the
edge (reverse proxy / WAF rule on `/metrics/{name}` and `/query` payloads
referencing that metric id) while the demotion above goes through the normal
build-and-deploy cycle. Neither of those is part of this repo's tooling today.

## 4. The eval hole: a withdrawn metric can still look green

`src/cs2_analytics_agent/evals/runner.py`'s `run_eval_suite` constructs its
planner with `include_staged_metrics=True` unconditionally:

```python
planner = build_planner(
    active_settings,
    executor,
    provider=provider,
    include_staged_metrics=True,
)
```

(`agent/src/cs2_analytics_agent/evals/runner.py`, inside `run_eval_suite`.)
The comment directly above that call explains why: the eval gate is also how a
**staged** metric earns promotion to `accepted`, so the eval
runner must be able to see staged metrics or a new metric could never
graduate.

The unintended side effect: **the same flag makes a *withdrawn* (demoted)
metric visible to the eval gate too.** `include_staged_metrics=True` cannot
distinguish "staged because it hasn't graduated yet" from "staged because it
was just pulled from production." If any golden/adversarial eval case queries
a metric you just withdrew, that case keeps compiling and executing exactly as
before (through the mocked or live provider), and `cs2-agent eval run` keeps
reporting `"status": "pass"` for it — even though every *other* governed
surface (`/metrics`, `/metrics/{name}`, `metrics list`, `cli metrics explain`,
and the three MCP tools/resources) has already stopped serving that metric
under the default `include_staged_metrics=False`.

**Operationally this means:** after withdrawing a metric, do not treat a green
`cs2-agent eval run --mode mocked --suite all` as confirmation the metric is
gone from every surface — it only confirms the *other* eval cases still pass.
Check the *live* surfaces (Section 2, step 4 runs the eval suite for other
reasons, not this one) directly, e.g. `cs2-agent metrics explain <id>` against
the deployed build, which should exit non-zero once the demotion has actually
been deployed (Section 3).

Closing this gap (making the eval runner distinguish "staged, pending
graduation" from "staged, withdrawn") is out of scope for this runbook; it is
recorded here so the gap is documented rather than silently assumed away. See
`agent/tests/test_metric_withdrawal_runbook.py` for a regression test that
encodes this exact gap (the eval gate keeps reporting a withdrawn metric)
alongside proof that the 8 other governed surfaces correctly go dark.
