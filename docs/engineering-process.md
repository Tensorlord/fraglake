# Engineering process

How this project is developed. It is a one-maintainer codebase built with heavy use of AI coding agents, so the
process is designed around one question: how do you keep agent-written changes correct, reviewable and
consistent when the person approving them cannot read every line? The answer is written specs, small bounded
tasks, independent review, tests that can fail, and one written home for each rule.

This page is descriptive. The repository contains the artifacts the process produces (specs, plans, gates). The rules
live once each, in the repository: [`CONTRIBUTING.md`](../CONTRIBUTING.md) for changes, [`AGENTS.md`](../AGENTS.md) for
coding agents, [`TESTING.md`](../TESTING.md) for checks, and the pages under `docs/`. Other pages link to a rule
instead of restating it.

## Spec, plan, waves, review

Non-trivial changes go through the same pipeline. Examples of the artifacts it produces are in
[`docs/planning/`](planning/) (for instance the silver data-integrity and boundary-rows specs and plans).

1. **Investigate and discuss.** An agent reads the relevant conventions and code first and verifies known
   findings rather than re-deriving them. Quantitative claims about the data are checked against the real lake
   before they go into a plan.
2. **Spec.** A short document states the problem with measured numbers, user stories with acceptance criteria,
   edge cases and what is out of scope. The maintainer approves it explicitly; the approval is recorded in the
   document header.
3. **Plan.** A second document breaks the spec into **waves** of tasks. Tasks in one wave are independent (no
   overlapping files); later waves depend on earlier ones. Each task has an objective, scope, acceptance
   criteria, how it will be tested and what the reviewer should focus on. Plans also state safety rules
   (for example: no task writes real data except an explicitly approved run task) and name smoke scenarios to
   run on the integrated change.
4. **Tracking.** The plan becomes an epic with child tasks and a dependency graph, so the next unblocked task is a
   query and not a judgement call.
5. **Waves.** An orchestrator session creates one git worktree and branch per task from an epic integration
   branch, runs an **implementer** agent in each, and merges finished tasks back. The implementer runs the tests it
   adds and returns a short completion report.
6. **Epic verification.** After the last wave the integration branch is caught up with `main`, then three things
   run: a **smoke check** (quick throwaway scripts that drive the integrated change on small real samples and
   check it is not wastefully slow), the **full check** (the repository's test and lint gates), and a single
   **review** of the whole diff against spec, plan and standards by an independent reviewer agent.
7. **Verification audit.** A separate auditor reads the evidence behind step 6: were the smoke scenarios actually
   performed on the real flow, did the full check really run and report its true result, and were any tests
   weakened. It re-runs a sample itself. Reviewer and auditor findings are classed as blocking, standards or
   note, and fixes loop until both approve.
8. **Human gate.** A person approves the merge. Anything that writes real data (a silver rerun, a gold rebuild)
   needs approval in the session on the trial numbers first.

Review loops are bounded, not open-ended: a deterministic review-to-fix loop has a fixed number of rounds, a
detector that stops when fixes make no progress, and a rule that the loop itself never merges. Each prior fix commit
is treated as untrusted and re-verified from scratch, and for harness-like tasks a static read of the diff is never
an acceptable approval.

Some changes outside an epic (small fixes, documentation) skip the waves: they are done on a branch and pass the
same gates and a review before landing.

### Evidence

Work that touches real infrastructure leaves a written record: what was run, the measured result, what could not be
verified, and corrections after review rounds.

## Testing philosophy

- **Test behavior through public interfaces.** Expected outcomes come from the spec or an independent fixture,
  not from the code under test. A golden output is reviewed against the spec when it is first created and on
  every change.
- **Small builders, one change per negative case.** Test data lives in the test: a builder creates a valid case
  and each negative case is that case with one change.
- **Negative controls.** A guard or data-quality query is trusted only after a test shows it fails on a seeded
  defect (the gold integrity tests, the catalog lint, the as-of leakage guards in ML). A check that cannot fail
  proves nothing.
- **Tests must not silently shrink or skip.** CI enforces a non-decreasing test count, an enumerated test list
  where a new file must be added to the gate, and "no test may be skipped" where a service is required.
- **Hermetic by default.** Tests inject fake credentials and use local fixtures; real-lake checks are explicit
  and opt-in. The ground-truth replay compares silver against an independent source (public match statistics) to
  judge data quality, rather than trusting the transform's own output.
- **Fit the test effort to the risk.** Large or subtle changes (silver identity and round logic, release
  tooling) are built test-first; small narrow changes get the simplest check that proves them.
- **Reproduce bugs first.** A bug fix starts from a failing test or a reproduced failure on real data.
- **Documentation is tested where it states a contract**, for example every documented lake-access variable
  must exist in code.

## Agent guardrails

- Agents work in isolated worktrees, never directly on `main`, and may not push or merge without an explicit
  instruction; the human merge gate is a design rule of the workflow.
- Hooks block unsafe commands in worker roles, and agent roles are limited to the tools they need (reviewers and
  auditors cannot edit source).
- Secrets never go into the repository or prompts. Credentials are read from the environment and
  redacted in every log and error path, and agents are told to treat a missing credential as a stop, not
  something to default.
- Structured reports: each agent returns a short, self-contained result, and the orchestrator states in plain
  language what the maintainer needs to decide.

## Honest limits

- CI covers part of the repository (see [ci-cd.md](ci-cd.md#known-gaps)); data-dependent checks run on the batch
  host, not in pull requests.
- The process is optimised for a solo maintainer with agent help: independent review is performed by agents,
  plus a final human decision. There is no second human reviewer.
