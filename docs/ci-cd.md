# CI/CD

All automation is GitHub Actions, defined in [`.github/workflows/`](../.github/workflows/). There are 17 workflows.
The design follows three rules:

1. **One workflow per component, path-filtered.** A pull request that touches `agent/` runs the agent gates and
   nothing else; a change to the shared [`common/`](../common/) package fans out to every component that imports it.
   Workflows list their own file in their `paths:` filter, so changing a workflow always exercises it.
2. **Gates are scripts you can run locally.** Where a gate has real logic (test-count floor, release lockfile,
   API-surface check, coverage floors) it lives in a script under the component, and the workflow only calls it.
   The commands are listed per component in [development.md](development.md).
3. **Releases are deliberate.** Anything that publishes an artifact is triggered by a tag or by a manual
   dispatch, re-runs the quality gates first, and refuses to overwrite an existing release.

## Workflow overview

| Workflow | Trigger | What it checks, builds or releases |
|---|---|---|
| **Agent CI** (`agent-ci.yml`) | PR and push to `main` touching `agent/**` or `common/**`; manual | `quality-gates`: pytest, import-linter layering contract, ruff, mypy (one run per distribution root), mocked eval suite, and on PRs a test-count floor against the merge target. `release-gates`: committed versions and pins equal what the generator computes; public API or schema changes require a version bump. `publish-index` (manual only): builds the five wheels and a PEP 503 index and uploads them as a workflow artifact. |
| **Agent Release** (`agent-release.yml`) | Tag `agent-v*` | Lockfile check, tag must equal the committed agent version, builds the agent image, verifies the image reports that version, pushes to GHCR. |
| **Bronze Quality Gates** (`bronze-quality-gates.yml`) | PR to `main` and push to `main` touching parser sources; manual | Go build, `go test ./...`, handler/clock/save-path coverage floors, a rule that parser changes must come with test changes, unit tests of the gate scripts, and an aggregate "Main Merge Gate" job. |
| **Bronze Parser Release Artifacts** (`bronze-parser-release.yml`) | Tag `v*`; manual | Re-runs the bronze gates; builds `linux/amd64` and `windows/amd64` binaries with a checksum manifest; builds and version-checks the parser container image; attaches assets to the GitHub release; pushes the image to GHCR. |
| **Common CI** (`common.yml`) | PR and push to `main` touching `common/**`, the price-table consumers or an env template; manual | Python 3.11 and 3.12 matrix: import gate, pytest, ruff, mypy, and a built-wheel gate that installs the wheel in a clean venv and imports it. |
| **Gold Pipeline Tests** (`gold-tests.yml`) | PR and push touching `gold/**`, `common/**` or the Power BI port script | `pytest gold/tests` (dbt project structure, SQL negative controls, lake-contract derivation, `dbt compile` checks) plus the dashboards lake-access test. No credentials. |
| **Gold Catalog Lint** (`gold-catalog-lint.yml`) | PR and push touching `gold/catalog/**` | Lints the semantic metric catalog, then runs negative controls: each seeded violation must fail its own lint rule. Kept separate so it never blocks unrelated work. |
| **Identity Resolution Tests** (`identity-resolution-tests.yml`) | PR and push touching the identity code; manual | Runs the identity dictionary tests against a real Postgres 17 service container, and **fails if any test is skipped**. |
| **Silver & Pipeline Maintenance Tests** (`silver-pipeline-tests.yml`) | PR and push touching `silver/**`, `pipeline/**` or `common/**`; manual | Runs an explicit, enumerated list of dependency-light test files (Delta maintenance guards, table-property manifest, DAG structure checks). It deliberately does not collect whole test directories; see [Known gaps](#known-gaps). |
| **Public Tree Guard** (`public-tree-guard.yml`) | PR and push to `main`, any path; manual | Runs the guard's own tests, then `python -m public_tree_guard check` over the tree: addresses, personal paths, e-mail addresses, secrets (gitleaks in a container), tracker-ID-shaped tokens, private paths, local-only files, Python compile and import resolution, the registry checksum pin. See [Public tree guard](#public-tree-guard). |
| **Lake Runs CI** (`lake-runs.yml`) | PR and push touching `lake_runs/**`, `platform_release/**`, `deploy/hosts/**`, the silver window entrypoint or the gold files the supervisor reads; manual | pytest for the lake-run supervisor and the delivery package, including a check of the delivered file set and line endings in the `git archive` of the commit. |
| **Map Prediction CI** (`map_prediction_ci.yml`) | PR and push touching `ml/map_prediction_model`, `ml/player_strength_rating`, `ml/tests` or `common/**`; manual | Runtime-dependency validation, lint, feature-contract schema gate, tests, a rating-publish test against a Postgres service, and an MLflow end-to-end gate against a locally started tracking server. Every gate runs, then a final step fails the job listing all failing gates. |
| **Map Prediction Feature Parity** (`map_prediction_feature_parity.yml`) | PR and push touching `ml/**` | `tests/test_feature_contract.py`: training-time and inference-time feature definitions must agree. |
| **Map Prediction Release** (`map_prediction_release.yml`) | Manual only | Model promotion: release-gate checks on a training report (candidate must be within a metric delta of a benchmark), then promotes a candidate model version in the MLflow registry. Defaults to dry-run; overriding failed gates requires a written reason and is recorded in an audit artifact. |
| **Map Prediction Retraining** (`map_prediction_retraining.yml`) | Manual only | Break-glass retraining run. Scheduled retraining is an Airflow DAG (`ml/airflow/dags`); this workflow only exists for when that stack is unavailable. |
| **Map Round Projection CI** (`map_round_projection_ci.yml`) | PR and push touching `ml/map_round_projection/**`, the duel rating it imports, or `common/**`; manual | Test-list guard, ruff, mypy, pytest over an explicit file list, then an aggregated pass/fail step. |
| **Player Duel Rating CI** (`player_duel_rating_ci.yml`) | PR and push touching `ml/player_duel_rating/**` or `common/**`; manual | Same structure as above, with the CPU PyTorch wheel and a Postgres service container for the publication tests. |

## Quality gates

| Gate | Where | What it protects |
|---|---|---|
| **Layering (import-linter)** | Agent CI | The agent is five packages in strict layers (contracts, registry, compiler, agent, plus shared `common`). Imports may only point downward; the contract resolves function-local imports that import smoke tests cannot see. |
| **Lint and types** | Agent, Common, ML (ruff, mypy) | Agent and common run full ruff and mypy; the ML packages run a narrower ruff selection (syntax errors and undefined names) and mypy with missing imports ignored. |
| **Test-count floor** | Agent CI (PRs) | The number of collected tests may not drop below the merge target. Deliberate deletions need a bounded waiver file. Tests cannot be quietly removed to get green. |
| **Test-list guards** | Round Projection, Duel Rating | The CI file list must equal the `tests/test_*.py` files on disk, so a new test file cannot be left out of the gate. |
| **No skipped tests** | Identity Resolution | A test that needs a real server must not silently skip when the server is missing. |
| **Coverage floors** | Bronze Quality Gates | Handler coverage at least 80 percent, clock packages at least 90 percent, parser save paths at least 70 percent (`parser/scripts/bronze_quality_gates.sh`). |
| **Tests must accompany parser changes** | Bronze Quality Gates | `parser/scripts/require_bronze_tests.sh` fails a diff that changes handlers, models, clocks or `go.mod` without touching a test file. |
| **Release lockfile** | Agent CI, Agent Release | Package versions and inter-package pins are generated from git history (patch number is the commit count of each source tree) and committed; CI recomputes them and fails on a difference. |
| **API-surface bump** | Agent CI | A change to a public API or schema surface without a MAJOR.MINOR bump fails. |
| **Data quality** | Gold (dbt tests, SQL negative controls), silver (DQ gates run in the pipeline) | Integrity invariants are asserted as zero-row dbt tests, and each query is itself proven by a negative-control test on a seeded defect. Silver runs fail when boundary rows (round start/end) are removed above a configured threshold. These checks run against real data in the lake, not in PR CI. |
| **Docs under test** | Common CI | `common` tests check that every documented lake-access variable is real and that none is read outside `lake_access`. |
| **No values in env templates** | Common CI | Every assignment in a tracked env template is empty unless its name is on a reviewed list of non-secret settings, and no value is a URL that carries a password. |
| **Public tree guard** | Public Tree Guard | Nothing private reaches the tracked tree: no address, personal path, e-mail address, secret or tracker-shaped token outside the allow-list, no file under a private directory. |

## Public tree guard

`python -m public_tree_guard check` runs from the repository root and exits 0 when every check passes, 1 when a check
has findings, 2 when it could not run (Docker or a package missing, an unreadable file). A finding names the file,
the line and the kind of problem; it never prints the matched text, so a leaked secret is not copied into a log.

| Check | Fails on |
|---|---|
| `addresses` | an IPv4 or IPv6 address that is not loopback or in a documentation range |
| `personal-paths` | a drive letter, a user home directory, a `/srv/<name>` or `/mnt/<drive>` path |
| `emails` | an e-mail address outside the GitHub noreply domain |
| `secrets` | a gitleaks finding (containerised; the triaged false-positive classes are in `public_tree_guard/gitleaks.toml`) |
| `tracker-ids` | a token with the shape of an issue-tracker ID (the project prefix, an optional hyphen or underscore, three or four characters, optional child numbers dotted or glued to them as digits), in a file or in a path |
| `private-paths` | a path under a private directory, an agent-instruction file, or a link into a private directory |
| `local-only` | a local-only file that git would commit |
| `compile`, `imports` | a Python file that does not compile; an import of the tree's own packages that does not resolve in the tree |
| `registry-pin` | the semantic-registry checksum pin disagrees with the registry YAML |

Every check is a closed grammar or a structural check; none is a word list over free text. Matches that are
synthetic values or false positives are accepted one by one, with a reason, in
`public_tree_guard/allowlist.json` (exact text or prefix, optionally limited to files). The names only the
maintainers know (account handles, private package and directory names, exact tracker IDs) are passed at run time with
`--extra-tokens FILE`, one literal per line, and are never stored in the repository. `--skip CHECK` leaves a check
out and says so in the output.

## Release flows

```mermaid
flowchart LR
  subgraph Parser["Go parser"]
    T1["tag v*"] --> G1["bronze quality gates"]
    G1 --> B1["linux + windows binaries<br/>+ SHA256SUMS"]
    G1 --> I1["container image"]
    B1 --> R1["GitHub release assets"]
    I1 --> P1["GHCR"]
  end
  subgraph Agent["Agent"]
    M2["manual dispatch"] --> G2["lockfile + API gates"]
    G2 --> W2["5 wheels + PEP 503 index"]
    W2 --> X2["workflow artifact"]
    T2["tag agent-v*"] --> G3["lockfile + tag==version"]
    G3 --> I2["agent image"] --> P2["GHCR"]
  end
  subgraph ML["Map prediction model"]
    M3["manual dispatch"] --> G4["release gates on<br/>training report"]
    G4 -->|pass or audited override| PR["promote version<br/>in MLflow registry"]
  end
```

**Go parser.** Pushing a `v*` tag re-runs the bronze gates, then `parser/scripts/build_release_artifacts.py`
builds binaries for `linux/amd64` and `windows/amd64` and writes a `release_manifest.json` and `SHA256SUMS`.
The container image is built from `parser/Dockerfile` (a `scratch` image holding the static binary), and the
workflow runs it with `--version` and compares the output against the manifest before pushing. Details:
[`parser/docs/release_artifacts.md`](../parser/docs/release_artifacts.md).

**Agent wheels.** The agent ships as five independently versioned wheels (shared `cs-platform-common` plus four
`cs2-*` distributions). After a source change the author runs
`python -m scripts.release.generate_release --write` from `agent/` and commits the result; CI verifies it. A manual
dispatch of Agent CI builds all five wheels and a static PEP 503 index as a workflow artifact; publishing it to an
index host is a separate, operator-run step (`scripts/release/publish_index.sh`). All five must be installed in one pip invocation
because the agent exact-pins its siblings. The tag-triggered **Agent Release** is a separate path that publishes
the container image, not the wheels. See
[`agent/docs/deployment/release_pipeline.md`](../agent/docs/deployment/release_pipeline.md).

**ML model.** Models are not released by tag. A maintainer dispatches **Map Prediction Release** with a candidate
and a previous (rollback) registry version. The first job checks the training report against benchmark and metric
gates; the second job changes the registry only if those pass (or an audited override is given), and a dry-run is
the default. The weekly retraining that produces candidates is an Airflow DAG; see
[components/machine-learning.md](components/machine-learning.md).

## Runners

All workflows run on GitHub-hosted runners. The real-demo integration corpus is not in the repository; see the [parser README](../parser/README.md).

## Known gaps

- **Silver and pipeline test coverage in CI is intentionally narrow.** The full `silver/tests` and
  `pipeline/tests` trees include legacy PySpark and Airflow-parsing suites that are heavy, order
  dependent or known red, so CI runs only an explicit list of clean files. The rest runs locally and during the
  windowed lake runs (see [development.md](development.md)).
- **Data-dependent checks do not run in PR CI.** dbt data tests and the silver ground-truth replay need lake
  access; they run on the batch host before and after a rebuild, and their results are recorded in the runbooks.
- **Some ML gates are advisory in shape.** The ML workflows run every gate with `continue-on-error` and fail in a
  final aggregation step, which gives complete feedback in one run but makes the individual step icons green.
  Look at the final "Enforce quality gates" step.
- The Bronze Parser Release workflow combines a tag trigger with a `paths:` filter, which can silently skip a tag
  push; the Agent Release workflow documents this footgun and deliberately omits the filter.
