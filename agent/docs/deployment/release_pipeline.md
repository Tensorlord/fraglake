# Release pipeline: independent versioning + MinIO PEP 503 index (Phase 9)

This document is the complete runbook for the five first-party
distributions' versioning and release path. It is written so the owner can
cut a release from this document alone.

The five distributions (`cs-platform-common` is the shared L0 package used by
silver, gold, ml, the pipeline and the dashboards scripts as well;
it lives at the repo-root `common/`, outside `agent/`, and the agent ships it
so the image and the index carry exactly the code the agent was tested with):

| Distribution | Layer | Source tree (the "counted path") |
|---|---|---|
| `cs-platform-common` | L0 | `../common/src` (repo-root `common/`) |
| `cs2-metric-contracts` | L1 | `packages/cs2-metric-contracts/src` |
| `cs2-semantic-registry` | L2 | `packages/cs2-semantic-registry/src` |
| `cs2-metric-compiler` | L3 | `packages/cs2-metric-compiler/src` |
| `cs2-analytics-agent` | L4 | `src` |

## 1. The versioning scheme — ONE scheme for all five

Every distribution version is `MAJOR.MINOR.PATCH`:

- **MAJOR.MINOR is the part that was already meaningful**, and it is the ONLY
  part a human ever edits.
  - **L2 (`cs2-semantic-registry`): MINOR *is* the schema epoch.** It is
    derived mechanically from `REGISTRY_VERSION` in
    `packages/cs2-semantic-registry/src/cs2_semantic_registry/catalog.py`:
    `2026.07.v3` → `0.3.<PATCH>`. `REGISTRY_VERSION` is bumped when a
    `MetricDefinition` or `SemanticModel` FIELD changes — never for content
    changes to `data/registry/**`. Because the derivation is mechanical, a
    field change that bumps the epoch bumps MINOR, and a pure content change
    bumps only PATCH. Nothing re-types the epoch anywhere.
  - **L1 / L3 / L4: MAJOR.MINOR is the public API.** It lives in the
    package's own `_version.py` as `VERSION_BASE = "M.m"` and is bumped
    deliberately when the public API changes (the api-surface gate, §4,
    fails the PR if you don't). MAJOR stays `0` until the API is declared
    stable.
- **PATCH is auto-assigned** as
  `git rev-list --count HEAD -- <source tree>` — the number of commits
  touching the distribution's shipped source tree. Catalog content churn
  costs zero human decisions and stays monotonic along an append-only
  (merge-commit) history. Only `src/` trees are counted — deliberately:
  the generator rewrites each package's own `pyproject.toml`, and counting
  that file would make every regeneration invalidate itself. A
  metadata-only change (dependency edit, no code change) does not move
  PATCH; make a deliberate `VERSION_BASE` bump instead.
- **Every wheel is stamped with the commit sha** in a generated, gitignored
  `<pkg>/_build_info.py` (`__version__` + `__build_sha__`). Read it back at
  runtime:

  ```python
  import cs2_semantic_registry._build_info as stamp
  stamp.__version__, stamp.__build_sha__
  ```

  `logging_config.resolve_build_sha()` reads the same stamp (after
  `CS2_AGENT_BUILD_SHA`, before the `git` fallback), so audit logs carry it.

Versions are **computed by CI, never hand-edited**: the committed
`pyproject.toml` version lines and inter-distribution `==` pins are
generator output, kept honest by the lockfile gate (§4).

## 2. Day-to-day: what to run when you change a package

After any commit that touches a distribution's shipped source tree
(`src/` or `packages/*/src` — including `data/registry/**` content edits):

```bash
cd agent
python -m scripts.release.generate_release --write
git add -A && git commit -m "regenerate release artifacts"
```

`--write` recomputes the five versions, rewrites the five `pyproject.toml`
version lines (`common/pyproject.toml` included) and all seven
inter-distribution `==` pins (L2→L1, L3→L1/L2, L4→L0/L1/L2/L3), regenerates L4's committed `_registry_expectation.py` from
L2's `registry.lock.json`, and re-stamps the gitignored `_build_info.py`
files. If the committed state is stale, CI's lockfile gate fails the PR —
this is intentional, it is a lockfile check (like `uv lock`), not a
version check.

Line endings: the generator writes LF deterministically, and
`agent/.gitattributes` pins `text eol=lf` on every committed file it owns,
so a Windows checkout with `core.autocrlf=true` stays clean after
`--write` — no phantom-modified `git status` entries. If you add a new
committed generated file, add the same `eol=lf` rule (a test in
`tests/test_release_versioning.py` enforces the pin).

Special case — an intentional **catalog change** (metrics/models in
`data/registry/*.yaml`): run the existing pin first, then regenerate:

```bash
cs2-agent registry pin --write                              # existing pin step
python -m scripts.release.generate_release --write          # refreshes the L4 expectation
```

Special case — a **schema change** (a `MetricDefinition`/`SemanticModel`
field): bump `REGISTRY_VERSION` (e.g. `2026.07.v3` → `2026.07.v4`), then
both commands above. The epoch bump moves L2's MINOR (`0.3.*` → `0.4.*`)
automatically. If you change a field WITHOUT bumping the epoch, the
api-surface gate fails the PR.

Special case — a **public API change** in L1/L3/L4: bump `VERSION_BASE` in
that package's `_version.py`, then `generate_release --write`. If you
change the public surface without bumping, the api-surface gate fails the
PR and names the exact symbols that changed.

## 3. Dev install (unchanged)

Editable installs keep working exactly as before; the committed versions
and pins are always mutually consistent:

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -U pip
.venv/Scripts/python -m pip install -e ../common -e packages/cs2-metric-contracts \
  -e packages/cs2-semantic-registry -e packages/cs2-metric-compiler \
  -e ".[planner,mcp,query-engines]"
```

## 4. The gates that keep the scheme honest

All four gates run in CI (`.github/workflows/agent-ci.yml`) and are runnable
locally:

1. **Lockfile check** — `python -m scripts.release.generate_release --check`
   (CI job `release-gates`). Committed versions/pins/expectation must equal
   the generator output at HEAD. A PR that changes a distribution without
   re-running `--write` fails here.
2. **Changed-but-unbumped** —
   `python -m scripts.release.api_surface_gate --base <base-ref>`
   (CI job `release-gates`, base = PR base sha / push `before`). Computes a
   deterministic AST fingerprint of each distribution's public surface
   (L1/L3/L4: full public API; L2: the pydantic schema models only, since
   its meaningful version is the schema epoch) at HEAD and at the base ref.
   A changed fingerprint with an unchanged MAJOR.MINOR fails, naming the
   changed symbols. Body-only edits, docstrings, private (`_`) names and
   `_`-modules never fire it.
3. **In-container registry assertion** — L4 carries a committed, generated
   expectation of L2's `registry.lock.json`
   (`src/cs2_analytics_agent/_registry_expectation.py`). At boot, every
   governed surface (API `create_app`, CLI, MCP) asserts the INSTALLED L2's
   lock matches it (`registry_expectation.py`, wired through
   `composition.configure_registry_from_settings`). A container assembled
   from a mismatched wheel set (R9 stale-pin drift) fails AT BOOT, not at
   first query. This is committed rather than gitignored BY DESIGN: a
   build-time-generated expectation would always match whatever L2 got
   installed and could never fire.
   The assertion is **content-level, not version-level**:
   it compares the installed L2's `registry.lock.json` (`registry_version` +
   content checksum) and deliberately does NOT consult the L2 wheel's
   distribution version (`cs2_semantic_registry.__version__`). See §9 for the
   full rationale.
4. **No-clobber publish** — `publish_index.sh` HEADs every wheel key in the
   bucket BEFORE the first upload and FAILS the publish atomically if any key
   already exists: every colliding key is listed and not a single wheel is
   uploaded, so a collision can never leave earlier-sorting wheels orphaned
   in the bucket; a version that already exists in the bucket is never
   overwritten (the check fails closed on an ambiguous answer). The only
   override is the deliberate `--clobber` flag (§6). This matters for the hole PATCH
   monotonicity cannot close: a metadata-only change doesn't move PATCH, so
   without the guard a republish could silently overwrite a same-version
   wheel with different METADATA. Treat a collision as "you are re-releasing
   an unchanged package" and stop. The `simple/` index pages are exempt —
   they are index metadata rewritten on every publish by design.

## 5. The PEP 503 index (now on OVH Object Storage)

GitHub Packages does not host Python, so releases publish wheels to a
static PEP 503 flat index. **Since 2026-07-29 the index lives in
the `example-python-index` bucket on OVH Object Storage** (region `waw`); the
previous location, a MinIO bucket on the (now retired) VPS, was retired with it. **The bucket is private (since 2026-12-13)**: no object is anonymously
readable and `publish_index.sh` sets no ACLs, so a plain
`pip install --index-url https://<bucket host>/simple/` gets HTTP 403. Install
from the wheels instead, fetched with OVH credentials that may read the bucket:

```bash
aws --endpoint-url https://s3.waw.io.cloud.ovh.net \
  s3 cp --recursive s3://example-python-index/packages/ ./wheels/
pip install --find-links ./wheels cs2-analytics-agent
```

The first-party wheels resolve from `./wheels`; PyPI supplies only the
third-party dependencies. (Copy only `packages/`: the `simple/` pages are
trailing-slash keys, which `aws s3 cp --recursive` does not handle.)

Layout inside the bucket:

```
packages/<wheel files>.whl          # payloads, flat
simple/                             # root index page (object with trailing-slash key)
simple/<project>/                   # one project page per distribution (trailing-slash key)
```

pip GETs `<index-url>/<project>/`; the store returns the object at that exact
key, so project pages are uploaded as **trailing-slash object keys** with
`aws s3api put-object` (`mc` refuses such keys — verified). Anchors carry
`#sha256=` fragments; pip verifies payload integrity against them.

To publish to OVH (the standing target), pass the endpoint + OVH credentials:

```bash
export AWS_ACCESS_KEY_ID=<ovh-access-key> AWS_SECRET_ACCESS_KEY=<ovh-secret>  # REQUIRED (no defaults)
export PUBLISH_ENDPOINT_URL=https://s3.waw.io.cloud.ovh.net
bash scripts/release/publish_index.sh --index release-index --vps <vps-host>
```

(`--vps <vps-host>` names a staging host you control: the script stages and
uploads *from* that host over ssh; only the S3 endpoint changed. `PUBLISH_ENDPOINT_URL` defaults
to the retired `http://127.0.0.1:9000` for rollback rehearsal only.)

One-time bucket setup (`--init` creates the bucket; it stays private):

```bash
bash scripts/release/publish_index.sh --index /dev/null --vps <vps-host> --init
```

## 6. Cutting a release

Prerequisites: clean tree, `release-gates` green on the commit you are
releasing (i.e. `generate_release --check` passes and the commit is what
you think it is).

### Option A — CI (the normal path)

Actions → "Agent CI" → Run workflow (`publish-index` job). It verifies the
lockfile state, builds the five wheels + index
(`scripts/release/build_wheels.sh`, sha-stamped with `github.sha`) and uploads
`release-index/` as a workflow artifact. Publishing that index to an index host
is a separate, operator-run step: Option B with
`scripts/release/publish_index.sh`.

### Option B — by hand

```bash
cd agent
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...   # OVH S3 creds, REQUIRED (no defaults)
export PUBLISH_ENDPOINT_URL=https://s3.waw.io.cloud.ovh.net
bash scripts/release/build_wheels.sh                 # wheels -> dist/, index -> release-index/
bash scripts/release/publish_index.sh --index release-index --vps <vps-host>
```

`publish_index.sh` reads the S3 credentials from `AWS_ACCESS_KEY_ID` /
`AWS_SECRET_ACCESS_KEY` and fails with a clear error naming the missing
variable(s) if either is unset — there are no embedded defaults. The creds
are passed explicitly to the remote script over the ssh invocation.
`PUBLISH_ENDPOINT_URL` selects the upload target (OVH; see §5).

### Publishing a single distribution (`--only`)

To (re)publish just one distribution — e.g. after a deliberate `--clobber`
of one package — without touching the others:

```bash
bash scripts/release/publish_index.sh --index release-index --vps <vps-host> \
  --only cs2-semantic-registry
```

`--only <dist>` uploads only that distribution's wheel(s) and rewrites only
its `simple/<project>/` page; every other project (and the root `simple/`
page) is left untouched. The no-clobber guard applies unchanged to the
wheel keys selected for upload. The dist name must be one of the five known
distributions (`cs-platform-common`, `cs2-metric-contracts`, `cs2-semantic-registry`,
`cs2-metric-compiler`, `cs2-analytics-agent`) — a typo aborts loudly before
anything is staged. `--only` also works with `--local` for rehearsal (the
destination is NOT wiped in that mode; only the one project's files are
copied).

`build_wheels.sh` refuses to build with an `unknown` sha; from a plain
checkout the sha comes from git. To release a specific sha, set
`CS2_AGENT_BUILD_SHA` first.

**No-clobber (enforced, not a manual check):** `publish_index.sh` runs
`aws s3api head-object` for every wheel key before uploading and aborts the
whole publish if any key already exists in the bucket (fail-closed: an
ambiguous existence answer also aborts). A collision means you are
re-releasing an unchanged version — for a metadata-only change, bump
`VERSION_BASE` so PATCH monotonicity is not the only thing standing
between you and a silent same-version overwrite. The escape hatch is
`--clobber`: it overwrites, printing a
`WARNING: --clobber: overwriting existing ...` line per key, and is meant
for deliberate operator action only (e.g. replacing a wheel published from
a botched build that must not keep its version). To inspect the bucket by hand
(from a host holding the credentials in its environment — never print them):
`aws --endpoint-url "$OVH_S3_ENDPOINT_URL" s3 ls s3://example-python-index/packages/`.

### Verify the release (clean-machine install)

From any machine with internet access and OVH credentials that may read the
bucket (the index is private, §5):

```bash
aws --endpoint-url https://s3.waw.io.cloud.ovh.net \
  s3 cp --recursive s3://example-python-index/packages/ /tmp/relcheck-wheels/
python -m venv /tmp/relcheck && /tmp/relcheck/bin/pip install -U pip
/tmp/relcheck/bin/pip install --find-links /tmp/relcheck-wheels cs2-analytics-agent
```

The five first-party distributions exist ONLY in this bucket, so their
provenance is structural; PyPI is consulted solely for third-party deps.
Then verify versions and stamps:

```bash
/tmp/relcheck/bin/python - <<'PY'
import importlib, importlib.metadata
for dist, mod in {
    "cs-platform-common": "cs_platform_common",
    "cs2-metric-contracts": "cs2_metric_contracts",
    "cs2-semantic-registry": "cs2_semantic_registry",
    "cs2-metric-compiler": "cs2_metric_compiler",
    "cs2-analytics-agent": "cs2_analytics_agent",
}.items():
    stamp = importlib.import_module(f"{mod}._build_info")
    print(dist, importlib.metadata.version(dist), stamp.__build_sha__)
PY
```

The printed sha must resolve to a real commit (`git cat-file -e <sha>^{commit}`).

## 7. Local rehearsal (no VPS needed)

`bash scripts/release/local_rehearsal.sh` runs the whole path against a
local `python -m http.server` index: build → serve → clean-venv install →
version/sha/boot-assertion verification. Use it before touching the
pipeline itself.

## 8. The runtime image (Dockerfile.agent)

Unchanged contract: builder stage builds the five wheels, runtime stage
`pip install /wheels/*.whl` (do NOT switch to `uv sync`). Phase 9 changes
only HOW the wheels get their versions: the builder runs
`generate_release --write --stamp-only`, which reads the COMMITTED
pyproject versions (the CI-gated release state — the build context has no
`.git`) and stamps `_build_info.py` from the existing `BUILD_SHA` arg
(compose already passes it). Setting `CS2_RELEASE_PATCHES` switches the
builder to a full `--write` recomputation from the injected patch counts —
the env-var injection seam for builds whose versions must differ from the
committed state. The L4 boot assertion (§4.3) passes in this image by
construction: all five wheels come from one commit.

`cs-platform-common` is outside the `agent/` build context, so compose passes
it as the NAMED build context `common` (`build.additional_contexts: common:
../../common` on both services; Dockerfile `COPY --from=common . /common`, the
place `release_lib` resolves `../common/...` from the `/build` workdir). This
needs Docker Compose >= 2.17 with BuildKit; without the context the build
fails loudly ("pull access denied ... common").

### Pin churn (five distributions)

The common PATCH is the commit count of `common/src`, so EVERY commit that
touches `common/src` (from any component's task) moves the `cs-platform-common`
version and the agent's exact pin: `generate_release --check` then fails until
`--write` is run and committed (`common/pyproject.toml` and
`agent/pyproject.toml`). Rules: regenerate once after the last `common/src`
commit of a change set (a wave or a PR), never per task branch; keep merge
commits (append-only history keeps the counts monotonic); a metadata-only
change to common (an extras edit) needs a `VERSION_BASE` bump in
`common/src/cs_platform_common/_version.py`. A new public name in common's
non-underscore modules fires the api-surface gate (bump `VERSION_BASE`); keep
internals in `_`-modules. A distribution that does not exist at the base ref
(the PR that introduced `cs-platform-common`) is skipped by the gate. A PR that
touches only `common/**` runs Agent CI (path trigger) and, on `main`, the
deploy job.

## 9. Design decisions recorded

- **No runtime version selection.** Build-time `==` pins only.
- **No lockstep pin gate** (REJECTED): forcing L4's pin to equal HEAD's L2
  re-imposes lockstep, and PR CI cannot observe drift anyway (editable
  installs resolve path deps to the working copy). Instead: generated pins
  + lockfile check (gate 1) and the in-container assertion (gate 3).
- **No public PyPI.** The MinIO index is the only index that serves these
  distributions.
- **L2 MINOR = schema epoch, derived** — never re-typed, so it cannot
  drift from `REGISTRY_VERSION`.
- **Boot assertion is content-level, not version-level**. The L4
  boot tripwire (gate 3) asserts the INSTALLED L2's `registry.lock.json` —
  `registry_version` + content checksum — and deliberately does NOT also
  assert the L2 wheel's distribution version. Rationale:
  - The failure mode the tripwire exists for (R9 stale-pin drift: L4
    released against one registry catalog, container running another) is a
    *content/schema* mismatch, and that is fully caught: any catalog content
    change moves the checksum; any schema change is forced by the api-surface
    gate (§4.2) to bump `REGISTRY_VERSION`, which the assertion also checks.
  - The residual gap — an L2 wheel with identical lock content but different
    code (a different PATCH) — is bounded elsewhere: L4's wheel carries an
    exact `==` pin on L2 (pip resolves it at install time), the runtime image
    builds all five wheels from one commit (§8), and the no-clobber guard
    (§4.4) makes a same-version wheel with different bytes unpublishable.
    Closing this gap at boot would only fire on an operator deliberately
    overriding the pin, for a code-only drift with identical schema+content.
  - A version-level check would read packaging metadata
    (`__version__` → `_build_info` stamp → dist metadata), which in a dev /
    PYTHONPATH checkout resolves to the `0.0.0+unknown` sentinel — so the
    check would either break the dev loop or carry a skip-on-sentinel hole.
    The content check reads the lock data the process actually loaded, so it
    behaves identically in dev and in the container.
  - The thing queries depend on is the registry content, not the packaging
    label; assert the load-bearing property at the layer where it is
    load-bearing. The boundary is pinned by
    `tests/test_registry_expectation.py::test_boot_assertion_is_content_level_by_design` —
    discuss it before changing it.
- **No uv workspace** (considered, deliberately not introduced). The task
  mentioned a uv workspace for dev/CI dependency resolution. It was dropped
  because no acceptance criterion requires it and the one-invocation
  editable install (`pip install -e packages/... -e ".[...]"`, §3) already
  provides the dev/CI resolution semantics the workspace would have given —
  the resolver sees all five distributions satisfying each other's `==`
  pins in a single solve. Both release gates (`generate_release --check`,
  `api_surface_gate`) are stdlib+git only, so they run identically with or
  without uv. And the runtime image must NOT switch to `uv sync` regardless
  (§8): `Dockerfile.agent` keeps `pip install /wheels/*.whl`.
