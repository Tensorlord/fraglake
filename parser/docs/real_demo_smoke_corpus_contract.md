# Real Demo Smoke Corpus Contract

This document defines the source-of-truth contract for real `.dem` fixtures used by
`TestIntegrationHarnessFixtureCorpus`.

## Contract location

- Manifest path: `cmd/bronze_parser/testdata/bronze/fixture_manifest.json`
- Manifest version: semantic version in `manifest_version`
- Fixture hydration target in repo: `cmd/bronze_parser/testdata/bronze/fixtures/`

## Storage strategy

Real fixtures are stored **outside this git repository** in the shared artifact store.
Only the manifest is versioned in git.

- External source-of-truth prefix: `s3://example-smoke-corpus/v1/`
- Bucket: `example-smoke-corpus`
- Active corpus prefix: `v1/`
- Per fixture object key: `fixtures[].storage_object`
- Per fixture object checksum: `fixtures[].sha256`
- Per fixture object size: `fixtures[].size_bytes`
- Local fixture directory is a cache/hydration location for local and CI runs.

Do not commit hydrated `.dem` files or fixture-store credentials to git.

## Required coverage and quality criteria

The corpus must remain representative for the smoke-harness invariants:

- MR12 baseline behavior
- Overtime with side-switch behavior
- Heavy grenade activity
- Bomb abort/retry behavior (plant_aborted/defuse_aborted)
- Truncated EOF partial-output behavior

Global quality gates are encoded in `quality_criteria`:

- `readable`: parser can open and decode fixture reliably
- `deterministic_invariants`: repeat runs preserve invariant checks
- representation booleans for MR12, OT, grenades, bomb states, and truncated fixture

## Fixture entry contract

Every item in `fixtures[]` must include:

- `id`: stable fixture identifier (used for test subtests)
- `relative_path`: local hydrated file path under fixture root
- `scenarios`: scenario tags used for broad coverage checks
- `source_owner`: owning team/contact for maintenance
- `source_uri`: provenance link for the source match/demo
- `storage_object`: external artifact key under source-of-truth prefix
- `sha256`: lowercase SHA-256 checksum of the uploaded object
- `size_bytes`: exact object size in bytes
- `provenance`: source and parser-evidence metadata for fixture curation
- `smoke_assertions`: fixture-specific invariants, currently:
  - `min_round_events`
  - `require_side_switch`
  - `require_bomb_abort_or_defuse_abort`
  - `require_grenade_events`
  - `allow_truncated_output`
  - `required_non_zero_streams`

Hydration tooling should copy from `s3://example-smoke-corpus/<storage_object>`
to `cmd/bronze_parser/testdata/bronze/fixtures/<relative_path>` and verify the
fixture checksum and size against the manifest before running integration tests.

Use the repository hydration helper for local development and CI:

```bash
python scripts/hydrate_bronze_fixtures.py

export CS2_RUN_INTEGRATION=1
export CS2_DEMO_FIXTURE_DIR="$PWD/cmd/bronze_parser/testdata/bronze/fixtures"
go test ./cmd/bronze_parser -run TestIntegrationHarnessFixtureCorpus
```

The helper defaults to `fixture_root_policy.repo_fixture_root` and downloads
every `fixtures[]` entry from the manifest's S3 source. It validates `size_bytes`
and `sha256` after hydration; use `--verify-only` when CI has already restored a
fixture cache and should fail rather than download missing or corrupt files.

S3-compatible runs can use either AWS CLI or MinIO client (`mc`) on `PATH`. The
helper maps the documented `S3_*` variables to the selected tool and never
requires Docker or Testcontainers for parser-only integration tests.

`game_flow_events` is optional/debug output. Fixture provenance may record
observed game-flow event counts, and scenario assertions may use it for
side-switch evidence, but it must not be listed as a production-required
non-zero stream in `required_non_zero_streams`.

MR12 round coverage is represented by each fixture's
`smoke_assertions.min_round_events` and recorded parser evidence rather than a
global fixed 24-round minimum. The current accepted `mr12_baseline` object emits
22 `round_events`; do not lower that fixture-specific invariant without
re-curating and documenting replacement evidence.

## v1 curated corpus

The v1 corpus is represented by uploaded objects under
`s3://example-smoke-corpus/v1/`:

| Fixture | Storage object | SHA-256 | Size bytes | Coverage |
| --- | --- | --- | ---: | --- |
| `mr12_baseline` | `v1/mr12_baseline.dem` | `7b156dfa3f53841dfa54162a51504f0ad8abe1c7018a020ba19330f7fe54ad60` | 484064856 | MR12 baseline; accepted local seed from `cmd/sandbox_parser/team-alpha-vs-team-bravo-m1-mirage.dem` |
| `overtime_sideswitch` | `v1/overtime_sideswitch.dem` | `e21dd6533e683cbb9289a70701dfb9db5d109ee0d835d7ce724aaeae87efe617` | 1062742029 | Overtime side switches, heavy grenade usage, and bomb abort/retry |
| `truncated_eof` | `v1/truncated_eof.dem` | `75317a16d5caa5fc718a43e80ee8864c6178ffa2fc4b92f5865dd6f78b3e2eae` | 104857600 | Truncated EOF partial-output behavior derived from the accepted local seed |

Parser evidence recorded during curation:

- `mr12_baseline`: 22 `round_events`, 483 `grenade_events`, 1 side-switch
  `game_flow_events` entry, and 1 bomb abort event.
- `overtime_sideswitch`: 42 `round_events`, 1048 `grenade_events`, 4
  side-switch `game_flow_events` entries, and 5 bomb abort events.
- `truncated_eof`: parser exited successfully with an unexpected-EOF warning
  and still emitted 6 `round_events`.

## Local and CI configuration

Local tooling and CI jobs should receive S3-compatible configuration through
secret-backed environment variables:

- `S3_ENDPOINT`: S3-compatible endpoint host or URL.
- `S3_REGION`: endpoint region when required by the provider.
- `S3_ACCESS_KEY`: access key for the fixture store.
- `S3_SECRET_KEY`: secret key for the fixture store.
- `S3_USE_SSL`: `true` for HTTPS endpoints, `false` for HTTP-only local MinIO.

Do not print or commit credential values. The endpoint and credentials should be
configured as CI secrets, not checked into repository files.

Lightweight pull-request CI runs the hydration helper's local unit tests without
downloading the full corpus. The real-demo integration test is not run in CI;
hydrate your own fixtures with `scripts/hydrate_bronze_fixtures.py` (it verifies
checksums and sizes against the manifest), then run the full parser integration
harness:

```bash
python scripts/hydrate_bronze_fixtures.py
CS2_RUN_INTEGRATION=1 \
CS2_DEMO_FIXTURE_DIR="$PWD/cmd/bronze_parser/testdata/bronze/fixtures" \
  go test ./cmd/bronze_parser -run TestIntegrationHarnessFixtureCorpus
```

Runtime fixture tests still use:

- `CS2_RUN_INTEGRATION=1`
- `CS2_DEMO_FIXTURE_DIR=/absolute/path/to/hydrated/fixtures`

## Credential scope

The steady-state local/CI credential should be least privilege for the fixture
corpus:

- Allow `ListBucket` on bucket `example-smoke-corpus` constrained to prefix
  `v1/*`.
- Allow `GetObject` on `example-smoke-corpus/v1/*` for hydration.
- Allow `PutObject` and `DeleteObject` on `example-smoke-corpus/v1/_probes/*`
  for provisioning and health probes.

Bucket creation should be performed with a separate provisioning credential, or
temporarily granted during provisioning and then removed.

## Provisioning probe

The store was provisioned and verified with CI-equivalent `S3_*` environment
credentials using MinIO client. Secret values were not printed.

Equivalent redacted probe:

```powershell
$bucket = 'example-smoke-corpus'
$prefix = 'v1'
$env:MC_HOST_cs2fixture = '<scheme>://<S3_ACCESS_KEY>:<S3_SECRET_KEY>@<S3_ENDPOINT>'

mc mb --ignore-existing "cs2fixture/$bucket"
mc ls "cs2fixture/$bucket/$prefix/"

$key = "$prefix/_probes/provisioning_probe_<uuid>.txt"
Set-Content -NoNewline -Encoding ASCII probe.txt 'fixture store probe'
$expected = (Get-FileHash -Algorithm SHA256 probe.txt).Hash.ToLowerInvariant()

mc cp probe.txt "cs2fixture/$bucket/$key"
mc cp "cs2fixture/$bucket/$key" probe.downloaded.txt
$actual = (Get-FileHash -Algorithm SHA256 probe.downloaded.txt).Hash.ToLowerInvariant()
if ($expected -ne $actual) { throw 'fixture store checksum mismatch' }

mc rm "cs2fixture/$bucket/$key"
mc ls "cs2fixture/$bucket/$prefix/"
```

This task does not upload the curated `.dem` corpus. Curation and checksum
recording belong to the downstream fixture corpus task.

## Add a new fixture

1. Upload the `.dem` file to artifact storage under the active corpus prefix.
2. Add a new `fixtures[]` entry in `fixture_manifest.json` with all required fields.
3. Ensure `scenarios` and `smoke_assertions` reflect the intended behavior.
4. If the new fixture introduces a new assertion type, extend:
   - `fixtureSmokeAssertions` in `cmd/bronze_parser/integration_harness_test.go`
   - assertion logic in `assertExpectedNonZeroEventCounts` and/or `assertScenarioExpectations`
5. Run tests:
   - `go test ./cmd/bronze_parser -run TestFixtureManifestCoverage`
   - `python scripts/hydrate_bronze_fixtures.py`
   - Optional full smoke run: `CS2_RUN_INTEGRATION=1 CS2_DEMO_FIXTURE_DIR=/path/to/hydrated/fixtures go test ./cmd/bronze_parser -run TestIntegrationHarnessFixtureCorpus`

## Replace an existing fixture

1. Upload replacement `.dem` artifact and keep old artifact available until CI is green.
2. Update only the affected fixture entry (`source_uri`, `storage_object`, and assertion fields if needed).
3. Re-run `TestFixtureManifestCoverage` and integration smoke harness.
4. If replacement changes intended behavior, bump `manifest_version`:
   - Patch: metadata-only update, no semantic behavior change
   - Minor: fixture additions or stronger assertions
   - Major: incompatible assertion semantics or scenario coverage changes
