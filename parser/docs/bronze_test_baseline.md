# Bronze Test Baseline and Change-Control Workflow

Last frozen baseline: 2026-05-24

This baseline is frozen after the bronze parser test rebuild landed. Future parser or dependency changes must preserve this gate state or update the baseline intentionally through the workflow below.

## Baseline Gates

The bronze parser baseline is enforced by `scripts/bronze_quality_gates.sh` with the following minimum coverage thresholds:

- `internal/bronze_handlers`: 80% minimum line coverage
- `internal/roundclock` + `internal/bombclock` average: 90% minimum line coverage
- parser orchestration/save paths in `cmd/bronze_parser`: 70% minimum average coverage across `SaveEvents`, `saveData`, `saveJSON`, `saveParquet`, `writeParquetByType`, `writeXitongParquetData`, and `getSliceLength`

The required suites and build checks are:

- `go build ./cmd/bronze_parser`
- `go test ./...`
- focused `cmd/bronze_parser` tests matching `Test(BronzeContract_|FixtureManifestCoverage|IntegrationHarnessFixtureCorpus|AssertScenarioExpectations|IntegrationParserForSideSwitchFixture|SideSwitchExpectation|Save|GetSliceLength|WriteParquetByType_)`
- package tests in `internal/bronze_handlers`, `internal/roundclock`, and `internal/bombclock`
- coverage checks for `internal/bronze_handlers`, `internal/roundclock`, `internal/bombclock`, and parser orchestration/save functions

## Test-Update Requirement

Any PR that changes parser or dependency surfaces must also include test updates. This is enforced by `scripts/require_bronze_tests.sh` for additions, copies, modifications, or renames in:

- `cmd/bronze_parser/**`
- `internal/bronze_handlers/**`
- `internal/models/**`
- `internal/roundclock/**`
- `internal/bombclock/**`
- `go.mod`
- `go.sum`

When any of the above paths change, at least one matching `_test.go` file must change in one of:

- `cmd/bronze_parser/**`
- `internal/bronze_handlers/**`
- `internal/models/**`
- `internal/roundclock/**`
- `internal/bombclock/**`

The enforcement script resolves the checked range from explicit arguments, `GITHUB_BASE_REF`, `origin/main`, or `HEAD~1..HEAD`, in that order. CI runs it before script unit tests and the bronze quality gates.

## CI Enforcement

`bronze-quality-gates` GitHub workflow enforces:

1. parser/dependency test-update requirement
2. script unit tests covering governance and fixture hydration scripts
3. bronze quality-gate suites and coverage thresholds

## Updating the Baseline

If baseline thresholds or required suites must change:

1. Update `scripts/bronze_quality_gates.sh`.
2. Update this document with the new baseline date and values.
3. Update `scripts/test_require_bronze_tests.py` if the parser/dependency enforcement surface changes.
4. Include test changes proving the new baseline behavior.
5. Link rationale in the issue/PR so downstream consumers can audit the change.
