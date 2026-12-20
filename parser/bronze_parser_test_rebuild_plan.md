# Bronze Parser Test Rebuild Plan

## Goal
Rebuild bronze parser test coverage from scratch with a modern, deterministic test strategy that protects parser correctness, schema stability, and downstream compatibility.

## Critical Rule (Mandatory)
Before **any** change to the bronze parser and/or its dependencies, I must ask you for explicit permission.

## Scope Under Test
- `cmd/bronze_parser/main.go`
- `internal/bronze_handlers/*.go`
- `internal/roundclock/clock.go`
- `internal/bombclock/clock.go`
- `internal/utils/*` used by bronze handlers
- bronze output persistence paths in `saveData/saveJSON/saveParquet`

## Dependency Map (for testing)
- Parser engine: `demoinfocs-golang/v5`
- Time context: `roundclock`, `bombclock`
- Event normalization and nil-safety: `internal/bronze_handlers`
- Output model contracts: `internal/models/events_bronze.go`, `player.go`, `team.go`, `match.go`
- Serialization: JSON and Parquet write paths in `cmd/bronze_parser/main.go`
- Downstream consumers (contract sensitivity): silver transformations expecting exact bronze fields

## Current State (to replace)
- Existing handler coverage is very low and inconsistent.
- `internal/handlers_tests` has package mismatch and is not a reliable baseline.
- Writer test setup is stale/misaligned with active dependencies.
- Result: old coverage should be treated as deprecated and replaced, not incrementally patched.

## Rebuild Strategy
1. Remove/retire deprecated test suites and flaky legacy fixtures.
2. Create a new test layout by test type:
   - `internal/bronze_handlers/*_test.go` for unit tests
   - `internal/roundclock/*_test.go`, `internal/bombclock/*_test.go`
   - `cmd/bronze_parser/*_test.go` for orchestration and save path behavior
   - `testdata/bronze/` for deterministic fixture inputs and golden outputs
3. Enforce strict CI gates on the new suite only.

## Test Strategy

### 1) Unit Tests (Primary)
Test each handler with table-driven cases:
- Bomb handler: full lifecycle (`plant_start`, `plant`, `plant_aborted`, `defuse_start`, `defuse`, `defuse_aborted`, `explode`, `pickup`, `drop`), pointer fields, attempt linking, nil player safety.
- Damage/Kill/Flash handlers: nil attacker/victim safety, team/clan capture, weapon and armor fields, bomb timing context propagation.
- Grenade handler: projectile/entity mapping, explode/effect windows, inferno lifecycle, grenade damage association logic (type match, thrower match, timing windows, dedupe).
- Economy handler: pickup/drop/equip, nil weapon, nil player, inventory snapshot integrity.
- Game flow/freeze-time handlers: state transitions and round context.
- Round handler: round start/end order, scores, winner/reason raw enums, missing game-state fallback.
- Weapon fire handler: sampling behavior and nullable weapon string path.

How:
- Table-driven tests with explicit expected structs (or targeted field asserts).
- Deterministic clocks/mocked context where needed.
- No network, no wall-clock dependencies.

### 2) Parser Integration Tests (End-to-End on Demo Fixtures)
Use a small curated demo set covering:
- Normal MR12 match
- Overtime/sideswitch match
- Demo with heavy grenade usage
- Demo with frequent abort/retry bomb interactions
- Incomplete/truncated demo (unexpected EOF path)

Validate:
- File presence by feature flag combinations
- Event counts are non-zero where expected
- Cross-file consistency (e.g., round numbers, bomb plant tick continuity)
- Metadata/tick-rate and sampling behavior

How:
- Run parser binary/test harness against fixture demos.
- Assert outputs against golden JSON snapshots (stable fields) plus invariant checks.

### 3) Contract Tests (Schema Stability)
Purpose: protect downstream silver layer compatibility.

Validate:
- All expected bronze files are emitted with expected top-level shape
- Required columns/JSON fields exist with correct nullability behavior
- Enum raw-code fields remain raw (no accidental transformations)

How:
- JSON schema assertions (or strict field presence checks).
- Add contract test fixtures mirroring real output samples from `temp/parser_validation/*`.

### 4) Writer & Serialization Tests
Validate:
- `saveData` behavior for JSON-only, Parquet-only, and both
- Empty slices: expected file/no-file behavior
- Unsupported type path returns clear error

How:
- Temp directory based tests, no external storage dependencies.

### 5) Non-Functional Tests
- Performance smoke: parse time and memory budget on representative demos.
- High-volume stress: weapon fires + state sampling enabled.
- Determinism: same input demo must produce equivalent output across repeated runs (ignoring generated match ID timestamp when required).

## Use Cases to Cover Explicitly
- Analyst needs accurate bomb timeline for plant/defuse attribution.
- Data platform needs stable bronze schema for silver jobs.
- QA needs confidence parser survives partial/corrupt demo endings.
- Engineering needs confidence feature flags do not silently skip required outputs.
- Product needs reliable round and team-state timelines for dashboards.

## Quality Gates (new baseline)
- `go test` pass for all rebuilt packages.
- Minimum line coverage targets:
  - bronze handlers: 80%+
  - clocks: 90%+
  - parser orchestration + save paths: 70%+
- Integration suite pass on fixture demos.
- Contract suite pass against expected bronze schema.

## Rollout Plan
1. Approve this plan and test directory layout.
2. Remove deprecated test suites.
3. Build unit tests per handler group.
4. Add integration fixtures and golden assertions.
5. Add schema contract tests.
6. Enable CI gates and coverage thresholds.
7. Freeze baseline and require new tests for every parser/dependency change.

Status: baseline frozen on 2026-05-24 in `docs/bronze_test_baseline.md`. The frozen gate is implemented by `scripts/bronze_quality_gates.sh`, the parser/dependency test-update rule is implemented by `scripts/require_bronze_tests.sh`, and CI runs both through `.github/workflows/bronze-quality-gates.yml`.

## Phase-1 Deprecated Test Deletion List (Approval Required)
Status: candidate list only. No deletion should happen until you explicitly approve.

Audit result (2026-02-17): approved cleanup completed. All listed legacy test files are absent in repository state and must stay retired.

### A) Delete Entire Legacy Handler Test Suite
Reason: targets `internal/handlers` (legacy API), not current bronze handlers in `internal/bronze_handlers`.

- `internal/handlers_tests/bomb_events_test.go`
- `internal/handlers_tests/collector_helper_test.go`
- `internal/handlers_tests/damage_events_test.go`
- `internal/handlers_tests/economy_events_test.go`
- `internal/handlers_tests/flash_events_test.go`
- `internal/handlers_tests/freeze_value_test.go`
- `internal/handlers_tests/game_flow_events_test.go`
- `internal/handlers_tests/grenade_events_test.go`
- `internal/handlers_tests/kill_events_test.go`
- `internal/handlers_tests/player_events_test.go`
- `internal/handlers_tests/post_freeze_equipment_test.go`
- `internal/handlers_tests/round_events_test.go`
- `internal/handlers_tests/weapon_fire_events_test.go`

### B) Delete Legacy Parser Package Tests (if parser package remains deprecated)
Reason: these tests target `internal/parser` legacy parser flows and historical demo-coupled behavior, not `cmd/bronze_parser`.

- `internal/parser/config_test.go`
- `internal/parser/interpolator_test.go`
- `internal/parser/parser_test.go`
- `internal/parser/sampler_test.go`

### C) Delete Legacy Writer Tests Bound to Old Data Models
Reason: these validate legacy `models.KillEvent`/old writer assumptions and include dependency mismatch (`segmentio/parquet-go`), while bronze parser writes bronze models via `cmd/bronze_parser` path.

- `internal/writers/json_writer_test.go`
- `internal/writers/parquet_writer_test.go`
- `internal/writers/writer_benchmark_test.go`

### D) Keep Existing Bronze Tests Temporarily (Not deletion candidates)
Reason: these are already aligned to bronze handlers and can act as seed examples while rebuilding.

- `internal/bronze_handlers/bomb_events_bronze_test.go`
- `internal/bronze_handlers/economy_events_bronze_test.go`

### E) Delete When Replaced (same PR/phase)
Once rebuilt equivalents exist, legacy tests above should be removed in one cleanup step to avoid mixed old/new semantics.

## Change-Control Reminder
Per your rule: any future parser/dependency code change requires your explicit permission before implementation.

Parser/dependency code changes must also include a matching `_test.go` update for the bronze parser, bronze handlers, model, round clock, or bomb clock test surface. `scripts/require_bronze_tests.sh` blocks pull requests that change parser/dependency paths without a test update, and `scripts/bronze_quality_gates.sh` keeps the rebuilt suites and coverage thresholds frozen unless this plan and the baseline document are intentionally updated together.

## Approval Record
- Approved by user on 2026-02-17.
- Approval statement: "I approve the bronze parser test rebuild plan and proposed test layout in bronze_parser_test_rebuild_plan.md."
