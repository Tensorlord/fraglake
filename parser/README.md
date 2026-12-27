# Bronze demo parser

A Go command-line parser that turns a Counter-Strike 2 demo (`.dem`) into raw, event-level Parquet tables: the **bronze** input of the CS2 data platform. It is built on [demoinfocs-golang v5](https://github.com/markus-wa/demoinfocs-golang) and deliberately does one thing: record what happened in the demo, with the game's own values, and leave every interpretation to later layers.

- Language and toolchain: Go 1.24.5, `demoinfocs-golang/v5` v5.3.0 built from [a fork with one fix](https://github.com/Tensorlord/demoinfocs-golang) (`replace` in `go.mod`), `xitongsys/parquet-go` v1.6.2 (see `go.mod`).
- Current build identity: `version=v1.2.1`, `schema_version=bronze_parser_v1.1` (defaults in `cmd/bronze_parser/main.go`; release builds override them with `-ldflags`).
- Status: used in production by the Airflow ingestion DAGs ([`../pipeline/README.md`](../pipeline/README.md)).

## Where it fits

```mermaid
flowchart LR
    DEM[".dem file<br/>(one map)"] --> P["bronze_parser<br/>(this module)"]
    P --> RAW["14 required Parquet tables<br/>+ _parser_manifest.json"]
    RAW --> AF["Airflow DAG<br/>validate, enrich, identity-resolve"]
    AF --> BR[("Bronze Delta tables<br/>(S3-compatible storage)")]
    BR --> S["Silver / gold"]
```

The parser knows nothing about HLTV, teams, rosters, object storage or Delta Lake. It reads one demo and writes files into a local directory. Everything that needs outside context (the HLTV match id, map name, match date, player identity, coach removal, Delta writes) is added by the pipeline. The boundary is written down in [`docs/bronze_parser_v1_contract.md`](docs/bronze_parser_v1_contract.md); the full story from demo to Delta table is in [`../docs/components/ingestion.md`](../docs/components/ingestion.md).

## What it emits

The parser stores **raw facts only**: every event it can observe, raw enum codes (team, hit group, weapon class, ...), game ticks and the demo's own values. It computes no aggregates, no round winners, no economy classifications, and it holds no weapon price table (the `equipment_value` columns are the game's own `EquipmentValueCurrent()`).

Required tables for a successful production parse (the same list is validated by the parser contract, the manifest and the Airflow DAG):

| Group | Tables |
| --- | --- |
| Events | `round_events`, `kill_events`, `damage_events`, `bomb_events`, `flash_events`, `grenade_events`, `economy_events`, `weapon_fire_events`, `freeze_time_changed_events` |
| Sampled state | `player_states`, `team_states` |
| Event-linked state | `event_index`, `player_event_states`, `team_event_states` |

Optional or debug: `game_flow_events` (a phase-change stream, off by default in the pipeline) and `match_metadata`. Each run also writes `_parser_manifest.json`.

### The manifest

`_parser_manifest.json` is the parser's receipt for a run: parser `version`, `commit`, `build_date` and `schema_version`, the selected output format, every feature flag, the list of files actually written with **row counts and SHA-256 checksums**, the required-output list, and start/end times. The pipeline reads it to record which parser build produced which data, and to detect a partial output before anything is landed. Contract checks are covered by `cmd/bronze_parser/contract_schema_test.go`.

## How it works

1. **One pass over the demo.** `main.go` opens the demo, registers handlers on the demoinfocs event stream and calls `ParseToEnd()`. Output is accumulated in memory per table and written once at the end by `SaveEvents`.
2. **One handler per domain.** `internal/bronze_handlers/` has a handler per event family (`kill_events_bronze.go`, `bomb_events_bronze.go`, `grenade_events_bronze.go`, ...). Each handler turns a demoinfocs event into a flat bronze row; the naming convention is `<Domain>EventHandlerBronze`, model `<Domain>EventBronze`, Parquet row `<Domain>ParquetRow`.
3. **Two small clocks.** `internal/roundclock` and `internal/bombclock` track time since freeze-time end (or round start as a fallback) and the bomb fuse (taken from the game rules, with a 40 s fallback). Every event row carries `round_time_from_freeze_end`, `bomb_time_since_plant` and `bomb_time_remaining`, so downstream code never has to reconstruct them.
4. **Round context, not round logic.** On each live `RoundStart` the parser stamps the current round number and `round_start_count` (the server's own restart counter, read from the game-rules entity) onto every following row. Warm-up rounds are skipped. The parser does not decide which round instances are "real"; that is a silver concern (restarts and restores are visible through `round_start_tick` and `round_start_count`).
5. **Event-linked snapshots.** For significant events (round start, bomb plant, freeze-time change, grenade events, ...) the parser appends a row to `event_index` with a stable `event_id` of the form `<match>:<round>:<tick>:<event_type>:<ordinal>`, plus one `player_event_states` row per player and two `team_event_states` rows. The source event row carries the same `event_id`, so "where was everyone when this happened" is a join, not a nearest-tick search.
6. **Tick-sampled state.** `player_states` and `team_states` are sampled every N ticks (`-sampling`, only after the first live round has started). Event-driven tables are not affected by the sampling rate.
7. **Truncated demos are salvaged.** An unexpected end of the demo stream (an incomplete server flush) is logged as a warning and everything captured so far is saved. A truncated fixture is part of the integration corpus.

Output formats are `json`, `parquet` or `both` (`-format`, CLI default `json`). Parquet is the production format and is written natively by the parser (compression `snappy` by default; `none`, `gzip`, `zstd`, `lz4` are available). JSON is kept for debugging and comparison.

## Directory structure

```
parser/
├── cmd/
│   ├── bronze_parser/     # the production binary: main.go (wiring, sampling, save), manifest.go,
│   │                      #   event_snapshots.go, plus contract / integration tests and testdata/
│   ├── afk_parser/        # standalone analysis tool: AFK, disconnect and short-handed-round report
│   └── sandbox_parser/    # scratch tool for inspecting kill/clock details of a demo
├── internal/
│   ├── bronze_handlers/   # one handler per event family (the bronze row builders)
│   ├── models/            # JSON-facing bronze models and Parquet row models (parquet struct tags)
│   ├── roundclock/        # round / freeze-time clock
│   ├── bombclock/         # bomb plant and fuse clock
│   ├── writers/           # JSON and Parquet writers
│   ├── utils/             # inventory snapshot helpers
│   ├── parser/            # older config/sampling/interpolation package, not imported by bronze_parser
│   └── legacy_tests/      # guard test that keeps retired legacy test suites from coming back
├── docs/                  # output contract, test baseline, fixture corpus contract, release notes
├── scripts/               # quality gates, test-change enforcement, release builds, fixture hydration
├── json_to_parquet/       # legacy JSON-to-Parquet converter (see "Legacy" below)
├── Dockerfile             # static linux/amd64 build into a scratch image
├── BUILD_INSTRUCTIONS.md  # flag reference and build notes
└── go.mod
```

## Build, run, test

```bash
cd parser

# build
go build -o bronze_parser ./cmd/bronze_parser

# print build identity (version, commit, build_date, schema_version)
./bronze_parser -version

# parse one demo into Parquet
./bronze_parser -demo path/to/demo.dem -output out/ -format parquet -sampling 32

# unit tests of the clocks, handlers and the parser entry point
go test ./...
```

Selected flags (all of them are defined in `cmd/bronze_parser/main.go`; `BUILD_INSTRUCTIONS.md` has the full table):

| Flag | Default | Meaning |
| --- | --- | --- |
| `-demo` | required | Path to the `.dem` file |
| `-output` | `./bronze_output` | Output directory |
| `-format` | `json` | `json`, `parquet` or `both` |
| `-parquet-compression` | `snappy` | `none`, `snappy`, `gzip`, `zstd`, `lz4` |
| `-sampling` | `8` | Sample `player_states` / `team_states` every Nth tick |
| `-enable-weapon-fires`, `-weapon-fire-sample` | `false`, `5` | Weapon-fire stream (high volume) and its 1-in-N sampling |
| `-enable-player-states`, `-enable-team-states` | `true` | Sampled state streams |
| `-enable-economy-events`, `-enable-player-events` | `true` | Economy and player lifecycle events |
| `-enable-game-flow-events` | `true` | Optional phase-change stream |
| `-enable-high-volume-events` | `false` | Jumps, footsteps |

The Airflow DAG does not use the CLI defaults: it passes `-format parquet` and reads the sampling rate (`PARSER_SAMPLING_RATE`, required, no default), weapon-fire sampling and feature flags from environment variables.

### Quality gates

```bash
./scripts/bronze_quality_gates.sh
```

The script builds the binary, runs the suites and enforces coverage floors: bronze handlers at least 80 %, the round and bomb clocks at least 90 % on average, and the orchestration/save paths in `cmd/bronze_parser` at least 70 %. A second gate, `scripts/require_bronze_tests.sh`, fails a change that touches the parser, models, clocks, `go.mod` or `go.sum` without also changing a `_test.go` file in those packages. Both run in the `bronze-quality-gates` GitHub workflow; the baseline and how to change it are in [`docs/bronze_test_baseline.md`](docs/bronze_test_baseline.md).

### Real-demo integration harness

`TestIntegrationHarnessFixtureCorpus` parses real demos (a regular MR12 map, an overtime map with side switch, grenade-heavy and bomb-abort scenarios, and a truncated demo) and asserts invariants on the output. The demos are **not** in git: only `cmd/bronze_parser/testdata/bronze/fixture_manifest.json` is, with the storage key, size and SHA-256 of each demo; the harness is skipped unless `CS2_RUN_INTEGRATION=1` is set and the fixtures are hydrated from an S3-compatible store (`scripts/hydrate_bronze_fixtures.py`). See [`docs/real_demo_smoke_corpus_contract.md`](docs/real_demo_smoke_corpus_contract.md).

## Release and versioning

Tag pushes (`v*`) run the quality gates, then build static `linux/amd64` and `windows/amd64` binaries and a container image, with `version`, `commit`, `buildDate` and `schemaVersion` injected through `-ldflags`. A `release_manifest.json` and `SHA256SUMS` accompany the binaries ([`docs/release_artifacts.md`](docs/release_artifacts.md)). The ingestion image does not build the parser; it installs a release binary only when its checksum matches the one the caller expects (`pipeline/scripts/install_parser_release.py`). The parser's `version` and `commit` end up in the pipeline's processing-ops table next to every parsed map, so any bronze row can be traced to the parser build that produced it.

## Design notes

- **Raw facts only.** Bronze is the ground truth for every later layer, so the parser never "fixes" data. Known defects of historical bronze (for example restarts and restores inside the row stream) are repaired at read time in silver, not by re-parsing; see [ingestion](../docs/components/ingestion.md#limits-and-honest-caveats).
- **Parquet written natively.** Earlier bronze batches went through JSON and a converter, which pushed nullable 64-bit identifiers through a floating-point column and rounded some Steam IDs. The parser now writes typed Parquet itself (dedicated row structs with Parquet tags in `internal/models/parquet_rows.go`), so identifiers stay `INT64`. The affected batches are listed in [ingestion](../docs/components/ingestion.md#limits-and-honest-caveats).
- **Contract over convention.** The set of required tables, the manifest and the schema version are an explicit contract (`docs/bronze_parser_v1_contract.md`) with tests, so the Airflow side can validate a parse without knowing the parser's internals.
- **Enrichment lives outside.** The `match_id` the parser writes is only a label derived from the demo file name; the pipeline overwrites it with the HLTV match id. Keeping HLTV knowledge out of the binary keeps it deterministic and testable with nothing but a demo file.

## Legacy and unsupported

- `json_to_parquet/` is the old JSON-to-Parquet converter. It is retained for migration comparison only; parser-native Parquet is the production path.
- `internal/parser/` (config, tick sampler, interpolator) predates the bronze handlers and is not imported by the bronze binary. Its former test suites are guarded as retired by `internal/legacy_tests`.
- The `-format json` output is a debugging aid, not a supported production path.

## See also

- [`../docs/components/ingestion.md`](../docs/components/ingestion.md): demo to bronze, end to end
- [`../pipeline/README.md`](../pipeline/README.md): the Airflow side that runs this binary
- [`../docs/components/data-lakehouse.md`](../docs/components/data-lakehouse.md): what silver and gold do with bronze
- [`BUILD_INSTRUCTIONS.md`](BUILD_INSTRUCTIONS.md), [`docs/`](docs/)
