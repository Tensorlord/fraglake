# Bronze Parser v1.0 Production Contract

This document defines the parser-owned v1.0 bronze output contract for production
consumers. It is the baseline for parser release work, manifest validation, and
Airflow integration.

## Contract identity

- Contract name: `bronze_parser_v1`
- `schema_version`: `bronze_parser_v1.1`
- Owning binary: `cmd/bronze_parser`
- Primary production format: parser-native Parquet
- Compatibility format: JSON, retained for local debugging and legacy comparison

The parser must write production outputs as Parquet files using the same table
stems listed below. JSON output may continue to use the same stems with `.json`
extensions, but JSON-to-Parquet conversion is not the canonical v1 production
path.

## Required parser-owned outputs

The v1.0 production contract requires the following parser-native Parquet files
for a successful production parse:

| Table stem | Production file | Parser ownership |
| --- | --- | --- |
| `round_events` | `round_events.parquet` | Round lifecycle events and round outcome facts. |
| `weapon_fire_events` | `weapon_fire_events.parquet` | Sampled weapon fire events according to parser flags. |
| `player_states` | `player_states.parquet` | Parser-sampled player state snapshots. |
| `flash_events` | `flash_events.parquet` | Flashbang event facts. |
| `economy_events` | `economy_events.parquet` | Economy and item pickup/drop/equip events. |
| `bomb_events` | `bomb_events.parquet` | Bomb plant, defuse, abort, explosion, pickup, and drop events. |
| `kill_events` | `kill_events.parquet` | Kill event facts and assist context. |
| `freeze_time_changed_events` | `freeze_time_changed_events.parquet` | Freeze-time state transitions. |
| `grenade_events` | `grenade_events.parquet` | Grenade throw, detonation, and trajectory facts. |
| `event_index` | `event_index.parquet` | Parser event identity index for event-linked snapshots. |
| `player_event_states` | `player_event_states.parquet` | Player state snapshots linked to indexed events. |
| `team_states` | `team_states.parquet` | Parser-sampled team state snapshots. |
| `team_event_states` | `team_event_states.parquet` | Team state snapshots linked to indexed events. |
| `damage_events` | `damage_events.parquet` | Damage event facts. |

Production validation should require this list unless an explicit future contract
version changes it. `game_flow_events` is not part of the required production
set.

## Optional and debug outputs

The following outputs are parser-owned when explicitly enabled, but are not
required for v1.0 production success:

| Table stem | File when enabled | Enablement boundary |
| --- | --- | --- |
| `game_flow_events` | `game_flow_events.parquet` | Optional/debug stream. Require it only when game-flow output is explicitly enabled. |
| `match_metadata` | `match_metadata.parquet` | Optional parser-observed metadata. Do not treat Airflow-enriched match metadata as parser-owned. |

`game_flow_events` may be useful for diagnostics such as phase changes and side
switch inspection. It must remain absent from default production-required output
lists unless a caller explicitly enables that stream and updates validation for
that run.

## Output format expectations

Production consumers should read parser-native Parquet directly from the parser
output directory. Airflow may keep JSON compatibility paths for migration and
debugging, but the production primary for v1.0 is not JSON-to-Parquet output.

Any `json_to_parquet` conversion or future Parquet-to-Parquet projection is
strictly an optional migration-evidence or diagnostic path for cutover
confidence. Those helpers may be used to compare legacy outputs, but they do
not define the canonical schema, required file set, manifest contract, or
production success criteria for parser v1.0.

Required production file names are derived by replacing the JSON compatibility
extension with `.parquet`. For example, `round_events.json` and
`round_events.parquet` refer to the same parser-owned table stem, but the Parquet
file is the production contract file.

The `_parser_manifest.json` must report `schema_version:
bronze_parser_v1.1`, the selected output format, feature flags, and the files
actually emitted. Manifest work must not make `game_flow_events` required unless
that feature flag is enabled for the run.

## Parser-native schema boundary

The parser-native schema is the schema represented by `internal/models` and the
writer mappings used by `cmd/bronze_parser`. Parser-owned fields include raw
event facts, raw enum code values, parser tick/time context, match IDs supplied
to the parser, event identifiers, and parser-captured state snapshots.

Airflow-enriched bronze Delta schema is a downstream schema. The parser contract
does not own fields that Airflow adds, derives, or normalizes during bronze Delta
loading.

Airflow remains responsible for enrichment such as:

- object storage keys and ingestion paths
- map names and match metadata from orchestration context
- demo identity, source dates, run IDs, and batch metadata
- Delta partitioning, upload columns, and table maintenance fields
- any compatibility conversion from legacy JSON paths during migration

Downstream jobs may project parser-native Parquet into enriched Delta tables, but
those enriched columns do not become parser-owned v1.0 fields.

Likewise, a downstream comparison or projection step must not become a required
production normalization layer between `cmd/bronze_parser` output and v1.0
contract validation.

## Magazine ammunition (`ammo_in_clip`)

`ammo_in_clip` is the `ammo_in_clip` column of `weapon_fire_events` and the `ammo_in_clip` field of each weapon in the
`inventory` JSON of `player_states` and `player_event_states`. It holds the value the demo parsing library reports:

- for a gun, the number of rounds in the magazine (in `weapon_fire_events`, the rounds left after the shot), `0` when
  the magazine is empty;
- for grenades, the knife and other equipment, `1`;
- `-1` when the demo has no value (in `weapon_fire_events` also when the event names no weapon).

The meaning changed with parser `v1.2.0` (demoinfocs-golang `v5.3.0`). Rows written by `v1.1.0` and older hold one
round less than the true count for a gun, and `4294967295` for an empty magazine. `schema_version` is unchanged,
because no column was added, removed or retyped: tell the two apart by the parser version.

Silver's `valid_ammo` filter keeps `weapon_fire_events` rows with `ammo_in_clip` from 0 to 50. The shot that empties a
magazine was therefore dropped from rows of the older parsers and is kept from `v1.2.0` on.

## Airflow default alignment

The Databricks DAG currently derives `PARSER_REQUIRED_PARQUET_FILES` from
`PARSER_REQUIRED_JSON_FILES` and uses `PARSER_OUTPUT_FORMAT=parquet` by default.
`game_flow_events.json` is appended to the required JSON list only when
`PARSER_ENABLE_GAME_FLOW_EVENTS=true`; therefore `game_flow_events.parquet` is
also required only for explicitly enabled game-flow runs.

This contract preserves that boundary: production-required validation covers the
required parser-owned table stems, while optional/debug validation is conditional
on the parser feature flags selected for a run.
