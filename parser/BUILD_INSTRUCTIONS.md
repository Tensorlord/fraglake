# CS2 Demo Parser Build Instructions

This document provides step-by-step instructions for rebuilding the parser when making changes.

---

## Table of Contents
- [Bronze Parser (Go)](#bronze-parser-go)
- [Troubleshooting](#troubleshooting)
- [Notes](#notes)

---

## Bronze Parser (Go)

The bronze parser is written in Go and extracts raw event data from CS2 demo files.

### Prerequisites
- Go 1.24.5 or higher
- Demo file (`.dem` format)

### Building the Parser

```bash
# Navigate to the parser module directory
cd parser

# Build the bronze parser executable
go build -o bronze_parser ./cmd/bronze_parser
```

### Running the Parser

```bash
# Basic usage
./bronze_parser -demo <path-to-demo-file> -output <bronze-output-directory>

# Example
./bronze_parser -demo path/to/demo.dem -output bronze_output -verbose

# With custom options
./bronze_parser \
  -demo demo.dem \
  -output bronze_output \
  -sampling 8 \
  -enable-economy-events \
  -enable-player-states \
  -enable-team-states \
  -verbose
```

### Parser Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `-demo` | string | Required | Path to demo file |
| `-output` | string | `./bronze_output` | Output directory for bronze data |
| `-sampling` | int | `8` | Tick sampling rate (store every Nth tick) |
| `-enable-economy-events` | bool | `true` | Capture economy events (item pickup/drop/equip) |
| `-enable-player-events` | bool | `true` | Capture player events (connect, disconnect, team change) |
| `-enable-player-states` | bool | `true` | Capture player state snapshots |
| `-enable-team-states` | bool | `true` | Capture team state snapshots |
| `-enable-weapon-fires` | bool | `false` | Capture weapon fire events (high volume) |
| `-weapon-fire-sample` | int | `5` | Record every Nth weapon fire event |
| `-verbose` | bool | `false` | Enable verbose logging |
| `-pretty` | bool | `false` | Pretty-print JSON output |

### Legacy Parity Sampling Rate (`PARSER_SAMPLING_RATE=128`)

Production legacy bronze output was parsed at **sampling rate 128**. With
demoinfocs v5.2.0, `-sampling 128` reproduced the legacy bronze row counts
exactly (validated on matches 2395627 and 2395711). The current pin is in
`go.mod`. Demos recorded after the CS2 update of 2026-11-11 need v5.3.0 or
later: older versions stop with `nextByte: insufficient buffer`. v5.1.2 must
never be used: it panics on all GOTV demos.

The pipeline controls this through the `PARSER_SAMPLING_RATE` environment
variable (read by the Airflow DAGs and `pipeline/docker/parser_image/run_parser.py`,
which pass it to `-sampling`). The pipeline has no default for it; set
`PARSER_SAMPLING_RATE=128` for parity with legacy bronze data. Only the tick-sampled streams (`player_states`,
`team_states`) are affected by the rate; the event-driven streams are
identical at any rate. Lower rates increase tick-sampled stream volume.

### Bronze Output Files

The parser generates JSON files in the output directory:
- `bomb_events.json` - Bomb plant/defuse/explode events
- `damage_events.json` - Player damage events
- `kill_events.json` - Player kill events
- `flash_events.json` - Flashbang events
- `round_events.json` - Round start/end events
- `economy_events.json` - Item pickup/drop/buy events
- `game_flow_events.json` - Game phase changes
- `grenade_events.json` - Grenade throw/explode events
- `weapon_fire_events.json` - Weapon fire events (if enabled)
- `player_states.json` - Player state snapshots
- `team_states.json` - Team state snapshots
- `freeze_time_end_team_states.json` - Team states at freeze time end
- `match_metadata.json` - Match metadata

---

## Troubleshooting

### Parser Build Errors

**Error:** `cannot find package`
```bash
# Download dependencies
go mod download
go mod tidy
```

---

## Notes

- **Bronze parser** is stateless and deterministic
- Parser sampling rate affects data volume (lower = more data)
