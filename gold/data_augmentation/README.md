# CS2 Synthetic Gold Data Augmentation

The `cs2_synth` package builds deterministic synthetic inputs for the CS2 gold
table generator. Generation is seeded through `SeedManager`; repeated runs with
the same config and profile produce the same skeleton records.

Run all module commands from this `data_augmentation/` directory.

## End-to-End CLI

Profile the current gold schema with DuckDB over the OVH lake (requires the
`OVH_S3_*` variables; see `docs/development.md#configuration-and-secrets`).
`--catalog` is only a label recorded in the artifacts:

```bash
python -m cs2_synth.profile --catalog main --schema gold --out data/synthetic/gold/profile.json
```

Both `cs2_synth.profile` versions exist on purpose. Version 1 is the built-in
prior profile the generator uses without `--profile` (identity priors only, no
measured column metrics). Version 2 is what this command writes: per-column
`sql_type` and metrics measured from the lake, plus the embedded schema contract
(itself version 2). The generator only echoes `version` into `manifest.json`.
If the profiler cannot reach the lake (403, unreachable endpoint) it stops with a
`SchemaContractError` naming the table and the exception type; a table that is
absent from the lake is reported as missing.

Generate a tiny fictitious dataset with the epic CLI contract:

```bash
python -m cs2_synth.generate --catalog main --schema gold --matches 2 --seed 42 --identity-mode fictitious --out data/synthetic/gold --format parquet
```

Generate from the checked-in example config:

```bash
python -m cs2_synth.generate --config synthetic_gold.yaml --out data/synthetic/gold
```

Generate conditioned on a profile artifact while still remapping identities by
default:

```bash
python -m cs2_synth.generate --profile data/synthetic/gold/profile.json --matches 1000 --seed 42 --identity-mode conditioned --out data/synthetic/gold_conditioned
```

If `conditioned` mode is used without `--profile`, the generator uses a small
built-in default prior roster so local smoke runs still work. Real roster
conditioning requires a profile with structured `identity_priors`.

Validate an existing output directory:

```bash
python -m cs2_synth.validate --input data/synthetic/gold
```

Inspect outputs by opening `manifest.json`, `validation_report.json`,
`soft_rule_report.json`, `profile.json`, and the per-table Parquet files in the
output directory. The generator writes only local files in v1.

## Config Fields

`synthetic_gold.yaml` documents the supported local generation fields:

- `catalog` and `schema`: source namespace recorded in artifacts and used by
  profiling.
- `matches`: number of synthetic match-maps to emit.
- `seed`: deterministic root seed.
- `identity_mode`: `fictitious` or `conditioned`.
- `profile_path`: optional JSON profile artifact path. The CLI equivalent is
  `--profile`.
- `out`: output directory. The CLI `--out` override is commonly used to avoid
  overwriting prior runs.
- `format`: output dataset format. `parquet` is the default and only supported
  format.
- `report_only`: if true, hard-rule failures are still written to
  `validation_report.json` but do not force the generate process to exit
  nonzero. The default is false.
- `generate_silver`: unsupported v1 non-goal and must remain false.
- `preserve_real_ids`: unsafe local-only escape hatch for conditioned mode;
  disabled by default.
- `soft_rules`: `enabled`, `default_tolerance`, `fail_on_drift`, and
  `tolerance_overrides`.
- `rare_cases`: deterministic multipliers for clutches, eco wins, defuses,
  opening duels, multikills, late trades, and overtime.

CLI flags override the config file for the same fields.

## Generated Outputs

The generator writes exactly one Parquet dataset per current gold table:

- `gold_clutch_events`
- `gold_damage_sources`
- `gold_economy_round`
- `gold_match_player_summary`
- `gold_match_team_summary`
- `gold_objective_events`
- `gold_opening_duels`
- `gold_player_position_samples`
- `gold_player_round_stats`
- `gold_round_timeline_summary`
- `gold_team_round_stats`
- `gold_trades`
- `gold_utility_impact`
- `gold_weapon_usage`

It also writes:

- `manifest.json`: seed, effective config, identity mode, profile source,
  output format, package/version metadata, row counts, validation summary,
  soft-rule policy, and rare-case config.
- `profile.json`: the supplied profile artifact copied into the output
  directory, or the built-in default synthetic-prior profile when no profile is
  supplied.
- `validation_report.json`: hard-rule failures, soft drift warnings, checks,
  and table row counts.
- `soft_rule_report.json`: profile-vs-generated soft-rule metrics and drift
  statuses.

## Validation Exit Behavior

Hard-rule failures fail `python -m cs2_synth.generate` by default. Use
`report_only: true` or `--report-only` only when a local investigation needs the
reports and partial files despite invalid hard-rule results.

Soft-rule drift is report-only unless `soft_rules.fail_on_drift` is true. With
`fail_on_drift: false`, metrics whose drift exceeds tolerance are recorded as
`drift`/warning and the process can still exit zero if hard rules pass. With
`fail_on_drift: true`, out-of-tolerance soft-rule metrics are marked `failed`
and generation exits nonzero.

## V1 Non-Goals

This package does not generate silver event, tick, or player-state tables. It
does not write to the lake. It does not preserve real team/player IDs by
default. It does not train or run a deep generative model; v1 is deterministic,
profile-conditioned, and rule-based.

## Match Skeletons

`cs2_synth.generation.generate_match_skeletons(config, profile=...)` returns
match-map skeletons containing:

- common match columns: `match_id`, `match_map_id`, `map_number`, `map_name`,
  `match_date`, `event_id`, `event_name`, and `event_key`;
- exactly two team rosters and ten unique active players per match-map;
- fixed rosters for all rounds in that match-map;
- one T side and one CT side per round using the observed side convention
  `T=2` and `CT=3`;
- deterministic regulation and overtime side swaps;
- round winners, round-end reason names, and CT/T plus per-team score
  progression.

This layer intentionally writes nothing. Later table builders should
consume the skeleton instead of re-sampling match metadata or identities.

## Core Round Facts

`cs2_synth.round_facts.generate_core_round_facts(skeletons, config=..., profile=...)`
consumes match-map skeletons and emits structured records for:

- `gold_player_round_stats`: exactly ten player rows per generated round;
- `gold_team_round_stats`: exactly two team rows per generated round;
- `gold_economy_round`: up to two side/team economy rows per generated round.

The core builder preserves skeleton-provided match, team, player, side, score,
winner, and round-end fields. It samples only combat and economy fields, using
profile priors for buy type, player/team skill, KAST, ADR, kills, deaths,
assists, and opening-duel tendency when those priors exist. Player-round economy
snapshot fields that are unavailable in current gold remain null in this v1
contract.

`cs2_synth.validation.validate_core_round_facts(...)` enforces the hard-rule
surface for cardinality, player K/A/S/T coherence, one death per player, team
aggregate equality, opening flag consistency, skeleton score/winner alignment,
and economy ranges.

## Event-Like Gold Tables

`cs2_synth.event_tables.generate_event_tables(skeletons, core_facts, config=..., profile=...)`
consumes match-map skeletons and core round facts as its source of truth, then
emits structured records for:

- `gold_objective_events`: exactly one objective lifecycle row per round;
- `gold_round_timeline_summary`: exactly one ordered timeline row per round;
- `gold_opening_duels`: zero or one row per round, matching player/team opening
  flags from the core facts;
- `gold_trades`: conditional rows for deaths marked as traded in player-round
  facts, with trade lag buckets using `instant` `[0, 5)`, `fast` `[5, 10)`, and
  `late` `[10, 15]`;
- `gold_clutch_events`: conditional 1vN rows where the clutcher is the last
  alive player for their team and `clutch_win` follows the generated round
  winner.

`cs2_synth.event_validation.validate_event_tables(...)` checks objective
plant/defuse rules, timeline tick ordering and tick-difference columns, opening
duel alignment, trade participant/timing rules, clutch labels, and clutcher
team/opponent consistency. The event builder also returns a `soft_rule_summary`
with observed objective outcome, timeline profile, opening-duel, trade-bucket,
and clutch win-rate mixes for downstream tolerance reporting.

## Detail Round Tables

`cs2_synth.detail_tables.generate_detail_round_facts(core_facts, config=..., profile=...)`
consumes the core round facts and emits structured records for:

- `gold_weapon_usage`;
- `gold_damage_sources`;
- `gold_utility_impact`;
- `gold_player_position_samples`.

The detail builder treats player-round facts as the source of truth for combat,
identity, side, team, and round context. Weapon usage samples profiled weapon and
weapon-class values when available, enforces ratio math, and keeps weapon kills
equal to player-round kills. Damage sources are ranked deterministically and do
not exceed player-round `damage_dealt`. Utility impact emits one player-round row
with component counts that sum to `grenades_thrown`, flash counts aligned to
flash grenades, bounded flash assists, and bounded grenade damage. Position
samples use the default 10, 25, and 40 second offsets with
`nearest_at_or_after` sample selection and bounded deltas.

`cs2_synth.detail_validation.validate_detail_round_facts(...)` validates those
hard rules and fails closed for invalid ratios, negative counts, damage
over-allocation, utility sum mismatches, out-of-tolerance position samples, and
player/team/side identity drift.

## Match Summaries and Dataset Validation

`cs2_synth.summary_tables.generate_summary_tables(...)` emits:

- `gold_match_player_summary`, aggregated by match/map/player from
  `gold_player_round_stats` plus utility-impact totals;
- `gold_match_team_summary`, aggregated by match/map/team/side stint from
  `gold_team_round_stats`, economy rows, objective rows, and trade rows.

Rate fields use deterministic denominator handling. Bounded rates are clamped to
`0..1`, and `kdr_ratio` is calculated as `kills / max(deaths, 1)`.

The generator CLI now writes all 14 gold-table Parquet files plus
`manifest.json`, `profile.json`, `soft_rule_report.json`, and
`validation_report.json`:

```bash
python -m cs2_synth.generate --matches 2 --seed 42 --out data/synthetic/gold
```

The whole-dataset validator can also run independently against an output path:

```bash
python -m cs2_synth.validate --input data/synthetic/gold
```

`validation_report.json` separates `hard_rule_failures` from
`soft_rule_drift_warnings` and records table, column, rule, and row context where
available. The current hard-rule validator covers table/schema presence, common
columns, ID consistency, categorical values, roster and side rules, round grain,
score and winner progression, combat and objective rules, timelines, trades,
clutches, economy, utility, weapon and damage allocation, summaries, position
samples, null-sensitive player economy fields, and cross-table aggregate
consistency.

## Soft Rules and Rare Cases

Soft-rule calibration is report-only by default. `soft_rule_report.json` records
profile-vs-generated metrics with `observed`, `target`, `generated`, `drift`,
`tolerance`, and `status` values for map/event/date/round-count distributions,
side and buy-type balance, objective/timeline/clutch/trade mixes, weapon,
damage, utility, flash-assist, null-rate, identity-status, and skill-conditioned
player/team metrics. Tolerances can be configured globally or per table/metric:

```json
{
  "soft_rules": {
    "default_tolerance": 0.10,
    "fail_on_drift": false,
    "tolerance_overrides": {
      "gold_player_round_stats.map_distribution": 0.03,
      "headshot_rate": 0.05
    }
  }
}
```

Rare-case augmentation knobs are deterministic for the same seed/config and do
not resample identities, rosters, sides, scores, or winners outside the skeleton
contract. Multipliers above `1.0` increase targeted valid scenarios:

```json
{
  "rare_cases": {
    "clutch_multiplier": 8,
    "eco_win_multiplier": 3,
    "defuse_multiplier": 2,
    "opening_duel_multiplier": 1.5,
    "multikill_multiplier": 4,
    "late_trade_multiplier": 5,
    "overtime_multiplier": 2
  }
}
```

The effective soft-rule and rare-case config is copied into both the manifest
and soft-rule report so augmented datasets are auditable.

## Identity Modes

`identity_mode: fictitious` is the default. It creates synthetic team and
player IDs/names from a reserved namespace:

- IDs are at or above `900000000000`.
- Names start with `cs2_synth_team_` or `cs2_synth_player_`.
- If an observed profile contains IDs or names in that namespace, generation
  fails rather than risking a collision.

`identity_mode: conditioned` samples observed team/player priors from the
profile, but remaps IDs and names into the same synthetic namespace by default.
The source IDs and names are retained only as structured provenance fields.

`preserve_real_ids` exists only as an explicit local debugging escape hatch for
conditioned mode. It is disabled by default, unsafe for shareable/generated
outputs, and must not be used for any dataset that could be written outside a
local developer machine.
