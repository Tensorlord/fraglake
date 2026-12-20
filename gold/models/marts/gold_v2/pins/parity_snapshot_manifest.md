# Parity snapshot manifest — pinned Delta versions (P0.3b, DD14)

Pinned 2026-11-20T17:54:50.633374+00:00 by `gold/scripts/build_parity_snapshot_manifest.py`
against the lake bucket (`OVH_S3_BUCKET`) of that run. This is the **version pin
input for the M4.3 parity harness**: every comparison reads a table at
the Delta version recorded here, never at floating head.

- Legacy `warehouse/gold/` is FROZEN (08-18 re-scope; ML reads it directly), so
  its head versions are a stable parity baseline — the pin is belt-and-braces
  against any accidental write, and is the mechanism of record for gold_v2,
  whose head **does** move.
- Read mechanism (DD14): delta-rs `DeltaTable(path, version=N)` → pyarrow
  dataset → registered into the harness DuckDB process
  (`gold_pipeline.pinned_reads.register_pinned_table`). DuckDB's `delta_scan`
  has no version parameter (verified DuckDB 1.4.3) and is not used for pinned
  reads.
- Row counts are Delta-metadata counts; `max_match_date` is a single-column
  aggregate (`null` for tables with no `match_date` column, e.g. dims). No
  `SELECT *` was run against any table.
- Retention caveat (observed while verifying this pin): pinned versions
  are only readable while their data files survive VACUUM — legacy
  `warehouse/gold/dim_team` version 0 already 404s because its files were
  vacuumed, while recent versions read fine. Frozen legacy gold gets no new
  writes/vacuums, so its pins are stable; gold_v2 maintenance must NOT vacuum
  away a pinned version's files while M4.3 is consuming this manifest.
- Determinism proof for the pin mechanism:
  `gold/scripts/verify_pinned_read_determinism.py` (double cold-run, run1 ==
  run2 — never asserted against hardcoded literals).

## Pinned tables

| Layer | Table | Delta version | Row count | max(match_date) |
|---|---|---|---|---|
| `gold` | `agent_team_rank_asof` | 44 | 6,949 | — |
| `gold` | `dim_players` | 133 | 3,266 | — |
| `gold` | `dim_team` | 145 | 749 | — |
| `gold` | `gold_clutch_events` | 32 | 223,276 | 2026-05-27 |
| `gold` | `gold_clutch_events_base_rounds` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_clutch_events_roster` | 21 | 33,652 | — |
| `gold` | `gold_damage_sources` | 98 | 2,186,265 | 2026-06-29 |
| `gold` | `gold_economy_round` | 32 | 424,898 | 2026-05-27 |
| `gold` | `gold_economy_round_base_rounds` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_economy_round_run_scope` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_economy_round_team_event_states_scoped` | 20 | 303,338 | 2026-06-26 |
| `gold` | `gold_economy_round_team_round_keys` | 20 | 6,730 | 2026-06-26 |
| `gold` | `gold_economy_round_team_states_scoped` | 20 | 433,287 | 2026-06-26 |
| `gold` | `gold_economy_round_unavailable_team_rounds` | 20 | 0 | — |
| `gold` | `gold_match_player_summary` | 32 | 99,370 | 2026-05-27 |
| `gold` | `gold_match_team_summary` | 91 | 52,592 | 2026-06-29 |
| `gold` | `gold_objective_events` | 50 | 212,553 | 2026-05-27 |
| `gold` | `gold_opening_duels` | 50 | 212,165 | 2026-05-27 |
| `gold` | `gold_player_position_coverage` | 19 | 113,863 | — |
| `gold` | `gold_player_position_density` | 38 | 22,246,923 | 2026-06-29 |
| `gold` | `gold_player_position_density_total` | 30 | 18,976,032 | — |
| `gold` | `gold_player_position_samples` | 86 | 4,786,921 | 2026-06-29 |
| `gold` | `gold_player_round_stats` | 56 | 2,125,533 | 2026-05-27 |
| `gold` | `gold_player_round_stats_base_rounds` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_player_round_stats_damage_events_scoped` | 19 | 92,864 | 2026-06-26 |
| `gold` | `gold_player_round_stats_economy_events_scoped` | 19 | 313,218 | 2026-06-26 |
| `gold` | `gold_player_round_stats_flash_events_scoped` | 19 | 41,217 | 2026-06-26 |
| `gold` | `gold_player_round_stats_kill_events_scoped` | 19 | 23,514 | 2026-06-26 |
| `gold` | `gold_player_round_stats_kills_clean` | 19 | 22,661 | — |
| `gold` | `gold_player_round_stats_player_event_states_scoped` | 19 | 1,515,801 | 2026-06-26 |
| `gold` | `gold_player_round_stats_players_in_round` | 19 | 33,652 | — |
| `gold` | `gold_player_round_stats_round_capture_status` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_player_round_stats_run_scope` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_rejected_maps_keys` | 7 | 397 | — |
| `gold` | `gold_round_timeline_summary` | 94 | 246,140 | 2026-06-29 |
| `gold` | `gold_team_round_stats` | 124 | 492,072 | 2026-06-29 |
| `gold` | `gold_team_round_stats_base_rounds` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_team_round_stats_exact_team_round_base` | 20 | 6,707 | — |
| `gold` | `gold_team_round_stats_kills_clean` | 20 | 22,661 | — |
| `gold` | `gold_team_round_stats_round_capture_status` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_team_round_stats_run_scope` | 22 | 3,365 | 2026-06-26 |
| `gold` | `gold_team_round_stats_team_states_scoped` | 20 | 433,287 | 2026-06-26 |
| `gold` | `gold_trades` | 32 | 316,658 | 2026-05-27 |
| `gold` | `gold_utility_impact` | 50 | 1,654,124 | 2026-05-27 |
| `gold` | `gold_weapon_usage` | 32 | 2,073,678 | 2026-05-27 |
| `gold` | `map_radar_calibration` | 31 | 7 | — |
| `gold_v2` | `dim_player_identity` | 215 | 173,721 | 2026-09-27 |
| `gold_v2` | `dim_team_identity` | 239 | 34,704 | 2026-09-27 |
| `gold_v2` | `fact_clutch` | 244 | 388,478 | 2026-09-27 |
| `gold_v2` | `fact_economy_round` | 254 | 744,549 | 2026-09-27 |
| `gold_v2` | `fact_map_outcome` | 229 | 34,704 | 2026-09-27 |
| `gold_v2` | `fact_match_player` | 233 | 173,721 | 2026-09-27 |
| `gold_v2` | `fact_match_team` | 246 | 75,006 | 2026-09-27 |
| `gold_v2` | `fact_opening_duel` | 244 | 371,789 | 2026-09-27 |
| `gold_v2` | `fact_pistol_followup` | 230 | 173,463 | 2026-09-27 |
| `gold_v2` | `fact_player_round` | 272 | 3,724,285 | 2026-09-27 |
| `gold_v2` | `fact_position_sample` | 272 | 10,944,487 | 2026-09-27 |
| `gold_v2` | `fact_team_round` | 283 | 744,549 | 2026-09-27 |
| `gold_v2` | `fact_trade` | 258 | 548,607 | 2026-09-27 |
| `gold_v2` | `fact_weapon_usage` | 241 | 3,626,000 | 2026-09-27 |
| `gold_v2` | `smoke_window_terminal` | 281 | 18,040 | 2026-09-27 |
