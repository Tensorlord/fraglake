# Data model

How a Counter-Strike 2 match is represented in the platform's tables: which entities exist, what one row
means (the grain), and which keys identify it. The details of how the tables are produced are in the
[data lakehouse overview](components/data-lakehouse.md), the [silver layer](../silver/README.md) and the
[gold layer](../gold/README.md).

## The shape of the game

A professional **match** (a *series*) is a best-of-1, best-of-3 or best-of-5. Each series is played on one or
more **maps**. A map is a sequence of **rounds**: first to 13 wins in regulation (24 rounds, sides swap after
round 12), then overtime in blocks of 6 rounds with a further side swap. Within a round **players** on two
**teams** (T and CT sides) produce **events** (kills, damage, flashes, grenades, shots, bomb actions, economy
changes) and a continuous stream of **state snapshots** (position, health, money, inventory).

```mermaid
flowchart TD
    M[Match / series<br/>match_id] --> MP[Map<br/>match_id + map_partition]
    MP --> R[Round<br/>+ round_num]
    R --> RI[Round instance<br/>+ round_start_tick]
    RI --> E[Events<br/>kill, damage, flash, grenade, shot, bomb, economy]
    RI --> S[State snapshots<br/>per player and per team, per tick]
    P[Player<br/>steam_id_64 and player_hltv_id] --- E
    T[Team<br/>team_id side slot and team_hltv_id] --- E
```

## Keys

| Key | Meaning | Rules |
|---|---|---|
| `match_id` | The series. It is the HLTV match id. | **Not per map.** A best-of-3 has one `match_id` and up to three maps. |
| `map_partition` | Which map of the series, 1 to 5. | Parts of every map-grain key. Bronze numbers a single-map (BO1) demo `0`; silver normalises it to `1` in every table. Values outside 1..5 are rejected. |
| `match_date` | Calendar date of the match. | The physical partition column of every silver and gold table. Always filter on it first. |
| `round_num` | The round within a map. | In silver, the score sum after the round (rounds decided so far). Round 0 is warm-up. |
| `round_start_tick` | The tick at which a round attempt started. | A replayed, restarted or restored round keeps its `round_num`; `(match_id, map_partition, round_num, round_start_tick)` identifies the *round instance*. |
| `tick`, `event_id` | Position in the demo; the in-game event or snapshot identity. | `event_id` links the event-state tables to `event_index`. Some old rows have a NULL `event_id`. |
| `steam_id_64` | The player's Steam account. | The player key in event and state tables (`killer_steam_id`, `victim_steam_id`, ...). Steam id `0` is a bot or an unresolved slot. |
| `team_id` | The in-round **side** slot of a team: 2 = T, 3 = CT. | Not a stable team identity: it flips at every side swap. |
| `player_hltv_id`, `team_hltv_id` | The resolved HLTV identity. | Added by silver identity resolution; NULL when unresolved. Resolution state is carried in `*_identity_status` columns. |
| `team_identity_key` | A per-map team slot key in gold. | `hltv:<id>` or the slot's latest clan name; exactly two per map; swap-invariant (derived from the starting side). |

The most important invariant: **every map- or round-grain key includes `map_partition`**. Omitting it has
silently collapsed whole series and understated counts by a large factor, so before excluding any "duplicate"
row, prove that duplicates exist under the full key.

## Entities and where they live

```mermaid
erDiagram
    MATCH_METADATA ||--o{ ROUND_EVENTS : "match_id, map_partition"
    ROUND_EVENTS ||--o{ KILL_EVENTS : "round_num, round_start_tick"
    ROUND_EVENTS ||--o{ DAMAGE_EVENTS : "round_num"
    ROUND_EVENTS ||--o{ ECONOMY_EVENTS : "round_num"
    ROUND_EVENTS ||--o{ PLAYER_STATES : "round_num, tick"
    ROUND_EVENTS ||--o{ TEAM_STATES : "round_num, tick"
    EVENT_INDEX ||--o{ PLAYER_EVENT_STATES : "event_id"
    EVENT_INDEX ||--o{ TEAM_EVENT_STATES : "event_id"
    MATCH_METADATA ||--o| EVENT_STATE_AVAILABILITY : "match_id, map_partition"
    MATCH_METADATA ||--o{ DQ_REJECTED_MAPS : "match_id, map_partition"
    MATCH_METADATA {
        bigint match_id
        bigint map_partition
        date match_date
        string map_name
        int team1_hltv_id
        int team2_hltv_id
    }
    ROUND_EVENTS {
        bigint match_id
        bigint map_partition
        int round_num
        bigint start_tick
        bigint end_tick
        int ct_score
        int t_score
        int winner_team_id
    }
    KILL_EVENTS {
        bigint match_id
        bigint map_partition
        int round_num
        bigint round_start_tick
        bigint tick
        bigint killer_steam_id
        bigint victim_steam_id
    }
    PLAYER_STATES {
        bigint match_id
        bigint map_partition
        int round_num
        bigint tick
        bigint steam_id_64
        int team_id
    }
```

### Bronze

Raw output of the Go demo parser, landed as Delta tables physically partitioned by `match_date`. Integer
enums, every event, raw values, no derived fields; the landing step adds `match_id`, `map_partition`,
`map_name` and `match_date`. The landing is idempotent per `(match_id, map_partition)`: that slice is
deleted before it is appended. Bronze is known not to be clean (rounded steam ids in some batches, duplicate
and conflicting rows, replayed rounds, duplicate recordings), which is why silver exists.

### Silver

Cleaned, enriched tables. Grain of each:

| Table | One row is |
|---|---|
| `match_metadata` | one map: teams, event, map name, match time |
| `round_events` | one decided round (score after the round, winner, end reason, duration) |
| `kill_events` | one kill |
| `damage_events` | one damage record |
| `flash_events`, `grenade_events`, `weapon_fire_events` | one flash, grenade or shot |
| `economy_events` | one pickup or equip change |
| `bomb_plant_events`, `bomb_defuses`, `bomb_pickup_drop_events` | one bomb action |
| `freeze_events` | one freeze-time change |
| `event_index` | one in-game event, with its round clock (`round_time_from_freeze_end`) |
| `player_event_states`, `team_event_states` | the state of each player (or team) at one event |
| `player_states`, `team_states` | the state of each player (or team) at one sampled tick, very large |
| `event_state_availability` | one map: whether event-state snapshots were captured |
| `dq_rejected_maps` | one rejected map and the reason |
| `unfinished_window_dates` | one date of a silver run that has not finished, and the id of that run; empty when every run finished |
| `map_kill_signatures` | one map: a digest of its kill sequences, team and clan names and kill layout, for the duplicate-recording and map-name checks of `dq_rejected_maps` |

All carry `match_id`, `map_partition` and `match_date` (`unfinished_window_dates` only `match_date`); round-level tables also carry `round_num`, and since
the round-instance work `round_start_tick`, `is_aborted_instance`, `is_post_round` and `round_instance_ordinal`.
Resolved identity columns (`player_hltv_id`, `player_canonical_name`, `player_team_hltv_id`,
`player_identity_status`, and the team equivalents) sit next to the raw steam id and clan name.

Silver time fields: `round_time_from_freeze_end` is seconds since the end of freeze time (the buy phase),
and `round_time_from_freeze_end_source` records where the value came from, because the parser does not set it
for every table.

### Gold (gold_v2)

Atom-level facts at fixed grains (details and keys in the [gold README](../gold/README.md)):

| Fact | Key |
|---|---|
| `fact_player_round` | `match_id, map_partition, round_num, player_steam_id` |
| `fact_team_round`, `fact_economy_round` | `match_id, map_partition, round_num, team_id` |
| `fact_match_player` | `match_id, map_partition, player_steam_id` |
| `fact_match_team` | `match_id, map_partition, team_identity_key, team_side, side_stint_number` |
| `fact_map_outcome` | `match_id, map_partition, team_identity_key` |
| `fact_opening_duel` | `match_id, map_partition, round_num` (first valid kill) |
| `fact_clutch` | `match_id, map_partition, round_num, clutch_team_id`, clutch start event |
| `fact_trade` | (`trade_event_key`, `death_event_key`) pair |
| `fact_weapon_usage` | `match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name` |
| `fact_position_sample` | `match_id, map_partition, round_num, player_steam_id, sample_offset_seconds` |
| `dim_player_identity`, `dim_team_identity` | player or team observed on a map |
| `held_maps` | `match_id, map_partition` (maps of matches with a player without an HLTV identity; published like the rest, listed so a consumer can leave them out) |

`kill_event_key` is a sha256 of tick, match, map, killer and victim, derived once in the cleaned-kills
intermediate. Display names come from identity resolution (canonical names), never from raw per-round names.

```mermaid
flowchart LR
    RB[int_round_base<br/>round spine] --> FPR[fact_player_round]
    RB --> FTR[fact_team_round]
    RB --> FER[fact_economy_round]
    KC[int_kills_clean] --> FPR
    KC --> FT[fact_trade]
    KC --> FOD[fact_opening_duel]
    FPR --> FMP[fact_match_player]
    FPR --> FTR
    FTR --> FMT[fact_match_team]
    FTR --> FMO[fact_map_outcome]
    FPR --> DPI[dim_player_identity]
    FTR --> DTI[dim_team_identity]
```

### Reference data and identity

Two Postgres schemas sit beside the lake: `hltv_metadata_bronze` (HLTV reference data: matches, teams,
players, rosters, rankings, transfers, per-map performances; loaded outside this repository; used as the ground
truth for rosters and for the ground-truth replay) and `identity_resolution` (the steam-id and team-alias dictionaries that silver
writes and reads). Gold attaches the former read-only for its identity and rank dimensions. A team's rank
and tier are joined as of the match date (`[valid_from, valid_to)` intervals), never as of today.

## Conventions that follow from the model

- **Round instances, not round labels.** Anything that counts kills or deaths per round keys on the round
  instance. In gold, a victim counts one death per round instance (the last). The duel-rating model's kill
  extraction rule, which follows the same instance logic, reproduces HLTV per-player kills and deaths exactly
  for 98.09 percent of player-maps on 8,645 maps (measured in a run of the duel-rating
  extraction).
- **Halves are round-number arithmetic.** Rounds 1-12 are half 1, 13-24 half 2, above 24 overtime. Side swaps
  happen before rounds 13, 28, 34, ... (not 25), so a side stint is not a half.
- **Missing state is not zero.** Absent event-state rows mean the parser did not capture them. They never
  mean zero money or nobody alive; check `event_state_capture_status` first.
- **Rates need identical populations.** A ratio's numerator and denominator must cover the same rows, NULLs
  are coalesced before arithmetic, and every division casts to a floating type. (The integer-division rule
  dates from the era when the same SQL also ran on Trino, where `BIGINT / BIGINT` truncates; it is cheap
  insurance on DuckDB too.)
- **Full-history validation needs full-history inputs.** An intermediate rebuilt per window holds only the
  last window after a run, so a validation joined to it silently under-covers.
- **Coaches and observers are not players.** They are flagged in silver (`is_non_player`) and excluded from
  team aggregates; gold's player-round roster admits only players who were alive and armed at a live sample.

## Related documents

[Data lakehouse overview](components/data-lakehouse.md) · [silver README](../silver/README.md) ·
[gold README](../gold/README.md) · [dashboards](../dashboards/README.md) ·
[gold spec cards](../gold/models/marts/gold_v2/specs/_crosscutting.md)
