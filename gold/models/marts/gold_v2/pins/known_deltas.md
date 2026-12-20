# Known-delta pins — 08-13 old-gold regression (rebuild shrink)

Pinned 2026-08-18 (plan step P0.3a). This file is the **documented known-delta input
for the M4.3 population-delta protocol**. Old `warehouse/gold/` is FROZEN — no root-cause
triage on the frozen layer (user decision 08-18). These pins exist so M4.3 parity compares
**intersection populations, never raw counts**.

## M4.3 regression pins (05-27 cohort)

Both columns below are **raw legacy old-gold counts at two points in time** — neither is a
gold_v2 measurement (no v2 marts existed at pin time; the manifest's `gold_v2` layer held
only `smoke_window_terminal`, 25 rows). The table documents the 08-13 rebuild shrink of the
old layer itself, which is why the frozen head is smaller than the migration-era pin.

| Pin | Old gold — migration-era pin (pre-08-13 rebuild; SUPERSEDED, versions vacuumed) | Old gold — current frozen head (= parity_snapshot_manifest pins; **the M4.3 baseline**) | Delta (head − migration-era) |
|---|---|---|---|
| `trades` | 366,832 | 316,658 | -50,174 (~-13.7%) |
| `player_round_stats` | 2,461,361 | 2,125,533 | -335,828 (~-13.6%) |
| `dim_team` | 696 | 749 | **+53 (count GROWTH)** |

- The ~-13.6% cohort shrink on trades / player_round_stats is a **known delta**, pinned —
  not a parity failure signal by itself.
- `dim_team` moves in the **opposite direction** (growth). Hypothesis on record: identity
  **over-split** (one real team resolving to multiple dim rows). Not triaged per the
  frozen-layer decision.
- **Directionality for M4.3 (read before judging any v2 count):** v2 built from intact
  silver should approximate the **migration-era** population (the pre-shrink pin), NOT the
  frozen head. On the 05-27 cohort the frozen side is the ~13.6% **smaller** side — a v2
  count ~13-16% ABOVE the frozen pin is the EXPECTED direction, not a population explosion.
  `dim_team` is the exception: 749 (frozen head) is the over-split side, so a correct v2
  lands at or below it.
- M4.3 usage: parity assertions must intersect old/new populations on natural keys before
  comparing measures; raw count equality against the frozen layer is **never** the gate.

## Silver integrity verdict (2026-08-18 regression run)

Report artifact: `<scratch>/silver_regression_report.json` (aggregate-only,
columnar-pruned delta_scan over OVH).

- **Silver intact.** All silver tables continuous 2026-01-24..2026-08-14 (160 partitions
  each). `player_states` 561,797,516 rows; `team_states` 114,228,594. The 43 gap dates are
  identical across every table = days with no ingested matches, not partition loss.
- **Event-state boundary:** `player_event_states` / `team_event_states` / `event_index`
  first partition **2026-02-26**, data hole **02-27..03-16**, continuous from
  **2026-03-17** (`EVENT_STATE_BOUNDARY`). Routing stays per match-map via
  `silver.event_state_availability` — never gate on a date threshold (see
  `specs/_crosscutting.md`).

### Gap-cluster cross-check (HLTV calendar + `match_metadata` ingest columns)

Per-cluster verdicts over the 43 gap dates (evidence: per-date `match_metadata` counts,
`ingest_date` activity, HLTV-calendar spot-checks via public secondary sources — direct
hltv.org fetch is Cloudflare-403 from this host):

| Cluster | Dates | Verdict |
|---|---|---|
| A | 02-24..02-25 | **Benign calendar gap.** Between PGL Cluj-Napoca final (02-22) and circuit resumption (02-26, PGL Bucharest quals; 319 maps). Backfill runs on 02-26/03-02 re-scanned 02-19..02-23 and wrote nothing for 02-24/25. |
| B | 06-27..06-28 | **Benign calendar gap.** Post-Major break weekend (IEM Cologne Major ended 06-21); normal low-tier ingestion on 06-26 and 06-29. |
| C | 07-01..07-29 (29d) | **Upstream ingestion pause, not silver loss.** `ingest_date` shows zero ingest activity 07-01..08-03; the 08-04 run backfilled only 07-30..08-01. Overlaps the genuine tier-1 player break, but HLTV-listed covered-tier matches were played in July (e.g. XSE Pro League 07-01..12) and never ingested. Silver partitions were never written for these dates — nothing was lost at the silver layer. |
| D | 08-02..08-07 | **Mixed.** 08-02..08-03 = ingest-pause tail (BLAST Bounty S2 final day 08-02 played, not backfilled). 08-04..08-07 calendar-quiet (PGL Belgrade 08-06..16 cancelled; EWC open qualifier lands 08-08 in our data, 19 matches). |
| E | 08-09..08-11 | **Benign calendar gap.** Between EWC open qualifier (08-08) and EWC main event (08-12, 6 matches ingested). |
| F | 08-13 | **Recency lag.** EWC 2026 group day 2 played; last ingest run is 08-14 and EWC demos for 08-13+ were not yet ingested. Neighbouring 08-12/08-14 ingested normally. |

Net: no evidence of silver-layer partition loss anywhere. Clusters C, D(08-02..03) and F
are upstream ingest-scope/pause/lag phenomena — noted for the record, out of scope for
P0.3a remediation.

## `dq_rejected_maps` quiet check — **quiet-confirmed**

The blank-clan-identity quarantine (`rejection_reason='blank_clan_identity'`, 397 rows,
2026-01-24..2026-05-06) stops growing after 05-06. Verdict: **legitimate quiet, not a stale
rejection feed.**

- Blank-clan rounds in `silver.round_events` collapse in lockstep with the rejections:
  Feb 3,939 → Mar 2,241 → Apr 2,184 → May 2 → Jun 9 → Jul 1 → Aug 0 (per-month,
  `match_date`-pruned aggregate).
- Every blank-clan round since 05-07 (12 total, isolated singletons) fails the canonical
  round_events eligibility predicate (`winner_team_id IN (2,3)` AND
  `round_end_reason_name NOT IN ('StillInProgress','Draw')`) — zero would-have-been-rejected
  rows. A broken feed would show eligible rows accumulating.
- Monthly rejection profile: Jan 2, Feb 178, Mar 110, Apr 106, May 1 (last: 2026-05-06),
  then none — mirroring the upstream blank-clan disappearance.

## Per-metric known-delta counts (WP0.1)

Pinned against the M4.3 parity intersection (legacy frozen head vs the later gold_v2 pin,
as_of the pinned snapshot ceiling).  Counts are **intersection grain matches / mismatches** from the
harness population-intersection run.

| Metric | Root cause | Matches | Mismatches |
|---|---|---:|---:|
| `fact_match_team.eco_round_win_rate` | C3 equipment-state drill-down (same axis as `fact_map_outcome.eco_round_win_rate`) | 519 | 53 |
| `fact_match_team.force_round_win_rate` | C3 equipment-state drill-down | 521 | 51 |
| `fact_match_team.full_round_win_rate` | C3 equipment-state drill-down | 568 | 4 |
| `fact_match_team.trade_efficiency` | v2 trade window 5s (`gold/catalog/policies.yaml:186-187`) vs legacy hardcoded 15s (`gold/models/marts/gold/gold_team_round_stats.py:231`) | 45 | 527 |
| `fact_match_team.trade_kill_share_team` | Same 5s-vs-15s trade-window definition delta | 45 | 527 |
| `fact_clutch.clutch_win_rate` | Legacy phantom clutch rows dominate; `int_kills_clean` hygiene component is tiny | 159 | 342 |
| `fact_clutch.clutch_attempts_per_player` | Legacy phantom clutch rows dominate; hygiene component tiny | 1,371 | 1,017 |
| `fact_clutch.clutch_conversion_leaderboard` | Legacy phantom clutch rows dominate; hygiene component tiny | 1,324 | 1,064 |

### Trade-window definition delta

- v2 canonical window is **5 seconds** (DD11/C4, `policies.yaml` `trade_window_seconds: 5`).
- Legacy `gold_team_round_stats.py:231` hardcodes the team-side trade-kill window at **15 seconds**;
  the 15s variant has no v2 home.
- Numerators scale accordingly; denominators are bit-identical at the intersected row grain.
- Both `trade_efficiency` and `trade_kill_share_team` inherit the same intended delta.

### Clutch root-cause correction

The dominant cause of `fact_clutch.*` drift is **legacy-side phantom clutch rows**, not the v2 hygiene
filter.  `gold_clutch_events` froze around **2026-05-27** (pre-silver-dedup) while sibling legacy marts
rebuilt through **2026-06-29**; this was independently corroborated via manifest `max_date`s.  Those
legacy rows contradict legacy's own frozen team/player-round facts.  The `int_kills_clean` hygiene
component is real but tiny: **35 attribution shifts across ~48k rows** (2 of 1,407 players).

### Last-death rule and live-tick player side

Two intended deltas against the parity baseline taken before the silver rebuild: `int_kills_clean` keeps
one death per victim per round instance (REC), so kills, deaths, assists, duels, trades and
clutches drop the repeated death records of voided attempts; `fact_player_round.player_team_id`
/ `player_side` come from the latest live tick instead of the MAX of event team ids, which
changes round-1 and swap-boundary rows. Numbers come from the T25 parity replay; this note
records the cause only, no figure.

### Player-round roster (replaced)

`fact_player_round` roster deltas against the parity baseline taken before the silver rebuild. An earlier
commit added the players that only have a boundary state (`int_player_round_state`) to the
roster (parity investigation: +295 rows on unchanged maps, 237 without activity, 290
bring a side to exactly five players, 4 rows give a side six). The current rule replaces it: a
round member is a kill, damage or flash actor, or a player with a live `player_states` sample
in the round who is alive with a weapon in hand at a live sample in any round of the map
(an earlier change widened the alive test from the round to the map, so a player dead at every sample
of a round without an event stays; a later change added the weapon condition because CS2 reports a
coach alive at freeze-time samples, never armed; the economy branch of `int_players_in_round` is
removed; the ghost-row filter also reads the `player_states` clan for a player with a kill, death,
assist or dealt damage elsewhere on the map, so an unresolved active player stays in his passive
rounds). The roster therefore grows
by the passive players the baseline lacked and shrinks by the coaches and observers that their
spawn economy rows kept in the baseline (legacy and old gold_v2); `rounds_played`, `kast_rounds`, `survived_rounds` and every per-round rate
denominator move with it, for all rounds. These rows are intended deltas, not parity failures;
the counts are not pinned here. The 2026-11-14 full rebuild ran the earlier boundary-state roster; the current roster has been in
the full rebuilds since 2026-11-19 (31 windows; repeated twice), and its
player-round counts were not re-taken.

### NULL-id match class

Re-labeled per DD24 adjudication: these matches are **"HLTV id missing on captured state stamps"**
(`freeze_time_start` stamps), NOT "unavailable capture".  The class is mixed null/non-null per
(team, map); legacy shows the identical byte-level class in its **83 NULL-id matches**.  The v2-only
window adds **18 extra matches** of this class, all benign.

### Economy spend

`fact_economy_round.purchases_per_round` is retired: silver has no purchase/buy
event rows, so parity on its former always-zero value was meaningless. Team
`freeze_spend` is the authoritative exact-boundary measure. Player `freeze_spend`
is an independent player event-state delta and is not expected to sum to team
spend in every round (96.98% parity in the measured sample); this is an accepted
known delta, with 24 residual mismatches and 6 incomplete player groups.

## Rebuilt silver under gold_v2 — full rebuild 2026-11-14

Parity baseline after this rebuild (decision 2026-11-15, replaces 33 pass / 0 fail / 17 known_delta
/ 21 blocked of the WP0.1 profile): **2 pass / 0 fail / 47 known_delta / 22 blocked** of
71 cases against the frozen legacy gold (47 = the 21 known deltas the full-rebuild parity run
reported plus the 26 below; 22 blocked cases: the legacy comparison SQL cannot run on the frozen
legacy columns or the catalog expression is prose). Against the WP0.1 profile the run also
moved known_delta 17 -> 21 and blocked 21 -> 22 on cases outside the 26; those movements were not
triaged here. The 33/0/17/21 profile assumed unchanged
silver.

Old gold_v2 (2026-08-20 pin, earlier silver) equals legacy on all 26 metrics below
(0 mismatching teams, same SQL and grain), so the deltas come from inputs, not formulas.
Causes: silver identity/team re-stamping (player team id changed on 10.9% of player-map rows);
round instances and numbering (pre-live/voided kill, damage and weapon-fire rows removed,
round counts changed on 55 maps; gold_v2 follows new silver exactly); the last-death rule;
the current player-round roster rule (event actors plus players
alive and armed at a live sample anywhere on the map, section "Player-round roster (replaced)"
above), which changes rounds_played, kast_rounds and survived_rounds. The rebuild that
produced the figures below still ran the boundary-state roster (last section).
Per-team mismatch shares are not magnitudes: the median relative difference over mismatching teams
is 0.3-1.4%. Scope is not a cause: the harness already compares the same population
(`match_date <= 2026-06-29`, matches present on both sides); about 30 legacy maps (0.3%) of shared
matches are absent from gold_v2 (rejected or purged in new silver), and restricting to maps present
on all three sides moves the fail shares by only 0.3-3.4 points. On 6,527 of 9,897 maps the silver
kill, round and damage counts are identical in old and new silver ("unchanged maps").

Method (read-only): three pinned sides with
the harness's own SQL and grain (new gold_v2 = full-run manifest, old gold_v2 = 2026-08-20 pin,
frozen legacy). Residual = share of mismatching teams/players on unchanged maps after correcting
the identity to the old one and, for the roster cases, excluding the rows the boundary-state roster
added. The current roster ran in the later full rebuilds but its
residuals were not re-counted, so the roster cases' residuals below are still those of the 2026-11-14 run. The parity
tally was re-taken at head by the smoke check: 2 pass / 0 fail / 47 known_delta / 22 blocked, unchanged.

| Metric (case) | Cause | Residual after correction |
|---|---|---:|
| `fact_team_round.defuse_success_rate` | identity re-stamping | 0.0% |
| `fact_team_round.plants_per_round` | identity re-stamping | 0.0% |
| `fact_team_round.round_win_rate` | identity re-stamping, round numbering | 0.2% |
| `fact_team_round.opening_kill_for_team_share` | identity re-stamping, silver kill rows | 0.4% |
| `fact_team_round.team_damage_per_round` | identity re-stamping, silver damage rows | 0.8% |
| `fact_team_round.team_kills_per_round` | identity re-stamping, last-death rule | 4.3% |
| `fact_match_team.defuse_success_rate` | team ids moved; defuse counts equal on all 13,052 keys | n/a |
| `fact_trade.avg_time_to_trade_event_mean` | identity re-stamping, last-death rule | 2.3% |
| `fact_trade.trade_speed_distribution` | last-death rule, silver rows (global shares, 2 of 3 buckets) | 66.7% of buckets |
| `fact_weapon_usage.kills_per_shot` | shots follow silver weapon-fire rows (~3e-4 relative), last-death rule | 32.8% |
| `fact_weapon_usage.headshot_rate` / `headshot_leaderboard` | identity re-stamping, last-death rule | 4.4% / 2.3% |
| `enemy_flash_duration_avg` (`fact_player_round`, `fact_match_player`) | identity re-stamping, silver flash rows | 2.7% |
| `fact_player_round.got_traded_share` / `fact_match_player.kdr` | identity re-stamping, last-death rule | 4.6% / 5.3% |
| `fact_player_round` adr, kast_rate, kpr, multikill_round_rate, survival_rate | identity re-stamping, roster (kpr and multikill also last-death) | 0.4 / 0.4 / 4.4 / 3.4 / 0.0% |
| `fact_match_player` adr, kast_rate, kpr, multikill_round_rate, rating_proxy | same causes | same |

A few 1-4 team residuals were not traced (likely steam-id repair). The harness lists the 26 in
`gold_pipeline/parity_harness.py` `_REBUILT_SILVER_DELTAS` with the cause text that lands in the
report's `deviation_notes`; `gold/tests/test_parity_harness_known_deltas.py` pins the set.

The older team-identity note on the team-round and match-team cases ("other v2 tables
still carry the defect until the full-history rebuild lands") is obsolete: the fix was rebuilt on
2026-11-14 and the team-grain deltas are the rebuilt-silver causes above. The five other
`fact_match_team` cases (eco/force/full/round win rate, win after opening kill) were already known
deltas and were not re-triaged.

### Player-round roster in the 2026-11-14 rebuild: boundary-state players, now replaced

The 2026-11-14 full rebuild ran the earlier boundary-state roster: `fact_player_round`
rostered a player-round when the player acted (`int_players_in_round`) **or** had an exact boundary
event-state in the round (`int_player_round_state`). Decision 2026-11-15 kept it;
the user's decision of 2026-11-16 replaced it with a new rule, later refined: a member is an
event actor or a player with a live `player_states` sample in the round
who is alive with a weapon in hand at a live sample anywhere on the map (clan fallback
from `player_states` for active players), so coaches and observers (boundary rows and spawn
economy rows only) are out and passive players stay. Rule and test: `specs/fact_player_round.md`
section 1, `gold/tests/test_gold_v2_player_round_roster.py`. The counts below describe the
earlier boundary-state roster in the rebuild already taken; they are history, not the current rule, and the
current roster ran in the later full rebuilds but its rows were not counted here.

Measured on the 6,527 unchanged maps (new vs old gold_v2): +295 player-round rows, 237 of them
with no activity (kills, deaths, assists, damage, flashes, grenades all 0), 290 bring a side to
exactly 5 players, 1 leaves a side at 4, **4 give a side 6 players**. Effect: rounds-based rates
(`rounds_played`, `kast_rounds`, `survived_rounds`) have a larger denominator than legacy; this is
the roster part of the 10 rounds-based cases above (about 30 points of mismatch share).

The four 6-player rows (match, map, round, player): 9300001/1/18/76561198990000005,
9300002/2/13/76561198990000009, 9300002/3/13/76561198990000002, 9300003/2/13/76561198990000010.
They are not produced by the roster rule: in all three maps silver itself stamps a sixth steam id
on that team (read-only probe of `player_states` and `player_event_states`, rounds r-2..r+2 of each
row: 6 distinct steam ids with the same team id, the six swapping sides with the halves). Two of
the four added rows are the sixth id itself (needs_review, no HLTV id, no activity: 9300002 maps 2
and 3); in the other two (9300001/1, 9300003/2) the added row is a real fifth player who did
nothing in that round while the sixth id (needs_review, no activity) was already on the old
roster. Old gold_v2 (event-stamp sides) had 2,186 side-rounds with more than 5
players in the three-way map set against 790 now, so a sixth id on a side is a silver identity
matter (stand-in or non-playing slot), not a gold roster defect; it is outside the scope of this
rebuild.
