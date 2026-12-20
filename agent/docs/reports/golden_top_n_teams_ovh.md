# Real ground-truth expected answers: golden.top_n_teams

Companion ground-truth computation for the "top N teams" filter pattern.
Computed 2026-08-09 with INDEPENDENT hand-written SQL directly against the gold
Delta tables in OVH Object Storage, executed inside the deployed
`agent-duckdb` container — same DuckDB bootstrap the
production agent uses. NOT routed through the agent's compiler/registry.
Recomputed 2026-08-09 (review round) WITH the metric's default-filter floors
applied, mirroring the agent's own compiled HAVING predicates.

## 1. Case under test

```
golden.top_n_teams — "Who had the best opening success rate by player and team
in March 2026, inside the top 20 teams?"
metric: player.opening_success_rate
window: 2026-03-01 .. 2026-03-31
dims:   [player, team]
filter: team_world_rank <= 20   (CUMULATIVE top-20, ranks 1-20)
```

Semantics (the bug this fix exists to prevent): `rank_tier` in
`gold.agent_team_rank_asof` is an EXCLUSIVE band (`'top20'` = ranks 11-20 only),
so "inside the top 20 teams" must compile to `team_world_rank <= 20`, NOT
`team_tier eq 'top20'`. Rank is resolved AS-OF each row's `match_date` via the
interval bridge (`valid_from <= match_date < valid_to`, same-day valid).

## 2. Methodology and invariants

### 2.1 Independent computation path

The GT SQL joins raw gold tables directly (`gold.gold_player_round_stats`,
`gold.gold_team_round_stats`, `gold.agent_team_rank_asof`) and replicates the
deployed evidence view `v_player_round_combat` exactly:

- team identity: `COALESCE(player_team_hltv_id, tr.team_hltv_id)`
- `half_number` is DERIVED in the view (`round_num 1-12 -> 1, 13-24 -> 2, >24 -> 3,
  else NULL`) — the raw gold table has no `half_number` column; the quality gate
  uses the view's derivation expression
- `buy_type` comes from the team-grain view (`v_team_round_combat` bakes in
  `WHERE team_hltv_id > 0`)
- quality gate (filter_dims): `player_steam_id`, derived `half_number`,
  `buy_type` all NOT NULL
- player/team display names use the view's full COALESCE chains
  (`player_canonical_name, player_name, concat('steam_', steam_id)` /
  `player_clan_name, clan_name, team_canonical_name, team_clan_name, clan_name,
  concat('team_', team_id)`)

### 2.2 Default-filter floors (review round F2) — the GT replicates the agent's HAVING

`player.opening_success_rate` carries registry `default_filters`
(`min_rounds >= 100`, `min_opening_duels >= 20`), which the compiler appends to
every query of this metric and emits as GROUP-level HAVING predicates. Compiled
from the real MetricQuery (dims [player, team], window 2026-03, filter
`team_world_rank <= 20`) with the real compiler (DUCKDB dialect, 2026-08-09):

```sql
SELECT
  "player_name" AS "player",
  "team_name" AS "team",
  CAST(SUM("opening_kills") AS DOUBLE) / NULLIF(SUM("opening_attempts"), 0) AS "player_opening_success_rate",
  SUM("player_rounds") AS "rounds_played",
  SUM("opening_attempts") AS "opening_duel_opportunities"
FROM "evidence_views"."v_player_opening_metrics"
WHERE "match_date" >= CAST(:p001 AS DATE)
  AND "match_date" <= CAST(:p002 AS DATE)
  AND "match_date" >= CAST(:p003 AS DATE)
  AND "match_date" <= CAST(:p004 AS DATE)
  AND "team_world_rank" <= :p005
GROUP BY "player_name", "team_name"
HAVING SUM("player_rounds") >= :p006
  AND SUM("opening_attempts") >= :p007
ORDER BY "player_opening_success_rate" DESC
LIMIT 5
```

bind params: `p005 = 20` (team_world_rank), `p006 = 100` (min_rounds),
`p007 = 20` (min_opening_duels).

In the view, `player_rounds` is `count(*)` at the view grain (one row per
qualifying `gold_player_round_stats` row after the quality gate), and
`opening_attempts` is `sum(opening_kill + opening_death)` — so the raw-table
mirror in the GT SQL is:

```sql
HAVING COUNT(*) >= 100
   AND SUM(prs.opening_kill + prs.opening_death) >= 20
```

Both floors apply per (player, team) group, exactly as in the compiled query.

### 2.3 Dialect safety

Every ratio uses `CAST(... AS DOUBLE) / NULLIF(..., 0)` so DuckDB and Trino
cannot diverge on integer division (contributor-notes invariant #2).

### 2.4 Sort / tie rule

Same as the companion unfiltered ground truth: value DESC, then supporting sample column (opening_attempts)
DESC, then dimension names ASC. The 0.7647 tie observed in the unfiltered GT
(Player62/Team06 vs Player66/Team31) is GONE after the floors — both rows
fail the `min_opening_duels` floor (17 attempts each) — so the current top-5
has no exact value ties; the convention stands for any future tie.

### 2.5 As-of / leakage control

The rank join is the interval predicate on `match_date` — there is no
`CURRENT_DATE` or "current rank" pin anywhere. A team ranked outside the top-20
in March 2026 cannot appear even if it is top-20 today, and vice versa.

## 3. Result (floors applied)

```
position  player     team             value (opening success rate)   attempts   kills
1         Player48      Team07       0.7878787878787878             33         26
2         Player25         Team42           0.7272727272727273             22         16
3         Player23   Gamma               0.7037037037037037             27         19
4         Player37     Team02               0.7                             20         14
5         Player58    Team05           0.6818181818181818             22         15
```

### 3.1 Old vs new (floors applied) — every dropped row fails a floor

| player | team | rounds_played | opening_attempts | min_rounds 100 | min_duels 20 | verdict |
|--------|------|--------------:|-----------------:|:---------------:|:------------:|---------|
| Player48 | Team07 | 145 | 33 | pass | pass | SURVIVES (rank 1) |
| Player49 | Team41 | 55 | 13 | FAIL | FAIL | dropped |
| Player62 | Team06 | 130 | 17 | pass | FAIL | dropped |
| Player66 | Team31 | 169 | 17 | pass | FAIL | dropped |
| Player13 | Team41 | 55 | 12 | FAIL | FAIL | dropped |
| Player25 | Team42 | 187 | 22 | pass | pass | rank 2 |
| Player23 | Gamma | 164 | 27 | pass | pass | rank 3 |
| Player37 | Team02 | 109 | 20 | pass | pass | rank 4 |
| Player58 | Team05 | 141 | 22 | pass | pass | rank 5 |

Every new top-5 row clears both floors. The four dropped rows (Player49, Player62,
Player66, Player13) all fail at least one floor — rows 2 and 5 of the unfiltered
GT (Player49 13 attempts, Player13 12 attempts) fail the duels floor outright, and
Player62/Player66 (17 attempts each) fail it by three. This is the evidence that
the GT now replicates the agent's compiled behavior: the pre-floor report
contained rows the agent's own query could never produce.

## 4. Provenance

- Engine: DuckDB 1.5.5 (bootstrap via `_bootstrap_duckdb_connection`, the
  production code path)
- Bucket/prefix: `example-lake-bucket` / `warehouse/gold` (OVH Object Storage,
  region `waw`, endpoint `s3.waw.io.cloud.ovh.net`, SSL on, path style)
- Bootstrap manifest: `/etc/cs2-agent/duckdb_bootstrap/bootstrap_manifest.json`
  (gold → views → agent_views layers replayed); gold-layer file content
  SHA-256 `484517e0dec0268e1dbd90599b40eff53ead4b6bb1571f63029047b0cb0d9282`
  (identical to the first pass — both runs saw the same gold state)
- Query: `/path/to/worktree\tmp\golden_query.sql`
  (runner `golden_runner.py`, floor probe `floor_probe.py`)
- Sanity probes: 2546 distinct players in window (unfiltered); 23 distinct
  teams resolved as top-20 as-of (rank churn across March → more than 20,
  confirming as-of resolution, not a single fixed snapshot)

## 5. Manifest entry (for when the manifest merges)

`golden_expected_answers.yaml` currently lives only on an unmerged feature
branch. When that manifest lands on `main`, append:

```yaml
  golden.top_n_teams:
    metric_ids: ["player.opening_success_rate"]
    window: {start: 2026-03-01, end: 2026-03-31}
    filters: [{"field": "date", "operator": "gte", "value": "2026-03-01"},
              {"field": "date", "operator": "lte", "value": "2026-03-31"},
              {"field": "team_world_rank", "operator": "lte", "value": 20}]
    dimensions: ["player", "team"]
    expected_top_rows:
      -
        player: "Player48"
        team: "Team07"
        value: 0.7878787878787878
        opening_attempts: 33
        opening_kills: 26
      -
        player: "Player25"
        team: "Team42"
        value: 0.7272727272727273
        opening_attempts: 22
        opening_kills: 16
      -
        player: "Player23"
        team: "Gamma"
        value: 0.7037037037037037
        opening_attempts: 27
        opening_kills: 19
      -
        player: "Player37"
        team: "Team02"
        value: 0.7
        opening_attempts: 20
        opening_kills: 14
      -
        player: "Player58"
        team: "Team05"
        value: 0.6818181818181818
        opening_attempts: 22
        opening_kills: 15
```

## 6. Caveats

- The top-5 is computed with the metric's default-filter floors applied
  (`min_rounds >= 100`, `min_opening_duels >= 20`), matching the agent's own
  compiled query — this is what the agent actually answers with.
- Identity drift: display names follow the view's COALESCE
  chains, and team identity is the player-side clan name, so one team can
  appear under several spellings (e.g. `Team05` vs `Team06`); the
  grouped rows above are exactly what the agent's query returns.
- Snapshot: computed 2026-08-09 against the then-current OVH gold state; a gold
  backfill or re-rank changes these numbers (the pattern, not the pins, is the
  assertion).

## 7. As-of behavior verified (probe data)

The rank probe resolves each result team's weekly rank intervals overlapping
March 2026 (hltv_team_id, valid_from → valid_to, world_rank):

| team | id | intervals overlapping March (world_rank) |
|------|----|------------------------------------------|
| Team07 | 9000101 | 16 (2/23-3/2), 18 (3/2-3/9), 19 (3/9-3/16), 19 (3/16-3/23), 20 (3/23-3/30), 20 (3/30-4/6) |
| Team06 | 9000102 | 11, 10, 9, 8, 6, 7 (all March) |
| Team31 | 9000103 | 21 (2/23-3/2), 21 (3/2-3/9), 18 (3/9-3/16), 18, 18, 16 |
| Team41 | 9000104 | 26 (2/23-3/2), 27, 32 (3/9-3/16), 21 (3/16-3/23), 15 (3/23-3/30), 14 (3/30-4/6) |
| Team23 | 9000105 | 200 (3/30-4/6 only) |

Three confirmed as-of behaviors:

1. **Partial-month qualification — Team31**: ranked 21 for the first two March
   weeks, enters top-20 only on 3/9. Its result rows cover matches from 3/9
   onward only.
2. **Mid-month entry — Team41**: ranked 26-32 for most of March, enters top-20
   on 3/23 (15 → 14). The unfiltered GT's Team41 rows (Player49 13 attempts,
   Player13 12 attempts) were a strict subset of the window; with the floors
   applied both are dropped (55 rounds each, < 100, and < 20 duels), so Team41
   no longer appears in the top-5. The as-of mechanism is unchanged.
3. **Negative control — Team23**: unranked for most of March (no rank
   snapshot interval overlapping the window) and ranked 200 only in the final
   week (3/30-4/6), i.e. effectively unranked throughout. `golden.opening_success`
   in the unfiltered ground-truth manifest (no rank filter) has `Player22/Team23` as its top
   row; under the top-20 filter the team contributes zero rows. No fixed
   "current top-20" pin could produce these subsets — only an as-of join on
   `match_date` can.
