# Match-Summary Reconciliation Checks

These checks validate:

- `main.gold.gold_match_player_summary`
- `main.gold.gold_match_team_summary`

All checks are written for a bounded backfill window; update the dates to the run scope under validation.

## 1. Match-Player Uniqueness + Not-Null Keys

```sql
SELECT
  match_id,
  map_partition,
  player_steam_id,
  COUNT(*) AS row_count
FROM main.gold.gold_match_player_summary
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
GROUP BY match_id, map_partition, player_steam_id
HAVING COUNT(*) > 1;
```

Expected: zero rows.

```sql
SELECT
  COUNT(*) AS null_key_rows
FROM main.gold.gold_match_player_summary
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  AND (
    match_id IS NULL
    OR map_partition IS NULL
    OR match_date IS NULL
    OR player_steam_id IS NULL
  );
```

Expected: `null_key_rows = 0`.

## 2. Match-Team Uniqueness + Not-Null Keys

```sql
SELECT
  match_id,
  map_partition,
  team_id,
  COUNT(*) AS row_count
FROM main.gold.gold_match_team_summary
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
GROUP BY match_id, map_partition, team_id
HAVING COUNT(*) > 1;
```

Expected: zero rows.

```sql
SELECT
  COUNT(*) AS null_key_rows
FROM main.gold.gold_match_team_summary
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  AND (
    match_id IS NULL
    OR map_partition IS NULL
    OR match_date IS NULL
    OR team_id IS NULL
  );
```

Expected: `null_key_rows = 0`.

## 3. Player Summary vs Round Mart Reconciliation

```sql
WITH expected AS (
  SELECT
    pr.match_id,
    pr.map_partition,
    pr.player_steam_id,
    COUNT(*) AS expected_rounds_played,
    SUM(COALESCE(tr.round_won, 0)) AS expected_rounds_won,
    SUM(pr.kills) AS expected_kills,
    SUM(pr.deaths) AS expected_deaths,
    SUM(pr.assists) AS expected_assists
  FROM main.gold.gold_player_round_stats pr
  LEFT JOIN main.gold.gold_team_round_stats tr
    ON pr.match_id = tr.match_id
   AND pr.map_partition = tr.map_partition
   AND pr.round_num = tr.round_num
   AND pr.player_team_id = tr.team_id
  WHERE pr.match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY pr.match_id, pr.map_partition, pr.player_steam_id
),
actual AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    rounds_played,
    rounds_won,
    kills,
    deaths,
    assists
  FROM main.gold.gold_match_player_summary
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
)
SELECT
  a.match_id,
  a.map_partition,
  a.player_steam_id
FROM actual a
LEFT JOIN expected e
  ON a.match_id = e.match_id
 AND a.map_partition = e.map_partition
 AND a.player_steam_id = e.player_steam_id
WHERE e.match_id IS NULL
   OR a.rounds_played <> e.expected_rounds_played
   OR a.rounds_won <> e.expected_rounds_won
   OR a.kills <> e.expected_kills
   OR a.deaths <> e.expected_deaths
   OR a.assists <> e.expected_assists;
```

Expected: zero rows.

## 4. Team Summary vs Round/Event Marts Reconciliation

```sql
WITH team_rollup AS (
  SELECT
    match_id,
    map_partition,
    SUM(rounds_played) AS rounds_played,
    SUM(rounds_won) AS rounds_won,
    SUM(opening_kills) AS opening_kills,
    SUM(plants) AS plants,
    SUM(defuse_attempts) AS defuse_attempts,
    SUM(successful_defuses) AS successful_defuses
  FROM main.gold.gold_match_team_summary
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY match_id, map_partition
),
round_events AS (
  SELECT
    match_id,
    map_partition,
    COUNT(*) AS total_rounds
  FROM main.silver.round_events
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY match_id, map_partition
),
opening_events AS (
  SELECT
    match_id,
    map_partition,
    COUNT(*) AS opening_duel_rows
  FROM main.gold.gold_opening_duels
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY match_id, map_partition
),
objective_events AS (
  SELECT
    match_id,
    map_partition,
    SUM(successful_plants) AS successful_plants,
    SUM(defuse_attempts) AS objective_defuse_attempts,
    SUM(successful_defuses) AS objective_successful_defuses
  FROM main.gold.gold_objective_events
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY match_id, map_partition
)
SELECT
  tr.match_id,
  tr.map_partition
FROM team_rollup tr
LEFT JOIN round_events re
  ON tr.match_id = re.match_id
 AND tr.map_partition = re.map_partition
LEFT JOIN opening_events oe
  ON tr.match_id = oe.match_id
 AND tr.map_partition = oe.map_partition
LEFT JOIN objective_events ob
  ON tr.match_id = ob.match_id
 AND tr.map_partition = ob.map_partition
WHERE re.match_id IS NULL
   OR tr.rounds_won <> re.total_rounds
   OR tr.rounds_played <> (re.total_rounds * 2)
   OR COALESCE(tr.opening_kills, 0) <> COALESCE(oe.opening_duel_rows, 0)
   OR COALESCE(tr.plants, 0) <> COALESCE(ob.successful_plants, 0)
   OR COALESCE(tr.defuse_attempts, 0) <> COALESCE(ob.objective_defuse_attempts, 0)
   OR COALESCE(tr.successful_defuses, 0) <> COALESCE(ob.objective_successful_defuses, 0);
```

Expected: zero rows.

## 5. Silver Kill Sanity for Player Summary

```sql
WITH silver_kills AS (
  SELECT
    match_id,
    map_partition,
    killer_steam_id AS player_steam_id,
    COUNT(*) AS expected_kills
  FROM main.silver.kill_events
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
    AND is_suicide = false
    AND is_team_kill = false
    AND UPPER(COALESCE(weapon, '')) <> 'WORLD'
    AND NOT (round_num = 1 AND UPPER(COALESCE(weapon, '')) = 'KNIFE')
    AND killer_steam_id IS NOT NULL
  GROUP BY match_id, map_partition, killer_steam_id
),
summary_kills AS (
  SELECT
    match_id,
    map_partition,
    player_steam_id,
    kills
  FROM main.gold.gold_match_player_summary
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
)
SELECT
  sk.match_id,
  sk.map_partition,
  sk.player_steam_id,
  sk.kills,
  COALESCE(kk.expected_kills, 0) AS expected_kills
FROM summary_kills sk
LEFT JOIN silver_kills kk
  ON sk.match_id = kk.match_id
 AND sk.map_partition = kk.map_partition
 AND sk.player_steam_id = kk.player_steam_id
WHERE COALESCE(sk.kills, 0) <> COALESCE(kk.expected_kills, 0);
```

Expected: zero rows.

## Historical Refresh Guidance (Logic Changes)

When summary logic changes, reprocess a bounded historical window before expanding to full history:

1. Pick validation window (for example: last 30 days).
2. Run dependencies + summaries for that scope.
3. Execute checks above and capture row counts + mismatches.
4. Expand scope in chunks until full backfill is complete.

Suggested commands (`pipeline/local_runner.py` is retired;
`gold_match_player_summary`/`gold_match_team_summary` reprocess through the
dbt weekly window driver, scoped by `--start`/`--end`):

```bash
python scripts/rebuild_gold_dbt_weekly.py --start 2026-03-10 --end 2026-03-17
```

For broad reprocessing, execute full pipeline by date batches (for example,
weekly intervals via repeated `--start`/`--end` ranges, or `--resume-from` to
continue after a partial run) — see `OPERATIONS_RUNBOOK.md`.
