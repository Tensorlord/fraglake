# Round-Grain Reconciliation Checks

These checks validate `gold_player_round_stats` and `gold_team_round_stats` after an incremental run.

## 1. Player-Round Uniqueness

```sql
SELECT
  match_id,
  map_partition,
  round_num,
  player_steam_id,
  COUNT(*) AS row_count
FROM main.gold.gold_player_round_stats
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
GROUP BY match_id, map_partition, round_num, player_steam_id
HAVING COUNT(*) > 1;
```

Expected: zero rows.

## 2. Team-Round Uniqueness

```sql
SELECT
  match_id,
  map_partition,
  round_num,
  team_id,
  COUNT(*) AS row_count
FROM main.gold.gold_team_round_stats
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
GROUP BY match_id, map_partition, round_num, team_id
HAVING COUNT(*) > 1;
```

Expected: zero rows.

## 3. Round Coverage Reconciliation vs Silver

```sql
WITH silver_rounds AS (
  SELECT
    match_id,
    map_partition,
    round_num
  FROM main.silver.round_events
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY match_id, map_partition, round_num
),
player_rounds AS (
  SELECT
    match_id,
    map_partition,
    round_num
  FROM main.gold.gold_player_round_stats
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY match_id, map_partition, round_num
),
team_rounds AS (
  SELECT
    match_id,
    map_partition,
    round_num
  FROM main.gold.gold_team_round_stats
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY match_id, map_partition, round_num
)
SELECT
  sr.match_id,
  sr.map_partition,
  sr.round_num,
  CASE WHEN pr.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_player_round_mart,
  CASE WHEN tr.match_id IS NULL THEN 1 ELSE 0 END AS missing_in_team_round_mart
FROM silver_rounds sr
LEFT JOIN player_rounds pr
  ON sr.match_id = pr.match_id
 AND sr.map_partition = pr.map_partition
 AND sr.round_num = pr.round_num
LEFT JOIN team_rounds tr
  ON sr.match_id = tr.match_id
 AND sr.map_partition = tr.map_partition
 AND sr.round_num = tr.round_num
WHERE pr.match_id IS NULL OR tr.match_id IS NULL;
```

Expected: zero rows.
