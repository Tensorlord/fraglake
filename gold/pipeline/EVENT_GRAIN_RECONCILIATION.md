# Event-Grain Reconciliation Checks

These checks validate the incremental event-derived marts.

## 1. Opening Duel Coverage vs Rounds With Valid Kills

```sql
WITH rounds_with_valid_kill AS (
  SELECT
    match_id,
    map_partition,
    round_num
  FROM main.silver.kill_events
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
    AND is_suicide = false
    AND is_team_kill = false
    AND UPPER(COALESCE(weapon, '')) <> 'WORLD'
    AND NOT (round_num = 1 AND UPPER(COALESCE(weapon, '')) = 'KNIFE')
  GROUP BY match_id, map_partition, round_num
),
opening_duels AS (
  SELECT
    match_id,
    map_partition,
    round_num
  FROM main.gold.gold_opening_duels
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  GROUP BY match_id, map_partition, round_num
)
SELECT
  rwk.match_id,
  rwk.map_partition,
  rwk.round_num
FROM rounds_with_valid_kill rwk
LEFT JOIN opening_duels od
  ON rwk.match_id = od.match_id
 AND rwk.map_partition = od.map_partition
 AND rwk.round_num = od.round_num
WHERE od.match_id IS NULL;
```

Expected: zero rows.

## 2. Trade Window Integrity (0-15 Seconds)

```sql
SELECT
  COUNT(*) AS invalid_trade_rows
FROM main.gold.gold_trades
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  AND (time_to_trade_seconds < 0 OR time_to_trade_seconds > 15);
```

Expected: `invalid_trade_rows = 0`.

## 3. Objective Counter Consistency

```sql
SELECT
  COUNT(*) AS inconsistent_objective_rows
FROM main.gold.gold_objective_events
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  AND (
    plant_attempts < 0
    OR successful_plants < 0
    OR defuse_attempts < 0
    OR successful_defuses < 0
    OR successful_plants > plant_attempts
    OR successful_defuses > defuse_attempts
  );
```

Expected: `inconsistent_objective_rows = 0`.

## 4. Economy Mart Round-Team Coverage

```sql
WITH silver_round_teams AS (
  SELECT DISTINCT
    ts.match_id,
    ts.map_partition,
    ts.round_num,
    ts.team_id
  FROM main.silver.team_states ts
  WHERE ts.match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
),
gold_round_teams AS (
  SELECT DISTINCT
    match_id,
    map_partition,
    round_num,
    team_id
  FROM main.gold.gold_economy_round
  WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
)
SELECT
  srt.match_id,
  srt.map_partition,
  srt.round_num,
  srt.team_id
FROM silver_round_teams srt
LEFT JOIN gold_round_teams grt
  ON srt.match_id = grt.match_id
 AND srt.map_partition = grt.map_partition
 AND srt.round_num = grt.round_num
 AND srt.team_id = grt.team_id
WHERE grt.match_id IS NULL;
```

Expected: zero rows.

## 5. Timeline Ordering Guardrails

```sql
SELECT
  COUNT(*) AS invalid_timeline_rows
FROM main.gold.gold_round_timeline_summary
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
  AND (
    round_end_tick < round_start_tick
    OR (freeze_end_tick IS NOT NULL AND (freeze_end_tick < round_start_tick OR freeze_end_tick > round_end_tick))
    OR (first_damage_tick IS NOT NULL AND (first_damage_tick < round_start_tick OR first_damage_tick > round_end_tick))
    OR (first_kill_tick IS NOT NULL AND (first_kill_tick < round_start_tick OR first_kill_tick > round_end_tick))
    OR (bomb_plant_tick IS NOT NULL AND (bomb_plant_tick < round_start_tick OR bomb_plant_tick > round_end_tick))
  );
```

Expected: `invalid_timeline_rows = 0`.

## Run Notes / Runtime Logging Checklist

Capture these artifacts per run:

1. `pipeline/run_summaries/<run_id>.json`
2. `run_state`, model-level `attempts`, model-level `duration_seconds`
3. Row counts for each mart over the run scope:

```sql
SELECT 'gold_opening_duels' AS model_name, COUNT(*) AS row_count
FROM main.gold.gold_opening_duels
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
UNION ALL
SELECT 'gold_trades' AS model_name, COUNT(*) AS row_count
FROM main.gold.gold_trades
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
UNION ALL
SELECT 'gold_objective_events' AS model_name, COUNT(*) AS row_count
FROM main.gold.gold_objective_events
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
UNION ALL
SELECT 'gold_economy_round' AS model_name, COUNT(*) AS row_count
FROM main.gold.gold_economy_round
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31'
UNION ALL
SELECT 'gold_round_timeline_summary' AS model_name, COUNT(*) AS row_count
FROM main.gold.gold_round_timeline_summary
WHERE match_date BETWEEN DATE '2026-03-01' AND DATE '2026-03-31';
```
