-- Rejected-map exclusion acceptance probes (all non-null rejection reasons).
-- Run after a full gold recreate for the validation window.

-- 1. Quarantine evidence by source.
SELECT
  rejection_reason,
  source_table,
  source_column,
  COUNT(*) AS evidence_rows,
  COUNT(DISTINCT CAST(match_id AS VARCHAR) || ':' || CAST(map_partition AS VARCHAR)) AS distinct_maps,
  SUM(blank_row_count) AS blank_rows
FROM main.logs.gold_rejected_maps
WHERE rejection_reason IS NOT NULL
  AND match_date BETWEEN DATE '2026-01-24' AND DATE '2026-03-16'
GROUP BY rejection_reason, source_table, source_column
ORDER BY rejection_reason, source_table, source_column;

-- 2. Rejected map count in the validation window.
SELECT
  rejection_reason,
  COUNT(*) AS evidence_rows,
  COUNT(DISTINCT CAST(match_id AS VARCHAR) || ':' || CAST(map_partition AS VARCHAR)) AS distinct_rejected_maps,
  MIN(match_date) AS min_match_date,
  MAX(match_date) AS max_match_date,
  SUM(blank_row_count) AS blank_rows
FROM main.logs.gold_rejected_maps
WHERE rejection_reason IS NOT NULL
  AND match_date BETWEEN DATE '2026-01-24' AND DATE '2026-03-16'
GROUP BY rejection_reason
ORDER BY rejection_reason;

-- 3. Rejected-map leakage by enabled gold mart. Every count must be zero.
WITH mart_rows AS (
  SELECT 'gold_clutch_events' AS mart, COUNT(*) AS leaked_rows
  FROM main.gold.gold_clutch_events g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_damage_sources', COUNT(*)
  FROM main.gold.gold_damage_sources g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_economy_round', COUNT(*)
  FROM main.gold.gold_economy_round g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_match_player_summary', COUNT(*)
  FROM main.gold.gold_match_player_summary g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_match_team_summary', COUNT(*)
  FROM main.gold.gold_match_team_summary g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_objective_events', COUNT(*)
  FROM main.gold.gold_objective_events g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_opening_duels', COUNT(*)
  FROM main.gold.gold_opening_duels g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_player_round_stats', COUNT(*)
  FROM main.gold.gold_player_round_stats g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_round_timeline_summary', COUNT(*)
  FROM main.gold.gold_round_timeline_summary g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_team_round_stats', COUNT(*)
  FROM main.gold.gold_team_round_stats g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_trades', COUNT(*)
  FROM main.gold.gold_trades g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_utility_impact', COUNT(*)
  FROM main.gold.gold_utility_impact g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
  UNION ALL
  SELECT 'gold_weapon_usage', COUNT(*)
  FROM main.gold.gold_weapon_usage g
  JOIN main.logs.gold_rejected_maps r USING (match_id, map_partition)
)
SELECT *
FROM mart_rows
ORDER BY mart;

-- 4. Required clan identity blank counts. Every count must be zero.
SELECT 'gold_team_round_stats.team_clan_name' AS check_name, COUNT(*) AS blank_rows
FROM main.gold.gold_team_round_stats
WHERE team_clan_name IS NULL OR TRIM(team_clan_name) = ''
UNION ALL
SELECT 'gold_player_round_stats.player_clan_name', COUNT(*)
FROM main.gold.gold_player_round_stats
WHERE player_clan_name IS NULL OR TRIM(player_clan_name) = ''
UNION ALL
SELECT 'gold_economy_round.team_clan_name', COUNT(*)
FROM main.gold.gold_economy_round
WHERE team_clan_name IS NULL OR TRIM(team_clan_name) = ''
UNION ALL
SELECT 'gold_match_team_summary.team_clan_name', COUNT(*)
FROM main.gold.gold_match_team_summary
WHERE team_clan_name IS NULL OR TRIM(team_clan_name) = ''
UNION ALL
SELECT 'gold_match_player_summary.player_clan_name', COUNT(*)
FROM main.gold.gold_match_player_summary
WHERE player_clan_name IS NULL OR TRIM(player_clan_name) = '';

-- 5. PowerBI rejected-map leakage, when the validation view is deployed.
SELECT
  view_name,
  COUNT(*) AS rejected_map_count,
  SUM(leaked_row_count) AS rejected_map_row_count
FROM main.gold_powerbi.v_semantic_rejected_map_leakage
GROUP BY view_name
ORDER BY rejected_map_row_count DESC, view_name;

-- 6. Basic eligible-map summary reconciliation.
WITH rejected_maps AS (
  SELECT DISTINCT match_id, map_partition
  FROM main.logs.gold_rejected_maps
),
team_round AS (
  SELECT
    trs.match_id,
    trs.map_partition,
    trs.team_id,
    COUNT(*) AS rounds_played,
    SUM(trs.round_won) AS rounds_won,
    SUM(trs.kills) AS kills,
    SUM(trs.deaths) AS deaths
  FROM main.gold.gold_team_round_stats trs
  WHERE NOT EXISTS (
    SELECT 1
    FROM rejected_maps rm
    WHERE rm.match_id = trs.match_id
      AND rm.map_partition = trs.map_partition
  )
  GROUP BY trs.match_id, trs.map_partition, trs.team_id
),
team_mismatches AS (
  SELECT COUNT(*) AS mismatch_count
  FROM main.gold.gold_match_team_summary mts
  FULL OUTER JOIN team_round tr
    ON mts.match_id = tr.match_id
   AND mts.map_partition = tr.map_partition
   AND mts.team_id = tr.team_id
  WHERE COALESCE(mts.match_id, tr.match_id) IS NOT NULL
    AND NOT EXISTS (
      SELECT 1
      FROM rejected_maps rm
      WHERE rm.match_id = COALESCE(mts.match_id, tr.match_id)
        AND rm.map_partition = COALESCE(mts.map_partition, tr.map_partition)
    )
    AND (
      mts.match_id IS NULL
      OR tr.match_id IS NULL
      OR mts.rounds_played <> tr.rounds_played
      OR mts.rounds_won <> tr.rounds_won
      OR mts.kills <> tr.kills
      OR mts.deaths <> tr.deaths
    )
),
player_round AS (
  SELECT
    prs.match_id,
    prs.map_partition,
    prs.player_steam_id,
    COUNT(*) AS rounds_played,
    SUM(prs.kills) AS kills,
    SUM(prs.deaths) AS deaths,
    SUM(prs.assists) AS assists
  FROM main.gold.gold_player_round_stats prs
  WHERE NOT EXISTS (
    SELECT 1
    FROM rejected_maps rm
    WHERE rm.match_id = prs.match_id
      AND rm.map_partition = prs.map_partition
  )
  GROUP BY prs.match_id, prs.map_partition, prs.player_steam_id
),
player_mismatches AS (
  SELECT COUNT(*) AS mismatch_count
  FROM main.gold.gold_match_player_summary mps
  FULL OUTER JOIN player_round pr
    ON mps.match_id = pr.match_id
   AND mps.map_partition = pr.map_partition
   AND mps.player_steam_id = pr.player_steam_id
  WHERE COALESCE(mps.match_id, pr.match_id) IS NOT NULL
    AND NOT EXISTS (
      SELECT 1
      FROM rejected_maps rm
      WHERE rm.match_id = COALESCE(mps.match_id, pr.match_id)
        AND rm.map_partition = COALESCE(mps.map_partition, pr.map_partition)
    )
    AND (
      mps.match_id IS NULL
      OR pr.match_id IS NULL
      OR mps.rounds_played <> pr.rounds_played
      OR mps.kills <> pr.kills
      OR mps.deaths <> pr.deaths
      OR mps.assists <> pr.assists
    )
)
SELECT 'gold_match_team_summary_basic_round_aggregate' AS check_name, mismatch_count
FROM team_mismatches
UNION ALL
SELECT 'gold_match_player_summary_basic_round_aggregate', mismatch_count
FROM player_mismatches;
