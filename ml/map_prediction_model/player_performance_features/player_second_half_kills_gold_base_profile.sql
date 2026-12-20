-- Bounded reviewer profile for player_second_half_kills_v1 gold base.
-- Run after creating hltv_ml.v_player_second_half_kills_gold_base.

SELECT
  COUNT(*) AS eligible_row_count,
  COUNT(*) >= 35000 AS meets_minimum_eligible_rows,
  COUNT(DISTINCT CONCAT(CAST(match_id AS VARCHAR), '|', CAST(map_partition AS VARCHAR), '|', CAST(player_steam_id AS VARCHAR))) AS distinct_grain_count,
  SUM(CASE WHEN map_name = 'train' THEN 1 ELSE 0 END) AS train_rows,
  SUM(CASE WHEN raw_map_name IS NOT NULL AND LOWER(raw_map_name) = 'dust' AND map_name <> 'dust2' THEN 1 ELSE 0 END) AS dust_not_normalized_rows,
  MIN(future_kills_r13_plus) AS min_future_kills_r13_plus,
  MAX(future_kills_r13_plus) AS max_future_kills_r13_plus,
  AVG(CAST(future_kills_r13_plus AS DOUBLE)) AS avg_future_kills_r13_plus
FROM hltv_ml.v_player_second_half_kills_gold_base
WHERE match_datetime >= TIMESTAMP '2022-01-01';
