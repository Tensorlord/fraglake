{{
  config(
    tags=['gold', 'dq'],
    severity='error'
  )
}}

{#
  DQ Gate — no raw identity leak into gold_trades canonical columns
  =================================================================================
  Task: per-mart identity DQ tests for the 9 marts fixed in T3/T4.

  Assert: the governed canonical name columns carry no raw clan/nickname tag where a
  canonical value exists (actor roles: traded_player / original_killer / trade_killer):
    * <role>_canonical_name        — must equal dim_players.canonical_nickname for the
      same <role>_hltv_id (case-insensitive + trimmed; scoped to ids present in
      dim_players — the resolver's responsibility; mirrors dq_player_no_raw_name_leak.sql).
    * <role>_team_canonical_name   — the (<role>_team_hltv_id, <role>_team_canonical_name)
      pair must exist in dim_team (mirrors dq_team_no_raw_clan_leak.sql). dim_team carries
      ONE canonical name per id (authority or most-recent match name, built from the full
      match history), so legit team renames collapse to the current canonical and cannot
      false-positive here; the rename-allowlist pattern (dq_team_canonical_name_per_id.sql)
      is NOT needed for this check — verified on prod 2026-08-13: 0 ids with >1 distinct
      canonical name across all team canonical columns of the 9 marts.

  Returns offending (match, map, column, id, canonical, dim) rows — 0 rows = PASS.
#}

WITH dim_players_names AS (
    SELECT hltv_player_id, canonical_nickname
    FROM {{ ref('dim_players') }}
    WHERE hltv_player_id IS NOT NULL
      AND canonical_nickname IS NOT NULL
      AND TRIM(canonical_nickname) <> ''
),
dim_team_names AS (
    SELECT hltv_team_id, canonical_team_name
    FROM {{ ref('dim_team') }}
    WHERE hltv_team_id IS NOT NULL
      AND canonical_team_name IS NOT NULL
      AND TRIM(canonical_team_name) <> ''
),
player_pairs AS (
    SELECT DISTINCT
        match_id, map_partition,
        'traded_player_canonical_name' AS identity_column,
        traded_player_hltv_id AS hltv_id,
        traded_player_canonical_name AS canonical_name
    FROM {{ ref('gold_trades') }}
    WHERE traded_player_hltv_id IS NOT NULL
      AND traded_player_canonical_name IS NOT NULL
      AND TRIM(traded_player_canonical_name) <> ''
    UNION ALL
    SELECT DISTINCT
        match_id, map_partition,
        'original_killer_canonical_name' AS identity_column,
        original_killer_hltv_id AS hltv_id,
        original_killer_canonical_name AS canonical_name
    FROM {{ ref('gold_trades') }}
    WHERE original_killer_hltv_id IS NOT NULL
      AND original_killer_canonical_name IS NOT NULL
      AND TRIM(original_killer_canonical_name) <> ''
    UNION ALL
    SELECT DISTINCT
        match_id, map_partition,
        'trade_killer_canonical_name' AS identity_column,
        trade_killer_hltv_id AS hltv_id,
        trade_killer_canonical_name AS canonical_name
    FROM {{ ref('gold_trades') }}
    WHERE trade_killer_hltv_id IS NOT NULL
      AND trade_killer_canonical_name IS NOT NULL
      AND TRIM(trade_killer_canonical_name) <> ''
),
team_pairs AS (
    SELECT DISTINCT
        match_id, map_partition,
        'traded_player_team_canonical_name' AS identity_column,
        traded_player_team_hltv_id AS hltv_id,
        traded_player_team_canonical_name AS canonical_name
    FROM {{ ref('gold_trades') }}
    WHERE traded_player_team_hltv_id IS NOT NULL
      AND traded_player_team_hltv_id > 0
      AND traded_player_team_canonical_name IS NOT NULL
      AND TRIM(traded_player_team_canonical_name) <> ''
    UNION ALL
    SELECT DISTINCT
        match_id, map_partition,
        'original_killer_team_canonical_name' AS identity_column,
        original_killer_team_hltv_id AS hltv_id,
        original_killer_team_canonical_name AS canonical_name
    FROM {{ ref('gold_trades') }}
    WHERE original_killer_team_hltv_id IS NOT NULL
      AND original_killer_team_hltv_id > 0
      AND original_killer_team_canonical_name IS NOT NULL
      AND TRIM(original_killer_team_canonical_name) <> ''
    UNION ALL
    SELECT DISTINCT
        match_id, map_partition,
        'trade_killer_team_canonical_name' AS identity_column,
        trade_killer_team_hltv_id AS hltv_id,
        trade_killer_team_canonical_name AS canonical_name
    FROM {{ ref('gold_trades') }}
    WHERE trade_killer_team_hltv_id IS NOT NULL
      AND trade_killer_team_hltv_id > 0
      AND trade_killer_team_canonical_name IS NOT NULL
      AND TRIM(trade_killer_team_canonical_name) <> ''
),
player_leaks AS (
    SELECT
        pp.match_id, pp.map_partition, pp.identity_column,
        pp.hltv_id, pp.canonical_name,
        dp.canonical_nickname AS dim_canonical_name
    FROM player_pairs AS pp
    INNER JOIN dim_players_names AS dp
        ON pp.hltv_id = dp.hltv_player_id
    WHERE LOWER(TRIM(pp.canonical_name)) <> LOWER(TRIM(dp.canonical_nickname))
),
team_leaks AS (
    SELECT
        tp.match_id, tp.map_partition, tp.identity_column,
        tp.hltv_id, tp.canonical_name,
        dt.canonical_team_name AS dim_canonical_name
    FROM team_pairs AS tp
    LEFT JOIN dim_team_names AS dt
        ON tp.hltv_id = dt.hltv_team_id
       AND tp.canonical_name = dt.canonical_team_name
    WHERE dt.hltv_team_id IS NULL
)

SELECT * FROM player_leaks
UNION ALL
SELECT * FROM team_leaks
