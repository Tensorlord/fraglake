{{
  config(
    tags=['gold', 'dq'],
    severity='error'
  )
}}

{#
  DQ Gate — no raw identity leak into gold_economy_round canonical columns
  ========================================================================================
  Task: per-mart identity DQ tests for the 9 marts fixed in T3/T4.

  Assert: the governed canonical name column carries no raw clan tag where a canonical
  value exists:
    * team_canonical_name — the (team_hltv_id, team_canonical_name) pair must exist in
      dim_team (mirrors dq_team_no_raw_clan_leak.sql). dim_team carries ONE canonical
      name per id (authority or most-recent match name, built from the full match
      history), so legit team renames collapse to the current canonical and cannot
      false-positive here; the rename-allowlist pattern (dq_team_canonical_name_per_id.sql)
      is NOT needed for this check — verified on prod 2026-08-13: 0 ids with >1 distinct
      canonical name across all team canonical columns of the 9 marts.

  Note: on the 4.5% tick-mode-conflict rows the winning
  team_hltv_id is the tick-majority id and team_canonical_name is its dim canonical —
  still a dim-consistent pair, so this check applies uniformly.

  Returns offending (match, map, column, id, canonical, dim) rows — 0 rows = PASS.
#}

WITH dim_team_names AS (
    SELECT hltv_team_id, canonical_team_name
    FROM {{ ref('dim_team') }}
    WHERE hltv_team_id IS NOT NULL
      AND canonical_team_name IS NOT NULL
      AND TRIM(canonical_team_name) <> ''
),
team_pairs AS (
    SELECT DISTINCT
        match_id, map_partition,
        'team_canonical_name' AS identity_column,
        team_hltv_id AS hltv_id,
        team_canonical_name AS canonical_name
    FROM {{ ref('gold_economy_round') }}
    WHERE team_hltv_id IS NOT NULL
      AND team_hltv_id > 0
      AND team_canonical_name IS NOT NULL
      AND TRIM(team_canonical_name) <> ''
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

SELECT * FROM team_leaks
