{#
  DQ GATE — Every gold_clutch_events player_team_hltv_id present in dim_team  (WARN)
  ==================================================================================
  Severity: WARN (triage, do not hard-block — matches the player-id gate; a
            dangling team id here means the identity-resolved team mapping
            references a team absent from the dim_team authority).

  CONTRACT:
    Every non-null player_team_hltv_id in gold_clutch_events (the clutching
    player's team, derived from identity-resolved silver player_states where
    available) must have a matching row in dim_team (hltv_team_id). A missing
    row is surfaced here, never silently dropped.

  0 rows returned = PASS.  Any rows = WARN.
#}

{{ config(tags=['gold', 'dq'], severity='warn') }}

WITH dim_team AS (
    SELECT
        hltv_team_id,
        canonical_team_name AS official_team_name
    FROM {{ ref('dim_team') }}
    WHERE hltv_team_id IS NOT NULL
      AND canonical_team_name IS NOT NULL
      AND TRIM(canonical_team_name) <> ''
),

gold_clutch_team_ids AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        player_steam_id,
        player_team_hltv_id
    FROM {{ ref('gold_clutch_events') }}
    WHERE player_team_hltv_id IS NOT NULL
)

-- Sub-check: team hltv_id not present in dim_team (dangling reference)
SELECT
    g.match_id,
    g.map_partition,
    g.player_steam_id,
    g.player_team_hltv_id,
    CAST(NULL AS varchar) AS official_team_name,
    'team_hltv_id_not_in_dim_team' AS violation_type
FROM gold_clutch_team_ids AS g
LEFT JOIN dim_team AS dt
    ON g.player_team_hltv_id = dt.hltv_team_id
WHERE dt.hltv_team_id IS NULL
