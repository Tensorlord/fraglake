{#
  DQ GATE — Every gold_clutch_events player_hltv_id present in dim_players  (WARN)
  ================================================================================
  Severity: WARN (same rationale as dq_player_hltv_id_in_dim_players: ~8 known dangling
            hltv_ids are absent from HLTV dim_players; triage, do not hard-block).

  CONTRACT:
    Every non-null player_hltv_id in gold_clutch_events (the resolved clutching
    player, carried via the event-chain roster) must have a matching row in
    dim_players (hltv_player_id). A missing row means the roster-carried id is
    dangling — surfaced here, never silently dropped.

  0 rows returned = PASS.  Any rows = WARN.
#}

{{ config(tags=['gold', 'dq'], severity='warn') }}

WITH dim_players AS (
    SELECT
        hltv_player_id,
        canonical_nickname AS official_nickname
    FROM {{ ref('dim_players') }}
    WHERE hltv_player_id IS NOT NULL
      AND canonical_nickname IS NOT NULL
      AND TRIM(canonical_nickname) <> ''
),

gold_clutch_ids AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        player_steam_id,
        player_hltv_id
    FROM {{ ref('gold_clutch_events') }}
    WHERE player_hltv_id IS NOT NULL
)

-- Sub-check: hltv_id not present in dim_players (dangling reference)
SELECT
    g.match_id,
    g.map_partition,
    g.player_steam_id,
    g.player_hltv_id,
    CAST(NULL AS varchar) AS official_nickname,
    'hltv_id_not_in_dim_players' AS violation_type
FROM gold_clutch_ids AS g
LEFT JOIN dim_players AS dp
    ON g.player_hltv_id = dp.hltv_player_id
WHERE dp.hltv_player_id IS NULL
