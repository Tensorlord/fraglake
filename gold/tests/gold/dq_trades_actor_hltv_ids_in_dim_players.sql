{#
  DQ GATE — Every gold_trades per-actor hltv_id present in dim_players  (WARN)
  =========================================================================================
  Severity: WARN (triage, do not hard-block — matches the pre-existing player-id
            gate rationale: known dangling hltv_ids are absent from HLTV
            dim_players; surfaced here, never silently dropped).

  CONTRACT:
    Every non-null per-actor hltv_id in gold_trades (traded_player_hltv_id,
    original_killer_hltv_id, trade_killer_hltv_id) must have a matching row in
    dim_players (hltv_player_id). A missing row means the id carried from the
    kill-event staging chain is dangling — canonicalization must never silently
    drop it, so it is surfaced here instead.

  GRAIN (matches the clutch gates): one row per DISTINCT dangling occurrence of
    (match_id, map_partition, actor_steam_id, actor_hltv_id, actor_role),
    deduped across trade-pair rows. The WARN count is therefore distinct
    dangling occurrences — NOT raw trade rows and NOT distinct dangling ids.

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

gold_trades_ids AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        traded_player_steam_id AS actor_steam_id,
        traded_player_hltv_id AS actor_hltv_id,
        'traded_player_hltv_id' AS actor_role
    FROM {{ ref('gold_trades') }}
    WHERE traded_player_hltv_id IS NOT NULL

    UNION ALL

    SELECT DISTINCT
        match_id,
        map_partition,
        original_killer_steam_id AS actor_steam_id,
        original_killer_hltv_id AS actor_hltv_id,
        'original_killer_hltv_id' AS actor_role
    FROM {{ ref('gold_trades') }}
    WHERE original_killer_hltv_id IS NOT NULL

    UNION ALL

    SELECT DISTINCT
        match_id,
        map_partition,
        trade_killer_steam_id AS actor_steam_id,
        trade_killer_hltv_id AS actor_hltv_id,
        'trade_killer_hltv_id' AS actor_role
    FROM {{ ref('gold_trades') }}
    WHERE trade_killer_hltv_id IS NOT NULL
)

-- Sub-check: hltv_id not present in dim_players (dangling reference)
SELECT
    g.match_id,
    g.map_partition,
    g.actor_steam_id,
    g.actor_hltv_id,
    g.actor_role,
    CAST(NULL AS varchar) AS official_nickname,
    'hltv_id_not_in_dim_players' AS violation_type
FROM gold_trades_ids AS g
LEFT JOIN dim_players AS dp
    ON g.actor_hltv_id = dp.hltv_player_id
WHERE dp.hltv_player_id IS NULL
