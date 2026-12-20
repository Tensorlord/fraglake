{#
  DQ GATE — Every gold_objective_events actor hltv_id present in dim_players  (WARN)
  ==================================================================================
  Severity: WARN (triage, do not hard-block — matches the pre-existing player-id
            gate rationale: known dangling hltv_ids are absent from HLTV
            dim_players; surfaced here, never silently dropped).

  CONTRACT:
    Every non-null actor hltv_id in gold_objective_events (planting_actor_hltv_id,
    defusing_actor_hltv_id) must have a matching row in dim_players
    (hltv_player_id). A missing row means the id carried from the bomb-plant /
    bomb-defuse staging chain is dangling — surfaced here, never silently dropped.

  GRAIN (matches the clutch gates): one row per DISTINCT dangling occurrence of
    (match_id, map_partition, actor_hltv_id, actor_role), deduped across rounds.
    The WARN count is therefore distinct dangling occurrences — NOT round rows
    and NOT distinct dangling ids.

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

gold_objective_ids AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        planting_actor_hltv_id AS actor_hltv_id,
        'planting_actor_hltv_id' AS actor_role
    FROM {{ ref('gold_objective_events') }}
    WHERE planting_actor_hltv_id IS NOT NULL

    UNION ALL

    SELECT DISTINCT
        match_id,
        map_partition,
        defusing_actor_hltv_id AS actor_hltv_id,
        'defusing_actor_hltv_id' AS actor_role
    FROM {{ ref('gold_objective_events') }}
    WHERE defusing_actor_hltv_id IS NOT NULL
)

-- Sub-check: hltv_id not present in dim_players (dangling reference)
SELECT
    g.match_id,
    g.map_partition,
    g.actor_hltv_id,
    g.actor_role,
    CAST(NULL AS varchar) AS official_nickname,
    'hltv_id_not_in_dim_players' AS violation_type
FROM gold_objective_ids AS g
LEFT JOIN dim_players AS dp
    ON g.actor_hltv_id = dp.hltv_player_id
WHERE dp.hltv_player_id IS NULL
