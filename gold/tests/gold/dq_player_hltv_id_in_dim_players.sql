{#
  DQ GATE 5 (sub-B) — Every gold player_hltv_id present in dim_players  (WARN)
  ============================================================================
  Origin: split out of dq_player_no_raw_name_leak when sub-A
        was promoted to ERROR. Logic is UNCHANGED from the original Gate 5 sub-B.
  Severity: WARN (see "WHY WARN, NOT ERROR" below)
  Tags: gold, dq

  CONTRACT:
    Every non-null player_hltv_id in gold_match_player_summary must have a matching
    row in platform_pg.hltv_metadata_bronze.dim_players. A missing row means the resolver
    wrote an hltv_id that doesn't exist in the metadata authority — a dangling
    reference. Those rows resolve to a NULL player_canonical_name (not a raw leak).

  WHY WARN, NOT ERROR:
    ~8 known dangling hltv_ids (3675/9827/20642/20783/25857/25859-61) are absent from
    HLTV dim_players. Completing dim_players coverage for them is EXPLICITLY OUT of
    scope (user decision). They are surfaced here for triage but
    do NOT hard-block gold builds. Keep WARN until dim_players coverage is addressed
    in a separate task.

  SCOPE:
    gold_match_player_summary (rows with non-null player_hltv_id) LEFT JOINed against
    platform_pg.hltv_metadata_bronze.dim_players.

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

gold_player_ids AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        player_steam_id,
        player_hltv_id,
        player_canonical_name,
        player_identity_status
    FROM {{ ref('gold_match_player_summary') }}
    WHERE player_hltv_id IS NOT NULL
)

-- Sub-check B: hltv_id not present in dim_players (dangling reference)
SELECT
    g.match_id,
    g.map_partition,
    g.player_steam_id,
    g.player_hltv_id,
    g.player_canonical_name,
    CAST(NULL AS varchar)          AS official_nickname,
    'hltv_id_not_in_dim_players'   AS violation_type
FROM gold_player_ids AS g
LEFT JOIN dim_players AS dp
    ON g.player_hltv_id = dp.hltv_player_id
WHERE dp.hltv_player_id IS NULL
