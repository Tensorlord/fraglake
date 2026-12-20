{#
  DQ GATE 1 — steam_id → >1 hltv_id == 0  (HARD FAIL)
  =====================================================
  Severity: ERROR (hard fail)
  Tags: gold, dq

  CONTRACT:
    Among rows with a "confident" identity status (confirmed, auto_confident),
    no player_steam_id must map to more than one distinct player_hltv_id.
    The baseline is 0 violations; any row returned here is a real data bug.

  SCOPE:
    gold_match_player_summary: one row per (match_id, map_partition, player_steam_id).
    We treat each unique (player_steam_id, player_hltv_id) pair across ALL maps
    to check whether a single steam account ever resolved to two different hltv ids.

  CONFIDENT STATUSES (inclusive):
    'confirmed', 'auto_confident'
    Exclude: null, 'needs_review', 'unresolved', 'fallback', 'reconstructed'

  0 rows returned = PASS.  Any rows = FAIL (hard).
#}

{{ config(tags=['gold', 'dq'], severity='error') }}

WITH confident_rows AS (
    SELECT
        player_steam_id,
        player_hltv_id
    FROM {{ ref('gold_match_player_summary') }}
    WHERE player_identity_status IN ('confirmed', 'auto_confident')
      AND player_steam_id IS NOT NULL
      AND player_hltv_id  IS NOT NULL
),

distinct_pairs AS (
    SELECT DISTINCT
        player_steam_id,
        player_hltv_id
    FROM confident_rows
),

steam_to_hltv_counts AS (
    SELECT
        player_steam_id,
        COUNT(DISTINCT player_hltv_id) AS distinct_hltv_ids,
        array_to_string(
            list_sort(list(CAST(player_hltv_id AS varchar))),
            ', '
        ) AS hltv_id_list
    FROM distinct_pairs
    GROUP BY player_steam_id
    HAVING COUNT(DISTINCT player_hltv_id) > 1
)

SELECT
    player_steam_id,
    distinct_hltv_ids,
    hltv_id_list
FROM steam_to_hltv_counts
