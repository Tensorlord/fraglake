{#
  DQ GATE 3 — Resolved distinct hltv players per map between 10 and 12  (WARN)
  =============================================================================
  Severity: WARN
  Tags: gold, dq

  CONTRACT:
    CS2 maps have 5 players per team, so 10 total per map is the modal number.
    Legitimate subs and tactical timeouts can produce 11 or 12.
    Any map with:
      - fewer than 10 distinct confident player_hltv_id  → under-resolution
        (suggests identity failures: unresolved / needs_review rows swamping map)
      - more than 12 distinct confident player_hltv_id   → over-assignment
        (suggests a merge error assigned same hltv_id to multiple steam accounts)
    should be flagged for investigation.

  SCOPE:
    Counts DISTINCT player_hltv_id values per (match_id, map_partition) where
    player_identity_status IN ('confirmed', 'auto_confident') AND player_hltv_id IS NOT NULL.
    Maps where NO confident player was resolved (0 confident rows) are excluded —
    they would be caught by Gate 4 (NULL/needs_review rate).

  0 rows returned = PASS.  Any rows = WARN.
#}

{{ config(tags=['gold', 'dq'], severity='warn') }}

WITH confident_players_per_map AS (
    SELECT
        match_id,
        map_partition,
        match_date,
        COUNT(DISTINCT player_hltv_id) AS distinct_confident_hltv_players
    FROM {{ ref('gold_match_player_summary') }}
    WHERE player_identity_status IN ('confirmed', 'auto_confident')
      AND player_hltv_id IS NOT NULL
    GROUP BY
        match_id,
        map_partition,
        match_date
)

SELECT
    match_id,
    map_partition,
    match_date,
    distinct_confident_hltv_players,
    CASE
        WHEN distinct_confident_hltv_players < 10 THEN 'under_resolution'
        WHEN distinct_confident_hltv_players > 12 THEN 'over_assignment'
        ELSE 'ok'
    END AS violation_type
FROM confident_players_per_map
WHERE distinct_confident_hltv_players < 10
   OR distinct_confident_hltv_players > 12
