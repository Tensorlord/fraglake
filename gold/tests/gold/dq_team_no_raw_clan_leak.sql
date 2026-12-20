{{
  config(
    tags=['gold', 'dq'],
    severity='error'
  )
}}

{#
  DQ Gate 4 — No raw-clan leak into team_canonical_name
  =========================================================
  Source: docs/identity_dq_and_normalizer_rules.md, TEAMS § DQ guards #5

  Assert: every non-NULL team_canonical_name in gold_match_team_summary that
  is associated with a resolved (non-NULL, non-synthetic) team_hltv_id must
  appear as a canonical_team_name in dim_team.

  More precisely, this gate catches any DIVERGENCE between team_canonical_name
  and dim_team's canonical name for the same id — whether from a true raw-clan
  leak (the demo's player clan tag) OR from a legitimate HLTV alternate/
  abbreviated name (e.g. "NAVI" vs "Natus Vincere", "NIP" vs "Ninjas in
  Pyjamas") flowing through the gold per-match name fallback on stale
  pre-dim_team-wiring rows. A clean full-refresh routes both through the
  dim_team join and collapses them to the canonical name. The fix wired
  dim_team into gold_team_round_stats; this gate verifies the wiring holds.

  Rows where team_hltv_id IS NULL or < 0 are excluded — those are unresolved
  stints; they legitimately have no HLTV name and fall under Gate 2 instead.

  How this catches a regression:
    - Before the fix: team_canonical_name came from silver's raw clan field
      (e.g. "NiP", "a player's team", "NAVI") — a raw string that would NOT be in
      dim_team's canonical names.
    - After the fix: team_canonical_name = dim_team.canonical_team_name
      (e.g. "Ninjas in Pyjamas", "G2 Esports", "Natus Vincere") — which DOES
      appear in dim_team.

  The join uses LEFT JOIN on team_hltv_id + canonical_team_name. If the
  dim_team row for that id exists but has a different canonical_team_name, the
  join misses — the test catches the mismatch.

  Note: dim_team is the gold-layer dimension. It is a dbt model
  ref, not a raw Trino catalog ref, so this test runs entirely within the
  gold layer without external catalog dependencies.

  Returns offending stints so 0 rows = pass.
#}

WITH resolved_stints AS (
    SELECT DISTINCT
        gts.team_hltv_id,
        gts.team_canonical_name
    FROM {{ ref('gold_match_team_summary') }} AS gts
    WHERE gts.team_hltv_id IS NOT NULL
      AND gts.team_hltv_id > 0
      AND gts.team_canonical_name IS NOT NULL
      AND TRIM(gts.team_canonical_name) <> ''
),
dim_team_names AS (
    SELECT
        hltv_team_id,
        canonical_team_name
    FROM {{ ref('dim_team') }}
    WHERE canonical_team_name IS NOT NULL
      AND TRIM(canonical_team_name) <> ''
)

SELECT
    rs.team_hltv_id,
    rs.team_canonical_name AS leaked_canonical_name
FROM resolved_stints AS rs
LEFT JOIN dim_team_names AS dt
    ON rs.team_hltv_id = dt.hltv_team_id
   AND rs.team_canonical_name = dt.canonical_team_name
WHERE dt.hltv_team_id IS NULL
