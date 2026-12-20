{{
  config(
    tags=['gold', 'dq'],
    severity='error'
  )
}}

{#
  DQ Gate 3 — Exactly 2 resolved teams per map (where any confident team present)
  =========================================================
  Source: docs/identity_dq_and_normalizer_rules.md, TEAMS § DQ guards #3

  Assert: among maps (match_id + map_partition) where at least one
  "confirmed" or "auto_confident" team stint is present, there are exactly 2
  distinct non-NULL, non-synthetic team_hltv_id values.

  Background from the doc:
    - 5,450 maps have 2 resolved teams (correct)
    - 61 maps have 1 resolved team (complement-inference miss — alert)
    - 4,832 maps have 0 resolved teams (no confident teams present — excluded)

  The filter "where any confirmed/auto_confident team is present" means we only
  test maps where the resolver had enough signal to resolve at least one side.
  Maps where BOTH sides are NULL/reconstructed are excluded — those fall under
  Gate 2 (bounded NULL rate).

  "distinct team_hltv_id" uses only positive, non-NULL ids because:
    - NULL ids are unresolved
    - negative ids are synthetic reconstructed ids (resolver writes -ABS(team_id))
  Both are excluded from the "resolved teams" count.

  The 61 single-resolved-team maps are the known complement-inference miss
  population. This test will flag them on current gold, which is EXPECTED — the
  fix is a complement-inference pass or a full backfill.
  After a complete gold rebuild with the fix, this count should drop to
  near 0.

  Returns offending maps so 0 rows = pass.
#}

WITH map_confident_teams AS (
    SELECT
        match_id,
        map_partition,
        -- Collect ALL distinct positive non-NULL team_hltv_ids per map
        -- (regardless of identity_status — we want resolved ids present on the map)
        COUNT(DISTINCT
            CASE
                WHEN team_hltv_id IS NOT NULL AND team_hltv_id > 0
                THEN team_hltv_id
                ELSE NULL
            END
        ) AS distinct_resolved_team_ids,
        -- Flag whether any confirmed/auto_confident stint exists on this map
        MAX(
            CASE
                WHEN team_identity_status IN ('confirmed', 'auto_confident')
                THEN 1
                ELSE 0
            END
        ) AS has_confident_team,
        array_to_string(
            list_sort(list_distinct(list(
                CASE
                    WHEN team_hltv_id IS NOT NULL AND team_hltv_id > 0
                    THEN CAST(team_hltv_id AS varchar)
                    ELSE NULL
                END
            ))),
            ', '
        ) AS resolved_team_ids
    FROM {{ ref('gold_match_team_summary') }}
    GROUP BY match_id, map_partition
)

SELECT
    match_id,
    map_partition,
    distinct_resolved_team_ids,
    resolved_team_ids
FROM map_confident_teams
WHERE has_confident_team = 1
  AND distinct_resolved_team_ids <> 2
