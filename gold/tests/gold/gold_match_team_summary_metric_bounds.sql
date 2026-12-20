{#
  RECONCILIATION / BOUNDS TEST — gold_match_team_summary
  =====================================================================
  Status: INTEGRATION-GATED — requires the gold_match_team_summary table.
          Returns rows only on a violation (dbt fail-on-rows convention).

  CONTRACT BEING TESTED
  ─────────────────────
  Every row in gold_match_team_summary must satisfy:
    - rounds_played > 0           (no zero-round team side-stint rows)
    - round_win_rate IN [0, 1]    (rate, not a count)
#}

SELECT
    match_id,
    map_partition,
    team_identity_key,
    side_stint_number,
    team_side,
    rounds_played,
    round_win_rate
FROM {{ ref('gold_match_team_summary') }}
WHERE rounds_played <= 0
   OR round_win_rate < 0.0
   OR round_win_rate > 1.0
