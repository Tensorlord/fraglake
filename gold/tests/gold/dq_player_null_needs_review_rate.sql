{#
  DQ GATE 4 — NULL + needs_review rate ≤ ~1.5%  (WARN)
  =======================================================
  Severity: WARN
  Tags: gold, dq

  CONTRACT:
    The combined rate of rows where player_hltv_id IS NULL OR
    player_identity_status = 'needs_review' must stay at or below 1.5%.
    Baseline at time of writing: ~1.43% null + small needs_review share.

    Threshold = 0.015 (1.5%).  A rate above this indicates the resolver
    is regressing — either the backfill is incomplete or a code change
    introduced new unresolved cases.

  SCOPE:
    gold_match_player_summary, all rows (full history).
    Returns ONE summary row when the rate exceeds the threshold; 0 rows = PASS.
#}

{{ config(tags=['gold', 'dq'], severity='warn') }}

WITH rate_calc AS (
    SELECT
        COUNT(*)                                                        AS total_rows,
        CAST(
            SUM(
                CASE
                    WHEN player_hltv_id IS NULL
                      OR player_identity_status = 'needs_review'
                    THEN 1
                    ELSE 0
                END
            ) AS DOUBLE
        )                                                               AS unresolved_rows,
        CAST(
            SUM(
                CASE
                    WHEN player_hltv_id IS NULL
                      OR player_identity_status = 'needs_review'
                    THEN 1
                    ELSE 0
                END
            ) AS DOUBLE
        ) / NULLIF(COUNT(*), 0)                                         AS unresolved_rate
    FROM {{ ref('gold_match_player_summary') }}
)

SELECT
    total_rows,
    CAST(unresolved_rows AS BIGINT)  AS unresolved_rows,
    unresolved_rate,
    0.015                            AS threshold
FROM rate_calc
WHERE unresolved_rate > 0.015
