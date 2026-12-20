{{
  config(
    tags=['gold', 'dq'],
    severity='warn'
  )
}}

{#
  DQ Gate 2 — Bounded NULL/synthetic team_hltv_id rate
  =========================================================
  Source: docs/identity_dq_and_normalizer_rules.md, TEAMS § DQ guards #4

  Assert: the fraction of stints (match_id + map_partition + team_identity_key
  grain, i.e. side_stint_number rows) where team_hltv_id IS NULL or is
  synthetic (negative — encoded as -ABS(team_id) by the resolver) does not
  exceed a declared threshold.

  THRESHOLD: 5% (warn, not hard fail).
  Rationale: the measured NULL rate on current gold_match_team_summary is
  ~1.5% (391/26146; 0 negative ids). 5% sits ~3x above that — tight enough to
  catch a real regression, with headroom so current/partially-built gold does
  not fire. Revisit (and consider promoting to ERROR) once the full backfill
  is verified and the steady-state rate is confirmed.

  "Synthetic" here means team_hltv_id < 0. NOTE: the current gold model derives
  team_hltv_id as COALESCE(resolved, reconstructed) — always a positive HLTV id
  or NULL — so there are no negative ids in gold today (live count = 0). The
  `< 0` branch is kept as a defensive guard in case a future silver/resolver
  change reintroduces synthetic negative ids; it is currently inert.

  Severity: WARN — the gates exist to be satisfied after the backfill; a fail
  here on un-backfilled gold is expected and does NOT indicate a bad test.
  Tighten to ERROR + lower threshold once the backfill is verified.

  Returns a single diagnostic row (always) showing the rate; the test passes
  (0 violating rows returned) when the rate is within threshold.
  We return a row only when the rate EXCEEDS the threshold so that 0 rows
  from this test means "within acceptable bounds".
#}

{%- set null_synthetic_rate_threshold = 0.05 -%}

WITH stint_summary AS (
    SELECT
        COUNT(*) AS total_stints,
        SUM(
            CASE
                WHEN team_hltv_id IS NULL OR team_hltv_id < 0
                THEN 1
                ELSE 0
            END
        ) AS null_or_synthetic_stints
    FROM {{ ref('gold_match_team_summary') }}
),
rate_check AS (
    SELECT
        total_stints,
        null_or_synthetic_stints,
        CASE
            WHEN total_stints > 0
            THEN CAST(null_or_synthetic_stints AS DOUBLE) / CAST(total_stints AS DOUBLE)
            ELSE 0.0
        END AS null_or_synthetic_rate,
        CAST({{ null_synthetic_rate_threshold }} AS DOUBLE) AS threshold
    FROM stint_summary
)

SELECT
    total_stints,
    null_or_synthetic_stints,
    null_or_synthetic_rate,
    threshold
FROM rate_check
WHERE null_or_synthetic_rate > threshold
