{{
  config(
    tags=['gold', 'dq'],
    severity='error'
  )
}}

{#
  DQ Gate 1 — One canonical name per team_hltv_id
  =========================================================
  Source: docs/identity_dq_and_normalizer_rules.md, TEAMS § DQ guards #1

  Assert: no team_hltv_id has more than 1 distinct team_canonical_name in
  gold_match_team_summary, EXCEPT ids in the legit-rename allowlist.

  The allowlist covers teams that genuinely rebranded — the old and new name are
  semantically different organisations playing under the same numeric HLTV id:
    13355  Nemesis  (formerly GUN5)
    13573  ex-Zero Tenacity  (EX-Z10)
    13664  ex-KRÜ  (DESPEDIDOS / c0kistas)
    13675  ex-FUT Academy
    13665  FarmVille  (formerly Straight2Killin)
    13624  ELITES  (formerly Zetta Games)
    10997  Procyon  (formerly XABI ALONSO)
    11581  HOTU  (formerly team_dukefissura)
    13719  Chaos  (formerly Chaos Growth Gamming — typo in original)
    13586  ex-GANK
    13617  ex-RUBY

  A violation here means the canonical-name fix has regressed:
  team_canonical_name must be derived from dim_team (one name per id) so more
  than 1 distinct name on the same id signals either a dim_team build failure
  or a resolver that is writing raw clans instead of dim_team names.

  Returns the offending rows so 0 rows = pass.
#}

{%- set legit_rename_allowlist = [13355, 13573, 13664, 13675, 13665, 13624, 10997, 11581, 13719, 13586, 13617] -%}

WITH team_name_counts AS (
    SELECT
        team_hltv_id,
        COUNT(DISTINCT team_canonical_name) AS distinct_canonical_names,
        array_to_string(
            list_sort(list_distinct(list(team_canonical_name))),
            ' | '
        ) AS observed_names
    FROM {{ ref('gold_match_team_summary') }}
    WHERE team_hltv_id IS NOT NULL
    GROUP BY team_hltv_id
    HAVING COUNT(DISTINCT team_canonical_name) > 1
)

SELECT
    team_hltv_id,
    distinct_canonical_names,
    observed_names
FROM team_name_counts
WHERE team_hltv_id NOT IN (
    {{ legit_rename_allowlist | join(', ') }}
)
