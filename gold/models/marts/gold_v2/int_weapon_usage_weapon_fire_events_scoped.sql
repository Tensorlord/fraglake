{{ config(materialized='table', tags=['gold_v2']) }}

{#
  ============================================================================
  int_weapon_usage_weapon_fire_events_scoped — fact_weapon_usage mart-local
  scoped read of silver.weapon_fire_events
  (specs/fact_weapon_usage.md §2, §8).
  ============================================================================
  Grain: one weapon-fire event in an in-scope round, shooter side only
  (no aggregation — the mart collapses to player x round x weapon via
  shots_by_weapon).

  Same mart-local scoped-int rules as the other fact_*_scoped ints
  (specs/int_intermediates.md §2, _crosscutting.md pushdown invariant):
  source('silver_window', ...) only, gold_scope_predicate in the FIRST CTE
  (partition pruning), INNER JOIN int_run_scope on round keys
  (round-scope + rejected-maps inheritance — int_run_scope is the DISTINCT key
  set of int_round_base, which carries the dq_rejected_maps anti-join).

  Absorbs gold_weapon_usage.py:49-65 (weapon_fire_scoped): the
  `shooter_steam_id IS NOT NULL` filter is retained, and the weapon
  normalization is VERBATIM (gold_weapon_usage.py:56-60):
    weapon = UPPER(TRIM(COALESCE(weapon, 'UNKNOWN')))
    weapon_class_name = blank -> 'Unknown', else title-case
  The kills side applies the same verbatim normalization mart-side over
  int_kills_clean (which carries raw weapon columns), so both union branches
  share identical normalized keys.

  Projection: exactly the columns fact_weapon_usage consumes (card §2 shooter
  side projection) — round keys + match_date + shooter identity block +
  normalized weapon / weapon_class_name.
  ============================================================================
#}

WITH weapon_fire_events_scoped AS (
    SELECT
        wf.match_id,
        wf.map_partition,
        wf.round_num,
        wf.match_date,
        wf.shooter_steam_id,
        wf.shooter_name,
        wf.shooter_team_id,
        wf.shooter_team,
        wf.shooter_clan_name,
        wf.shooter_hltv_id,
        -- Weapon normalization VERBATIM (gold_weapon_usage.py:56-60); N6 owns
        -- the literal vocabulary (policies.yaml weapon_vocabulary_n6).
        UPPER(TRIM(COALESCE(wf.weapon, 'UNKNOWN'))) AS weapon,
        CASE
            WHEN LENGTH(TRIM(COALESCE(wf.weapon_class_name, ''))) = 0 THEN 'Unknown'
            ELSE CONCAT(UPPER(SUBSTR(TRIM(wf.weapon_class_name), 1, 1)), LOWER(SUBSTR(TRIM(wf.weapon_class_name), 2)))
        END AS weapon_class_name
    FROM {{ source('silver_window', 'weapon_fire_events') }} AS wf
    INNER JOIN {{ ref('int_run_scope') }} AS rs
        ON wf.match_id = rs.match_id
        AND wf.map_partition = rs.map_partition
        AND wf.round_num = rs.round_num
    WHERE {{ gold_scope_predicate('wf') }}
        AND wf.shooter_steam_id IS NOT NULL
)

SELECT
    *
FROM weapon_fire_events_scoped
