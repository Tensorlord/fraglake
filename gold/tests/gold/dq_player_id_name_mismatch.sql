{#
  DQ GATE 5 (sub-C) — Resolver mis-assignment guard: resolved nickname vs raw alias  (WARN)
  ==========================================================================================
  Complementary guard added alongside the sub-A
        raw-name-leak ERROR gate.
  Severity: WARN (this surfaces a SEPARATE problem we are NOT fixing here — see below)
  Tags: gold, dq

  WHY THIS EXISTS (the masking risk):
    The player-name fix now resolves player_canonical_name FROM player_hltv_id via dim_players. That
    fix makes sub-A (raw-name-leak) pass for any row with a valid id — including a row
    whose player_hltv_id is MIS-ASSIGNED. For a mis-assigned row, canonical_name is
    overwritten with the WRONG id's nickname, which then trivially matches that wrong
    id's dim_players nickname and sub-A goes green. The mis-assignment would be
    completely masked. This guard keeps such mis-assignments VISIBLE by checking that
    the resolved id's nickname actually AGREES with the player's observed raw alias.

  CONTRACT:
    For every row with a non-null player_hltv_id that EXISTS in dim_players, the
    observed raw parser name (player_raw_name) must agree — normalized (lowercased,
    non-alphanumerics stripped) — with the resolved id's official nickname OR with one
    of that id's known nickname_aliases. Agreement also holds when one normalized form
    is a (non-empty) substring of the other, which tolerates clan-tag prefixes/suffixes
    and minor decorations (e.g. raw "-Zaha_" vs nickname "Zaha"). A row where the raw
    name agrees with NONE of these is a likely id mis-assignment and is flagged.

    Rows whose raw name normalizes to empty (pure punctuation/mojibake) are NOT flagged
    here — those are a name-quality problem, not an id mis-assignment, and would create
    noise. This guard targets the specific masking risk only.

  WHY WARN, NOT ERROR:
    Resolver mis-assignment FIXES are out of scope here (handled by the
    collision guard / future resolver work). This test only ADDS visibility. Keep WARN so
    mis-assignments are surfaced for triage without hard-blocking gold builds.

  SCOPE TABLE:
    gold_match_player_summary (rows with non-null player_hltv_id present in dim_players)
    joined against the gold dim_players dimension (canonical_nickname + nickname_aliases).

  0 rows returned = PASS.  Any rows = WARN.
#}

{{ config(tags=['gold', 'dq'], severity='warn') }}

WITH dim AS (
    SELECT
        hltv_player_id,
        canonical_nickname,
        nickname_aliases
    FROM {{ ref('dim_players') }}
    WHERE canonical_nickname IS NOT NULL
      AND TRIM(canonical_nickname) <> ''
),

-- Normalize: lowercase + strip everything except [a-z0-9].
gold_rows AS (
    SELECT
        match_id,
        map_partition,
        player_steam_id,
        player_hltv_id,
        player_canonical_name,
        player_raw_name,
        REGEXP_REPLACE(LOWER(TRIM(player_raw_name)), '[^a-z0-9]', '') AS raw_norm
    FROM {{ ref('gold_match_player_summary') }}
    WHERE player_hltv_id IS NOT NULL
      AND player_raw_name IS NOT NULL
      AND TRIM(player_raw_name) <> ''
),

-- Per-id normalized alias set (canonical_nickname + all nickname_aliases), so we can
-- check the raw name against ANY known good alias for the resolved id, not just the
-- single canonical nickname.
dim_alias_norms AS (
    SELECT
        d.hltv_player_id,
        REGEXP_REPLACE(LOWER(TRIM(a.alias)), '[^a-z0-9]', '') AS alias_norm
    FROM dim AS d
    CROSS JOIN UNNEST(
        -- canonical_nickname unioned with the alias array
        d.nickname_aliases || ARRAY[d.canonical_nickname]
    ) AS a (alias)
)

SELECT
    g.match_id,
    g.map_partition,
    g.player_steam_id,
    g.player_hltv_id,
    g.player_canonical_name,
    g.player_raw_name,
    'player_id_name_mismatch' AS violation_type
FROM gold_rows AS g
INNER JOIN dim AS d
    ON g.player_hltv_id = d.hltv_player_id
WHERE g.raw_norm <> ''
  -- No agreement with ANY normalized alias of the resolved id:
  --   - not equal to an alias, AND
  --   - raw is not a substring of an alias, AND
  --   - no alias is a substring of raw
  -- => the observed raw name does not match the id the resolver assigned.
  AND NOT EXISTS (
      SELECT 1
      FROM dim_alias_norms AS an
      WHERE an.hltv_player_id = g.player_hltv_id
        AND an.alias_norm <> ''
        AND (
            -- exact match always counts as agreement
            an.alias_norm = g.raw_norm
            -- substring (either direction) only for aliases long enough that a
            -- hit is meaningful. Short 2-3 char aliases are a substring of
            -- almost any raw name, which would hide real mis-assignments for
            -- short-nick players — so for those, require an exact match above.
            OR (
                LENGTH(an.alias_norm) >= 4
                AND (
                    STRPOS(an.alias_norm, g.raw_norm) > 0
                    OR STRPOS(g.raw_norm, an.alias_norm) > 0
                )
            )
        )
  )
