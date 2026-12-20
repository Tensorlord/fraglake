{#
  DQ GATE 5 (sub-A) — No raw-name leak into player_canonical_name  (ERROR)
  ============================================================================
  History: promoted from WARN to ERROR.
  Severity: ERROR (see "WHY ERROR NOW" below)
  Tags: gold, dq

  CONTRACT:
    player_canonical_name must match the official nickname in dim_players,
    compared case-insensitively + trimmed (see "CASE NORMALIZATION").
    A mismatch means the raw parser alias was written into player_canonical_name
    instead of the resolved official nickname — a "raw-string leak".
    NULL player_canonical_name is handled by Gate 4; only rows where a value
    IS set but does NOT match the dim_players nickname are flagged here.

  WHY ERROR NOW:
    The model now resolves player_canonical_name from player_hltv_id via the new
    gold dim_players dimension (COALESCE(dim_players.canonical_nickname,
    pis.player_canonical_name, NULL)) and NEVER falls back to the raw parser name
    (pp.player_name) — exactly the fix teams got. After a gold rebuild over
    the affected date range, every row with a valid hltv_id present in dim_players
    carries the dim_players nickname (or the resolver-clean silver name), so the
    raw-name-leak residual for those rows drops to ~0. This gate now hard-blocks any
    regression that reintroduces a raw parser name into player_canonical_name.

  CASE NORMALIZATION:
    dim_players.nickname is mixed-case (correctly-cased HLTV display names, e.g.
    "KRIMZ", "MARNILOO", alongside legitimately-lowercase ones like "hek"). gold
    holds the correctly-cased HLTV display name too. We compare LOWER(TRIM(...)) on
    both sides so the gate fires only on GENUINE leaks (clan tags, mojibake, a wrong
    nickname) and not on incidental case differences.

  SCOPE (intentionally split from the dangling-id check):
    Only rows whose player_hltv_id EXISTS in dim_players are in scope here — those
    are the rows the dim_players resolver can clean. The ~8 dangling hltv_ids that
    are NOT in HLTV dim_players (3675/9827/20642/20783/25857/25859-61) resolve to a
    NULL canonical (not a raw leak) and are surfaced separately by the WARN sibling
    test dq_player_hltv_id_in_dim_players (Gate 5 sub-B), which is NOT promoted to
    ERROR (non-goal — dim_players coverage is out of scope).

  SCOPE TABLE:
    gold_match_player_summary (rows with non-null player_hltv_id) joined against
    platform_pg.hltv_metadata_bronze.dim_players (hltv_player_id, nickname).

  0 rows returned = PASS.  Any rows = ERROR.
#}

{{ config(tags=['gold', 'dq'], severity='error') }}

WITH dim_players AS (
    -- Use the gold dim_players mart (canonical_nickname, already deduped 1:1 per id).
    SELECT hltv_player_id, canonical_nickname AS official_nickname
    FROM {{ ref('dim_players') }}
    WHERE hltv_player_id IS NOT NULL
      AND canonical_nickname IS NOT NULL
      AND TRIM(canonical_nickname) <> ''
),

gold_player_ids AS (
    SELECT DISTINCT
        match_id,
        map_partition,
        player_steam_id,
        player_hltv_id,
        player_canonical_name,
        player_identity_status
    FROM {{ ref('gold_match_player_summary') }}
    WHERE player_hltv_id IS NOT NULL
)

-- Sub-check A: canonical_name ≠ official nickname (raw-string leak), scoped to
-- hltv_ids that EXIST in dim_players (the rows the resolver is responsible for).
SELECT
    g.match_id,
    g.map_partition,
    g.player_steam_id,
    g.player_hltv_id,
    g.player_canonical_name,
    dp.official_nickname,
    'canonical_name_raw_leak' AS violation_type
FROM gold_player_ids AS g
INNER JOIN dim_players AS dp
    ON g.player_hltv_id = dp.hltv_player_id
WHERE g.player_canonical_name IS NOT NULL
  -- case-insensitive + trimmed: fire on GENUINE leaks only (clan tags, mojibake,
  -- wrong nickname), not incidental case differences.
  AND LOWER(TRIM(g.player_canonical_name)) <> LOWER(TRIM(dp.official_nickname))
