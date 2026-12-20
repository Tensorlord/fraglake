{#
  gold_player_position_coverage
  =============================================================================
  Per-player "usual places" footprint, by team / map / side.

  Grain: one row per (team_hltv_id, player_steam_id, map_name, side, place).
  Source: the pre-aggregated gold_player_position_samples mart (10/25/40s
  callout snapshots) joined to gold_match_player_summary for real map_name and
  team identity.

  WHY 10s + 25s pooled (sample_offset_seconds IN (10,25)):
    Each round can contribute up to TWO observations — the player's callout at
    the 10s setup instant and at the 25s settled-hold instant. Pooling them:
      - weights a spot a player holds at BOTH moments twice (their true hold),
      - halves the weight of transient spots (e.g. still in CTSpawn at 10s but
        arrived on-site by 25s).
    This removes the CTSpawn-at-10s transit artifact and surfaces genuine
    coverage. (40s is intentionally excluded — by then positions reflect
    post-contact / rotation noise, not "where the player sets up to cover".)
    NOTE: ~0.5% of player-rounds carry only one of the 10s/25s samples; this
    is handled by counting DISTINCT (match_id, map_partition, round_num) for
    rounds_observed rather than dividing total observations by two.

  Both T and CT are emitted (side column); the dashboard defaults to CT and
  toggles T. coverage_pct = a place's share of the player's pooled observations
  for that map+side. Down-stream consumers filter by `rank` / `coverage_pct`.

  Grain key: (team_hltv_id, player_steam_id, map_name, side, place).
  team_name is a DISPLAY attribute resolved as MAX(team_name) per
  player_team_hltv_id — it is NOT a grain key, so alias-equal teams
  (e.g. 13746 → MTX/Matrix; 13788 → Clutchain/Clutchain fe) are merged into
  a single footprint.

  NOTE: ~3.75% of pooled observations have NULL player_team_hltv_id (unresolved
  team identity). These are excluded via WHERE player_team_hltv_id IS NOT NULL
  so they do not contribute to coverage_pct denominators or rank windows.
  Affected rows are NOT a data loss — they represent samples where silver
  identity resolution did not produce a canonical team; downstream consumers
  should be aware that coverage_pct denominators exclude identity-unresolved
  samples.

  Plain table (full rebuild) — it aggregates an existing gold mart, so it needs
  no match_date window vars of its own.
#}
{{ config(materialized='table') }}

WITH pos AS (
    SELECT
        p.match_id,
        p.map_partition,
        p.round_num,
        p.player_steam_id,
        p.player_side AS side,
        p.player_last_place_name AS place,
        d.map_name,
        d.player_team_hltv_id,
        COALESCE(d.player_canonical_name, d.player_name) AS player_name,
        CASE
            WHEN d.player_team_hltv_id = d.team1_hltv_id THEN d.team1_name
            WHEN d.player_team_hltv_id = d.team2_hltv_id THEN d.team2_name
        END AS team_name
    FROM {{ ref('gold_player_position_samples') }} AS p
    JOIN {{ ref('gold_match_player_summary') }} AS d
        ON p.match_id = d.match_id
        AND p.map_partition = d.map_partition
        AND p.player_steam_id = d.player_steam_id
    WHERE p.sample_offset_seconds IN (10, 25)
),
-- Canonical team display name: one row per hltv_id, resolved as MAX(team_name)
-- across all observations so alias-equal teams (e.g. 13746 → MTX/Matrix;
-- 13788 → Clutchain/Clutchain fe) always expose the same display string.
team_display AS (
    SELECT
        player_team_hltv_id,
        MAX(team_name) AS team_name
    FROM pos
    WHERE player_team_hltv_id IS NOT NULL
    GROUP BY player_team_hltv_id
),
unit_totals AS (
    SELECT
        player_team_hltv_id,
        player_steam_id,
        map_name,
        side,
        COUNT(*) AS total_obs,
        COUNT(DISTINCT (match_id, map_partition, round_num)) AS rounds_observed,
        COUNT(DISTINCT (match_id, map_partition)) AS n_maps,
        MAX(COALESCE(player_name, '')) AS player_name
    FROM pos
    WHERE player_team_hltv_id IS NOT NULL
    GROUP BY player_team_hltv_id, player_steam_id, map_name, side
),
place_counts AS (
    SELECT
        player_team_hltv_id,
        player_steam_id,
        map_name,
        side,
        place,
        COUNT(*) AS place_obs
    FROM pos
    WHERE player_team_hltv_id IS NOT NULL
    GROUP BY player_team_hltv_id, player_steam_id, map_name, side, place
),
ranked AS (
    SELECT
        td.team_name,
        ut.player_team_hltv_id AS team_hltv_id,
        ut.player_steam_id,
        ut.player_name,
        ut.map_name,
        pc.side,
        pc.place,
        CAST(pc.place_obs AS double) / ut.total_obs AS coverage_pct,
        ut.rounds_observed,
        ut.n_maps,
        ROW_NUMBER() OVER (
            PARTITION BY ut.player_team_hltv_id, ut.player_steam_id, ut.map_name, pc.side
            ORDER BY pc.place_obs DESC, pc.place ASC
        ) AS rank
    FROM place_counts AS pc
    JOIN unit_totals AS ut
        ON pc.player_team_hltv_id = ut.player_team_hltv_id
        AND pc.player_steam_id = ut.player_steam_id
        AND pc.map_name = ut.map_name
        AND pc.side = ut.side
    JOIN team_display AS td
        ON ut.player_team_hltv_id = td.player_team_hltv_id
    WHERE ut.total_obs >= 24  -- >= 12 rounds of pooled samples for a stable footprint
)

SELECT
    team_name,
    team_hltv_id,
    player_steam_id,
    player_name,
    map_name,
    side,
    place,
    coverage_pct,
    rounds_observed,
    n_maps,
    rank
FROM ranked
WHERE coverage_pct >= 0.05  -- drop incidental spots; "usual places" only
