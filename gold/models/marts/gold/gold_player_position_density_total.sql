{#
  gold_player_position_density_total
  =============================================================================
  Serving rollup: aggregate gold_player_position_density across all match_dates
  to produce a lifetime per-(player, map, side) heatmap.

  Grain: (team_hltv_id, player_steam_id, map_name, side, x_bin, y_bin)

  total_samples = SUM(samples) — summed across match_date.

  density = total_samples / MAX(total_samples) OVER (PARTITION BY
      team_hltv_id, player_steam_id, map_name, side)
  so that each player's heatmap is normalised to [0, 1] per map+side.
  The hottest bin for a player/map/side will always be 1.0; all others
  are relative intensity. Down-stream rendering (View B / Evidence ECharts)
  maps density to opacity/colour.

  Plain table (full rebuild) — reads the partitioned density mart's ON-DISK
  Delta table via delta_scan, NOT the dbt ref() relation.
  No window_start_date/window_end_date vars of its own.

  Windowed-build clobber fix: gold_player_position_density is a
  window-scoped Python model — during a windowed (daily) build its dbt
  relation in this session contains ONLY the current window's rows (it
  replace-writes just the window partition to Delta and returns the window
  arrow table). A plain {{ ref('gold_player_position_density') }} here
  therefore resolved to the window-scoped session relation, and this
  "lifetime" rollup was recomputed from (and the Delta publish overwritten
  with) a single window's data on every daily run. Sourcing from
  delta_scan('<gold delta path>/gold_player_position_density') reads the full
  committed Delta history instead, so a windowed build's output is identical
  to a full-history rebuild's output.

  The {% set %} below keeps the DAG dependency on gold_player_position_density
  (so this model builds AFTER the density mart commits its fresh window
  partition to Delta) without using the window-scoped relation as data.
  gold_player_position_coverage needs no such guard only because it has no
  Delta publish path — nothing downstream reads its window-scoped session
  table from storage.
#}
{{ config(materialized='table') }}

-- Forced build-ordering dependency only; the relation is intentionally unused
-- (the data source is the on-disk Delta full history — see header comment).
{% set _density_build_ordering = ref('gold_player_position_density') %}

WITH agg AS (
    SELECT
        team_hltv_id,
        player_steam_id,
        map_name,
        side,
        x_bin,
        y_bin,
        SUM(samples)                               AS total_samples
    FROM delta_scan('{{ gold_delta_path("gold_player_position_density") }}')
    GROUP BY
        team_hltv_id,
        player_steam_id,
        map_name,
        side,
        x_bin,
        y_bin
),
-- Canonical player display name: resolved once per player across all bins/dates
-- so every bin for the same player shows the same name (mirrors coverage sibling).
player_display AS (
    SELECT
        player_steam_id,
        MAX(player_name)                           AS player_name
    FROM delta_scan('{{ gold_delta_path("gold_player_position_density") }}')
    GROUP BY player_steam_id
),
-- Canonical team display name: resolved once per team_hltv_id (alias-equal teams
-- always expose the same display string — mirrors gold_player_position_coverage).
team_display AS (
    SELECT
        team_hltv_id,
        MAX(team_name)                             AS team_name
    FROM delta_scan('{{ gold_delta_path("gold_player_position_density") }}')
    GROUP BY team_hltv_id
)

SELECT
    a.team_hltv_id,
    a.player_steam_id,
    pd.player_name,
    td.team_name,
    a.map_name,
    a.side,
    a.x_bin,
    a.y_bin,
    a.total_samples,
    CAST(a.total_samples AS double)
        / MAX(a.total_samples) OVER (
            PARTITION BY a.team_hltv_id, a.player_steam_id, a.map_name, a.side
        )                                           AS density
FROM agg AS a
LEFT JOIN player_display AS pd ON a.player_steam_id = pd.player_steam_id
LEFT JOIN team_display   AS td ON a.team_hltv_id    = td.team_hltv_id
