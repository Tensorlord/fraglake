# Plan — Player Position Dashboards (CT/T coverage + radar heatmap)

Status legend: ✅ done · ⏳ todo · 🔗 cross-repo

## Goal

Two complementary dashboard views, each backed by a persisted gold model:

1. **Coverage view** — for a selected team, each player's *usual places* per map/side
   (named-callout footprint, 10s+25s pooled). Tabular + bar + player×callout heatmap.
2. **Radar density view** — for a selected player+map+side, a true spatial heatmap of
   where they spend the round, drawn over the map's radar image (every-2s positions
   from `silver.player_states`, binned to 256×256, overlaid with ECharts).

Locked decisions: summary = hard 10s+25s pooled · both sides (default CT) · 256×256 grid ·
interactive ECharts overlay · radar assets sourced by us.

## Repos & paths

- **Models / dbt** 🔗 `C:\path\to\workspace\Demoinfocs\gold_layer` (reference checkout)
  - models: `models/marts/gold/`, staging: `models/staging/silver/`, seeds: `seeds/`
- **Dashboard** 🔗 `C:\path\to\cs-platform\pipeline-wt1\evidence`
  - Evidence source: `trino_main` (Trino, catalog `main`), pages: `evidence/pages/`, static: `evidence/static/`
- **Build harness** (historical; the compose `dbt` service and local Trino were removed): dbt now runs via the `cs-gold-dbt` DuckDB runner in `pipeline/docker-compose.yaml`.

## Architecture / data flow

```
silver.player_states ──(extend)──> stg_silver_player_states (+position_x/y, is_alive)
        │                                   │
        │ (10/25/40s callouts, existing)    │ (every 128th tick, alive)
        ▼                                   ▼
gold_player_position_samples        gold_player_position_density   seeds/map_radar_calibration
        │  └────────────┐                   │  (team,player,map,side,           (map bbox + pos_x/pos_y/scale,
        ▼               │                   │   x_bin,y_bin,density)              radar PNG name)
gold_match_player_summary (map_name, team) ─┘                   │
        ▼                                                       │
gold_player_position_coverage  ✅                               │
  (team,player,map,side,place,coverage_pct,rank)                │
        │                                                       │
        ▼                                                       ▼
Evidence: pages/positions/  ── View A: coverage ──   View B: radar density (ECharts overlay)
```

---

## Workstream 1 — Coverage model + View A

### T1.1 ✅ `gold_player_position_coverage.sql` (DONE)
- Written at `models/marts/gold/gold_player_position_coverage.sql`. 10s+25s pooled, both sides,
  per (team, player, map, side, place) with `coverage_pct`, `rank`, `rounds_observed`, `n_maps`.
- Logic validated live (ASTRAL dust2 CT: pooling sharpened B 0.55→0.63, spawn 0.41→0.25).
- **Remaining for T1.1:** `dbt compile` + `dbt build --select gold_player_position_coverage`; spot-check row counts and that `coverage_pct` sums ≈ 1.0 per (player,map,side) before the ≥0.05 cut.

### T1.2 ⏳ Evidence View A — `evidence/pages/positions/index.md` (+ `[map].md` optional)
- Inputs: `<Dropdown>` team (from `gold_player_position_coverage`), map selector, side toggle (default CT), min-coverage slider (default 0.10).
- Components:
  - **Player × callout heatmap** for the selected team+map+side (rows=players, cols=places, value=`coverage_pct`).
  - **Per-player bars**: small-multiple horizontal bar of each player's top places.
  - Backing data table (player · place · coverage_pct · rounds_observed · n_maps).
- Verify: `npm run sources` + `npm run dev` in the evidence dir; confirm dropdowns populate and numbers match Trino spot-checks.

---

## Workstream 2 — Density model + radar View B

### T2.1 ⏳ Extend `stg_silver_player_states.sql`
- Add **pure projections** (no functions/joins — preserves the documented match_date partition pushdown):
  `src.position.x AS position_x`, `src.position.y AS position_y`, `src.is_alive`
  (optionally `src.position.z`, `src.view_x`, `src.view_y` for future use).
- Verify: `dbt compile` of staging; eyeball compiled SQL still pushes the `match_date` predicate.

### T2.2 ⏳ Seed `seeds/map_radar_calibration.csv`
- Columns: `map_name, world_min_x, world_max_x, world_min_y, world_max_y, pos_x, pos_y, scale, img_size, radar_image`.
- `world_*` bbox already measured (below). `pos_x/pos_y/scale`: inferno known (-2087/3870/4.9);
  source the other 6 + radar PNGs via awpy's runtime data downloader (or SimpleRadar) in T2.5.
- Empirical bbox seed values (from `player_states`):
  ancient [-2301,1396]×[-2531,1772] · anubis [-1972,1804]×[-1804,3168] ·
  dust2 [-2204,1788]×[-1164,3118] · inferno [-1731,2664]×[-767,3514] ·
  mirage [-2656,1456]×[-2603,888] · nuke [-2992,3498]×[-2480,935] · overpass [-3960,16]×[-3493,1670]
  (pad ~5% when binning so edge positions aren't clipped).
- Register seed columns/types in `seeds/` schema yml; `dbt seed --select map_radar_calibration`.

### T2.3 ⏳ `gold_player_position_density.sql` (the heavy model)
- **Mirror `gold_player_position_samples`'s incremental contract**: `materialized='incremental'`,
  `incremental_strategy='append'`, `partitioned_by ['match_date']`, explicit `location`,
  `pre_hook` window DELETE, required `window_start_date`/`window_end_date` vars, reject `match_id`/`map_partition` vars.
- Logic: read `stg_silver_player_states` (windowed) → keep `is_alive` and **every 128th tick**
  (`tick % 128 = 0`, or `floor(round_time_from_freeze_end/2)` de-dup for tick-origin safety) →
  join `gold_match_player_summary` for `map_name`+team, `gold_rejected_maps_cte()` to drop rejects →
  join seed bbox → bin: `x_bin = least(255, greatest(0, floor((position_x - min_x)/(max_x-min_x)*256)))`, same for y →
  aggregate `COUNT(*) AS samples` per `(team_name, team_hltv_id, player_steam_id, player_name, map_name, side, match_date, x_bin, y_bin)`.
- Keep `match_date` in grain (partition) so incremental DELETE+append stays correct; dashboard re-aggregates across dates.
- **Perf guards** (player_states is the heaviest source): window every build; push `is_alive`+tick filter+`match_date` before the join; consider building over the full Feb17→Jun02 range in monthly windows; watch the Trino long-run degradation note (restart Trino between heavy windows if needed).
- Verify: build ONE small window first (e.g. `2026-05-01`→`2026-05-07`), check bin ranges are 0–255, density nonzero, and a known player's hot bins land in the right map area before full backfill.

### T2.4 ⏳ Density rollup for serving (optional but recommended)
- A light `gold_player_position_density_total` (or a dashboard CTE) summing `samples` across `match_date`
  per (team,player,map,side,x_bin,y_bin) + a per-(player,map,side) normalizer (`density = samples/max_samples`)
  so the heatmap shows relative intensity and one busy player isn't uniformly hotter. Keeps Evidence query trivial.

### T2.5 ⏳ Radar assets + calibration finalization
- Fetch the 7 active-duty radar PNGs (CS2) → `evidence/static/radars/<map>.png` (1024×1024).
- Capture `pos_x/pos_y/scale` for all 7 into the seed (awpy data downloader / SimpleRadar / game `resource/overviews/*.txt`).
- Sanity: for each map, `pos_x ≤ world_min_x` and `pos_x + 1024*scale ≥ world_max_x` (and y inverted) — confirms the play-area bbox sits inside the radar frame (already verified for inferno).

### T2.6 ⏳ Evidence View B — radar density overlay (custom ECharts)
- Inputs: player dropdown, map dropdown, side toggle.
- `<ECharts>` config: radar PNG as a `graphic` image background sized to the plot; `heatmap` series in
  pixel coords. Transform bin → world center `(min_x + (x_bin+0.5)/256*(max_x-min_x), …)` → pixel via
  `px=(x−pos_x)/scale`, `py=(pos_y−y)/scale` (scale×1024 form; y uses `−scale`). Tune blur/opacity.
- Fallback if the overlay proves fiddly: pre-render PNG heatmaps per (player,map,side) offline and display the image (static, no live filter).
- Verify: pick a known anchor (e.g. meowpop B on dust2) — hot zone must sit on B site over the radar.

---

## Workstream 3 — Integration & tracking

### T3.1 ⏳ dbt quality gates
- Add schema tests for the two new models: `gold_player_position_coverage` (coverage_pct in (0,1], rank ≥1,
  unique (team,player,map,side,place)) and `gold_player_position_density` (x_bin/y_bin in [0,255],
  unique grain, samples > 0). Run `dbt test --select gold_player_position_coverage gold_player_position_density`.

### T3.2 ⏳ Task breakdown (recommended)
- Split the work into tasks mirroring T1.x/T2.x/T3.x with a Definition-of-Ready (acceptance criteria,
  verifier probes, overlap risk). Lets the heavy density
  backfill and the Evidence work be tracked/resumed across sessions.

---

## Build / run order

1. T1.1 finish (compile+build coverage) → T1.2 View A  *(fast win, no silver scan)*
2. T2.1 staging → T2.2 seed (bbox now, constants in T2.5) → T2.3 density (small window) → T2.4 rollup
3. T2.5 radar assets/constants → T2.6 View B overlay
4. T3.1 tests → backfill density full date range → T3.2 track

## Risks & mitigations

- **player_states scan cost / timeouts** → windowed incremental builds, partition pushdown via pure-projection staging, monthly backfill, restart Trino between heavy windows (per longrun-degradation note).
- **Tick sampling skew** (variable tick origin) → prefer `floor(round_time_from_freeze_end/2)` dedup over raw `tick % 128`.
- **Radar mis-alignment** → validate inferno-style bbox-inside-frame check per map; fall back to pre-rendered PNGs if ECharts overlay calibration is stubborn.
- **Identity flicker across maps** (silver per-map identity, known issue) → key density/coverage on `player_steam_id`; carry `player_name` via `arbitrary()` only for display.
- **Cross-repo coordination** → models land in gold_layer; Evidence reads built Trino tables — build models first, then wire pages.

## Acceptance criteria

- `gold_player_position_coverage` and `gold_player_position_density` build green and pass T3.1 tests over the full Feb17→Jun02 range.
- View A: pick a team → see all players' usual places per map/side, numbers match Trino.
- View B: pick a player+map+side → density heatmap renders correctly aligned on the radar (anchor spots land on the right sites).
