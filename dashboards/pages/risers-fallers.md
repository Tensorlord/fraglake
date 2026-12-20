---
title: Risers & Fallers
---

```sql base
select *
from duckdb_main.player_match_summary
where player_steam_id is not null
```

```sql anchor_date
select max(cast(match_date as date)) as latest_date
from ${base}
```

```sql window_options
select * from (values
  (30,  '30-day baseline'),
  (60,  '60-day baseline'),
  (90,  '90-day baseline')
) t(days, label)
```

```sql event_options
select distinct event_name
from ${base}
where event_name is not null
order by event_name
```

```sql map_options
select distinct map_name
from ${base}
where map_name is not null
order by map_name
```

<Dropdown
  name=baseline_window
  title="Baseline window (trailing)"
  data={window_options}
  value=days
  label=label
  defaultValue=30
/>

<Dropdown
  name=event_filter
  title="Event"
  data={event_options}
  value=event_name
  label=event_name
  multiple=true
  selectAllByDefault=true
/>

<Dropdown
  name=map_filter
  title="Map"
  data={map_options}
  value=map_name
  label=map_name
  multiple=true
  selectAllByDefault=true
/>

```sql min_maps_option
select * from (values
  (3,  '3 maps'),
  (5,  '5 maps'),
  (10, '10 maps')
) t(min_maps, label)
```

<Dropdown
  name=min_maps_filter
  title="Min maps (each window)"
  data={min_maps_option}
  value=min_maps
  label=label
  defaultValue=3
/>

```sql windowed
-- Partition each player-map row into: recent (last 7d), baseline (7d+1 .. baseline_window days)
-- Anchor on the latest available date so the page works on any data snapshot.
with anchor as (
  select max(cast(match_date as date)) as latest_date
  from ${base}
),
filtered as (
  select
    s.player_steam_id,
    s.player_name,
    s.player_hltv_id,
    cast(s.match_date as date) as match_date,
    s.match_id,
    s.map_partition,
    s.rounds_played,
    s.kills,
    s.deaths,
    s.damage_dealt,
    s.kast_rounds,
    s.opening_kills,
    s.opening_duel_attempts,
    s.rounds_2k + s.rounds_3k + s.rounds_4k + s.rounds_5k as multikill_rounds
  from ${base} s
  cross join anchor a
  where s.event_name in ${inputs.event_filter.value}
    and s.map_name   in ${inputs.map_filter.value}
),
windowed_rows as (
  select
    f.*,
    a.latest_date,
    cast(a.latest_date as date) - cast(f.match_date as date) as days_ago,
    case
      when cast(a.latest_date as date) - cast(f.match_date as date) <= 7
        then 'recent'
      when cast(a.latest_date as date) - cast(f.match_date as date)
           between 8 and ${inputs.baseline_window.value}
        then 'baseline'
      else 'outside'
    end as window_label
  from filtered f
  cross join anchor a
)
select
  player_steam_id,
  max(player_name)      as player_name,
  max(player_hltv_id)   as player_hltv_id,
  window_label,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played,
  sum(rounds_played)    as rounds_played,
  -- KPR numerator / denominator kept separate for sum-then-divide
  sum(kills)            as kills,
  sum(deaths)           as deaths,
  sum(damage_dealt)     as damage_dealt,
  sum(kast_rounds)      as kast_rounds,
  sum(opening_kills)    as opening_kills,
  sum(opening_duel_attempts) as opening_duel_attempts,
  sum(multikill_rounds) as multikill_rounds
from windowed_rows
where window_label in ('recent', 'baseline')
group by player_steam_id, window_label
```

```sql player_deltas
-- Self-join recent vs baseline, compute per-round rates, then delta = recent - baseline.
-- Gate: min maps in BOTH windows (from the dropdown).
with recent as (
  select
    player_steam_id,
    player_name,
    player_hltv_id,
    maps_played,
    rounds_played,
    kills,
    deaths,
    damage_dealt,
    kast_rounds,
    opening_kills,
    opening_duel_attempts,
    multikill_rounds
  from ${windowed}
  where window_label = 'recent'
),
baseline as (
  select
    player_steam_id,
    maps_played,
    rounds_played,
    kills,
    deaths,
    damage_dealt,
    kast_rounds,
    opening_kills,
    opening_duel_attempts,
    multikill_rounds
  from ${windowed}
  where window_label = 'baseline'
)
select
  r.player_steam_id,
  r.player_name,
  r.player_hltv_id,
  r.maps_played        as recent_maps,
  b.maps_played        as baseline_maps,
  r.rounds_played      as recent_rounds,
  b.rounds_played      as baseline_rounds,

  -- Recent rates
  r.kills        * 1.0 / nullif(r.rounds_played, 0) as recent_kpr,
  r.damage_dealt * 1.0 / nullif(r.rounds_played, 0) as recent_adr,
  r.kast_rounds  * 1.0 / nullif(r.rounds_played, 0) as recent_kast,
  r.opening_kills * 1.0 / nullif(r.opening_duel_attempts, 0) as recent_open_rate,
  r.multikill_rounds * 1.0 / nullif(r.rounds_played, 0) as recent_mk_rate,
  (r.kills * 1.0 / nullif(r.deaths, 0))             as recent_kd,

  -- Baseline rates
  b.kills        * 1.0 / nullif(b.rounds_played, 0) as baseline_kpr,
  b.damage_dealt * 1.0 / nullif(b.rounds_played, 0) as baseline_adr,
  b.kast_rounds  * 1.0 / nullif(b.rounds_played, 0) as baseline_kast,
  b.opening_kills * 1.0 / nullif(b.opening_duel_attempts, 0) as baseline_open_rate,
  b.multikill_rounds * 1.0 / nullif(b.rounds_played, 0) as baseline_mk_rate,
  (b.kills * 1.0 / nullif(b.deaths, 0))             as baseline_kd,

  -- Deltas (recent minus baseline)
  (r.kills * 1.0 / nullif(r.rounds_played, 0))
    - (b.kills * 1.0 / nullif(b.rounds_played, 0))    as delta_kpr,
  (r.damage_dealt * 1.0 / nullif(r.rounds_played, 0))
    - (b.damage_dealt * 1.0 / nullif(b.rounds_played, 0)) as delta_adr,
  (r.kast_rounds * 1.0 / nullif(r.rounds_played, 0))
    - (b.kast_rounds * 1.0 / nullif(b.rounds_played, 0)) as delta_kast,
  (r.opening_kills * 1.0 / nullif(r.opening_duel_attempts, 0))
    - (b.opening_kills * 1.0 / nullif(b.opening_duel_attempts, 0)) as delta_open_rate,
  (r.multikill_rounds * 1.0 / nullif(r.rounds_played, 0))
    - (b.multikill_rounds * 1.0 / nullif(b.rounds_played, 0)) as delta_mk_rate,
  (r.kills * 1.0 / nullif(r.deaths, 0))
    - (b.kills * 1.0 / nullif(b.deaths, 0))           as delta_kd

from recent r
join baseline b on b.player_steam_id = r.player_steam_id
where r.maps_played >= ${inputs.min_maps_filter.value}
  and b.maps_played >= ${inputs.min_maps_filter.value}
```

```sql risers_kpr
select
  player_name,
  player_hltv_id,
  recent_maps,
  baseline_maps,
  baseline_kpr,
  recent_kpr,
  delta_kpr
from ${player_deltas}
where delta_kpr > 0
order by delta_kpr desc
limit 15
```

```sql fallers_kpr
select
  player_name,
  player_hltv_id,
  recent_maps,
  baseline_maps,
  baseline_kpr,
  recent_kpr,
  delta_kpr
from ${player_deltas}
where delta_kpr < 0
order by delta_kpr asc
limit 15
```

```sql risers_adr
select player_name, delta_adr
from ${player_deltas}
order by delta_adr desc
limit 10
```

```sql fallers_adr
select player_name, delta_adr
from ${player_deltas}
order by delta_adr asc
limit 10
```

```sql diverging_kpr
-- Top 10 risers + top 10 fallers by KPR delta, tagged for diverging bar
with ranked as (
  select
    player_name,
    delta_kpr,
    row_number() over (order by delta_kpr desc) as rise_rank,
    row_number() over (order by delta_kpr asc)  as fall_rank
  from ${player_deltas}
)
select
  player_name,
  delta_kpr,
  case when delta_kpr >= 0 then 'Riser' else 'Faller' end as direction
from ranked
where rise_rank <= 10 or fall_rank <= 10
order by delta_kpr desc
```

```sql diverging_adr
with ranked as (
  select
    player_name,
    delta_adr,
    row_number() over (order by delta_adr desc) as rise_rank,
    row_number() over (order by delta_adr asc)  as fall_rank
  from ${player_deltas}
)
select
  player_name,
  delta_adr,
  case when delta_adr >= 0 then 'Riser' else 'Faller' end as direction
from ranked
where rise_rank <= 10 or fall_rank <= 10
order by delta_adr desc
```

```sql scatter_kpr_adr
-- Scatter: baseline KPR (x) vs recent KPR (y) — above diagonal = riser
select
  player_name,
  baseline_kpr,
  recent_kpr,
  delta_kpr,
  recent_maps + baseline_maps as total_maps
from ${player_deltas}
order by total_maps desc
```

```sql scatter_kast_open
select
  player_name,
  baseline_kast,
  recent_kast,
  delta_kast,
  baseline_open_rate,
  recent_open_rate,
  delta_open_rate,
  recent_maps + baseline_maps as total_maps
from ${player_deltas}
order by total_maps desc
```

```sql leaderboard
select
  player_name,
  player_hltv_id,
  recent_maps,
  baseline_maps,
  recent_rounds,
  baseline_rounds,
  recent_kpr,
  baseline_kpr,
  delta_kpr,
  recent_adr,
  baseline_adr,
  delta_adr,
  recent_kast,
  baseline_kast,
  delta_kast,
  recent_open_rate,
  baseline_open_rate,
  delta_open_rate,
  recent_mk_rate,
  baseline_mk_rate,
  delta_mk_rate,
  recent_kd,
  baseline_kd,
  delta_kd
from ${player_deltas}
order by delta_kpr desc
```

```sql summary_kpis
select
  count(*) as qualifying_players,
  count(case when delta_kpr > 0 then 1 end) as kpr_risers,
  count(case when delta_kpr < 0 then 1 end) as kpr_fallers,
  avg(delta_kpr)  as avg_delta_kpr,
  avg(delta_adr)  as avg_delta_adr,
  avg(delta_kast) as avg_delta_kast
from ${player_deltas}
```

# Risers & Fallers

Compares each player's last 7 days against a trailing baseline window. Use the dropdowns above to adjust the baseline length and minimum maps threshold.

<Grid cols=3>
  <BigValue data={summary_kpis} value=qualifying_players title="Qualifying Players" fmt=num0 />
  <BigValue data={summary_kpis} value=kpr_risers title="KPR Risers" fmt=num0 />
  <BigValue data={summary_kpis} value=kpr_fallers title="KPR Fallers" fmt=num0 />
</Grid>

## KPR Delta — Top Risers

<DataTable data={risers_kpr} sort="delta_kpr desc">
  <Column id=player_name title="Player" />
  <Column id=recent_maps title="Recent Maps" fmt=num0 />
  <Column id=baseline_maps title="Baseline Maps" fmt=num0 />
  <Column id=baseline_kpr title="Baseline KPR" fmt=num2 />
  <Column id=recent_kpr title="Recent KPR" fmt=num2 />
  <Column id=delta_kpr title="Δ KPR" fmt=num2 />
</DataTable>

## KPR Delta — Top Fallers

<DataTable data={fallers_kpr} sort="delta_kpr asc">
  <Column id=player_name title="Player" />
  <Column id=recent_maps title="Recent Maps" fmt=num0 />
  <Column id=baseline_maps title="Baseline Maps" fmt=num0 />
  <Column id=baseline_kpr title="Baseline KPR" fmt=num2 />
  <Column id=recent_kpr title="Recent KPR" fmt=num2 />
  <Column id=delta_kpr title="Δ KPR" fmt=num2 />
</DataTable>

## Risers & Fallers — KPR (Diverging)

<BarChart
  data={diverging_kpr}
  x=player_name
  y=delta_kpr
  series=direction
  title="KPR Delta vs Baseline (top 10 each direction)"
  yFmt=num2
  swapXY=true
/>

## Risers & Fallers — ADR (Diverging)

<BarChart
  data={diverging_adr}
  x=player_name
  y=delta_adr
  series=direction
  title="ADR Delta vs Baseline (top 10 each direction)"
  yFmt=num1
  swapXY=true
/>

## KPR: Baseline vs Recent (Scatter)

Points above the diagonal improved; below degraded. Bubble size reflects combined maps played.

<ScatterPlot
  data={scatter_kpr_adr}
  x=baseline_kpr
  y=recent_kpr
  series=player_name
  size=total_maps
  xFmt=num2
  yFmt=num2
  title="KPR — Baseline (x) vs Recent (y)"
/>

## KAST vs Opening Rate: Scatter

<ScatterPlot
  data={scatter_kast_open}
  x=delta_kast
  y=delta_open_rate
  series=player_name
  size=total_maps
  xFmt=pct1
  yFmt=pct1
  title="KAST delta (x) vs Opening-kill rate delta (y)"
/>

## Full Leaderboard — All Deltas

<DataTable data={leaderboard} search sort="delta_kpr desc">
  <Column id=player_name title="Player" />
  <Column id=recent_maps title="Rec Maps" fmt=num0 />
  <Column id=baseline_maps title="Base Maps" fmt=num0 />
  <Column id=recent_kpr title="KPR (rec)" fmt=num2 />
  <Column id=delta_kpr title="Δ KPR" fmt=num2 />
  <Column id=recent_adr title="ADR (rec)" fmt=num1 />
  <Column id=delta_adr title="Δ ADR" fmt=num1 />
  <Column id=recent_kast title="KAST (rec)" fmt=pct1 />
  <Column id=delta_kast title="Δ KAST" fmt=pct1 />
  <Column id=recent_open_rate title="Open% (rec)" fmt=pct1 />
  <Column id=delta_open_rate title="Δ Open%" fmt=pct1 />
  <Column id=recent_mk_rate title="MK% (rec)" fmt=pct1 />
  <Column id=delta_mk_rate title="Δ MK%" fmt=pct1 />
  <Column id=recent_kd title="K/D (rec)" fmt=num2 />
  <Column id=delta_kd title="Δ K/D" fmt=num2 />
</DataTable>
