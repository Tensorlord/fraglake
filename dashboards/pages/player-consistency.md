---
title: Player Consistency & Floor/Ceiling
---

```sql player_base
select *
from duckdb_main.player_match_summary
```

```sql event_options
select distinct event_name
from ${player_base}
where event_name is not null
order by event_name
```

```sql map_options
select distinct map_name
from ${player_base}
where map_name is not null
order by map_name
```

<DateRange
  name=date_filter
  title="Date Range"
  data={player_base}
  dates=match_date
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

```sql filtered_base
select *
from ${player_base}
where player_steam_id is not null
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
```

```sql consistency_stats
select
  player_steam_id,
  max(player_name)                                                           as player_name,
  max(player_hltv_id)                                                        as player_hltv_id,
  max(team_name)                                                             as team_name,
  count(*)                                                                   as maps_played,

  /* ADR distribution across maps */
  avg(adr)                                                                   as avg_adr,
  stddev_samp(adr)                                                           as stddev_adr,
  stddev_samp(adr) / nullif(avg(adr), 0)                                    as cv_adr,
  min(adr)                                                                   as min_adr,
  max(adr)                                                                   as max_adr,
  approx_quantile(adr, 0.10)                                                 as p10_adr,
  approx_quantile(adr, 0.25)                                                 as p25_adr,
  approx_quantile(adr, 0.50)                                                 as median_adr,
  approx_quantile(adr, 0.75)                                                 as p75_adr,
  approx_quantile(adr, 0.90)                                                 as p90_adr,

  /* KAST distribution across maps */
  avg(kast_rate)                                                             as avg_kast,
  stddev_samp(kast_rate)                                                     as stddev_kast,
  stddev_samp(kast_rate) / nullif(avg(kast_rate), 0)                        as cv_kast,
  approx_quantile(kast_rate, 0.10)                                           as p10_kast,
  approx_quantile(kast_rate, 0.50)                                           as median_kast,
  approx_quantile(kast_rate, 0.90)                                           as p90_kast,

  /* KDR distribution across maps */
  avg(kdr_ratio)                                                             as avg_kdr,
  stddev_samp(kdr_ratio)                                                     as stddev_kdr,
  stddev_samp(kdr_ratio) / nullif(avg(kdr_ratio), 0)                        as cv_kdr,
  approx_quantile(kdr_ratio, 0.10)                                           as p10_kdr,
  approx_quantile(kdr_ratio, 0.50)                                           as median_kdr,
  approx_quantile(kdr_ratio, 0.90)                                           as p90_kdr,

  /* raw totals for weighted aggregate context */
  sum(kills)                                                                 as total_kills,
  sum(deaths)                                                                as total_deaths,
  sum(rounds_played)                                                         as total_rounds,
  sum(damage_dealt)                                                          as total_damage

from ${filtered_base}
group by player_steam_id
having count(*) >= 10
order by cv_adr asc
```

```sql kpi_summary
select
  count(*)                          as qualifying_players,
  avg(avg_adr)                      as league_avg_adr,
  avg(cv_adr)                       as league_avg_cv_adr,
  avg(avg_kast)                     as league_avg_kast
from ${consistency_stats}
```

```sql consistency_leaderboard
select
  player_name,
  team_name,
  maps_played,
  avg_adr,
  stddev_adr,
  cv_adr,
  median_adr,
  p10_adr                           as floor_adr,
  p90_adr                           as ceiling_adr,
  avg_kast,
  cv_kast,
  avg_kdr,
  cv_kdr
from ${consistency_stats}
order by cv_adr asc
```

```sql ceiling_leaderboard
select
  player_name,
  team_name,
  maps_played,
  avg_adr,
  p90_adr                           as ceiling_adr,
  p10_adr                           as floor_adr,
  p90_adr - p10_adr                 as adr_range,
  cv_adr,
  p90_kast                          as ceiling_kast,
  p90_kdr                           as ceiling_kdr
from ${consistency_stats}
order by ceiling_adr desc
```

```sql floor_vs_ceiling
select
  player_name,
  team_name,
  maps_played,
  p10_adr                           as floor_adr,
  median_adr,
  p90_adr                           as ceiling_adr,
  p90_adr - p10_adr                 as adr_range,
  cv_adr,
  stddev_adr,
  p10_kast                          as floor_kast,
  median_kast,
  p90_kast                          as ceiling_kast,
  p10_kdr                           as floor_kdr,
  median_kdr,
  p90_kdr                           as ceiling_kdr
from ${consistency_stats}
order by floor_adr desc
```

```sql adr_distribution_histogram
select
  player_name,
  team_name,
  maps_played,
  avg_adr,
  p10_adr,
  p25_adr,
  median_adr,
  p75_adr,
  p90_adr,
  min_adr,
  max_adr,
  stddev_adr,
  cv_adr
from ${consistency_stats}
order by median_adr desc
limit 30
```

# Player Consistency & Floor/Ceiling

<Grid cols=4>
  <BigValue data={kpi_summary} value=qualifying_players title="Qualifying Players (≥10 Maps)" fmt=num0 />
  <BigValue data={kpi_summary} value=league_avg_adr title="Avg ADR (League)" fmt=num1 />
  <BigValue data={kpi_summary} value=league_avg_cv_adr title="Avg ADR CV (League)" fmt=pct2 />
  <BigValue data={kpi_summary} value=league_avg_kast title="Avg KAST (League)" fmt=pct1 />
</Grid>

## Consistency Leaderboard — Most Reliable Players

> Sorted by ADR Coefficient of Variation (CV = stddev / mean) — lower = more consistent.

<DataTable data={consistency_leaderboard} search sort="cv_adr asc">
  <Column id=player_name title="Player" />
  <Column id=team_name title="Team" />
  <Column id=maps_played title="Maps" fmt=num0 />
  <Column id=avg_adr title="Avg ADR" fmt=num1 />
  <Column id=stddev_adr title="ADR StdDev" fmt=num1 />
  <Column id=cv_adr title="ADR CV" fmt=pct2 />
  <Column id=floor_adr title="ADR Floor (p10)" fmt=num1 />
  <Column id=median_adr title="ADR Median" fmt=num1 />
  <Column id=ceiling_adr title="ADR Ceiling (p90)" fmt=num1 />
  <Column id=avg_kast title="Avg KAST" fmt=pct1 />
  <Column id=cv_kast title="KAST CV" fmt=pct2 />
  <Column id=avg_kdr title="Avg KDR" fmt=num2 />
  <Column id=cv_kdr title="KDR CV" fmt=pct2 />
</DataTable>

## Ceiling Leaderboard — Highest Peak Performance

> Sorted by ADR p90 (ceiling) — boom-or-bust players surface here despite high variance.

<DataTable data={ceiling_leaderboard} search sort="ceiling_adr desc">
  <Column id=player_name title="Player" />
  <Column id=team_name title="Team" />
  <Column id=maps_played title="Maps" fmt=num0 />
  <Column id=ceiling_adr title="ADR Ceiling (p90)" fmt=num1 />
  <Column id=avg_adr title="Avg ADR" fmt=num1 />
  <Column id=floor_adr title="ADR Floor (p10)" fmt=num1 />
  <Column id=adr_range title="ADR Range (p90−p10)" fmt=num1 />
  <Column id=cv_adr title="ADR CV" fmt=pct2 />
  <Column id=ceiling_kast title="KAST Ceiling (p90)" fmt=pct1 />
  <Column id=ceiling_kdr title="KDR Ceiling (p90)" fmt=num2 />
</DataTable>

## Floor vs Ceiling — Full Distribution Table

> Floor = p10, Ceiling = p90. Players with narrow range are reliable; wide range = volatile.

<DataTable data={floor_vs_ceiling} search sort="floor_adr desc">
  <Column id=player_name title="Player" />
  <Column id=team_name title="Team" />
  <Column id=maps_played title="Maps" fmt=num0 />
  <Column id=floor_adr title="ADR Floor (p10)" fmt=num1 />
  <Column id=median_adr title="ADR Median" fmt=num1 />
  <Column id=ceiling_adr title="ADR Ceiling (p90)" fmt=num1 />
  <Column id=adr_range title="ADR Range" fmt=num1 />
  <Column id=cv_adr title="ADR CV" fmt=pct2 />
  <Column id=stddev_adr title="ADR StdDev" fmt=num1 />
  <Column id=floor_kast title="KAST Floor (p10)" fmt=pct1 />
  <Column id=median_kast title="KAST Median" fmt=pct1 />
  <Column id=ceiling_kast title="KAST Ceiling (p90)" fmt=pct1 />
  <Column id=floor_kdr title="KDR Floor (p10)" fmt=num2 />
  <Column id=median_kdr title="KDR Median" fmt=num2 />
  <Column id=ceiling_kdr title="KDR Ceiling (p90)" fmt=num2 />
</DataTable>

## ADR Percentile Bands — Top 30 Players by Median ADR

> Box plot proxy: p10 / p25 / median / p75 / p90 per player, sorted by median ADR.

<DataTable data={adr_distribution_histogram} sort="median_adr desc">
  <Column id=player_name title="Player" />
  <Column id=team_name title="Team" />
  <Column id=maps_played title="Maps" fmt=num0 />
  <Column id=min_adr title="Min" fmt=num1 />
  <Column id=p10_adr title="p10" fmt=num1 />
  <Column id=p25_adr title="p25" fmt=num1 />
  <Column id=median_adr title="Median" fmt=num1 />
  <Column id=p75_adr title="p75" fmt=num1 />
  <Column id=p90_adr title="p90" fmt=num1 />
  <Column id=max_adr title="Max" fmt=num1 />
  <Column id=stddev_adr title="StdDev" fmt=num1 />
  <Column id=cv_adr title="CV" fmt=pct2 />
</DataTable>
