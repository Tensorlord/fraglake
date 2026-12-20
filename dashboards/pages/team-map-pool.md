---
title: Team Side & Map Pool
---

```sql team_base
select *
from duckdb_main.team_match_summary
```

```sql team_options
select distinct
  team_hltv_id,
  team_name
from ${team_base}
where team_hltv_id > 0
  and team_name is not null
order by team_name
```

<DateRange
  name=date_filter
  title="Date Range"
  data={team_base}
  dates=match_date
/>

<Dropdown
  name=team_filter
  title="Team"
  data={team_options}
  value=team_hltv_id
  label=team_name
/>

```sql filtered_team
select *
from ${team_base}
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql pool_kpi
select
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played,
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0) as overall_round_win_rate,
  sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0) as overall_ct_win_rate,
  sum(case when team_side = 'T'  then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T'  then rounds_played else 0 end), 0) as overall_t_win_rate
from ${filtered_team}
```

```sql map_wins
-- Map W/L must be reconstructed on team_id (not team_hltv_id) to avoid
-- per-map identity flicker that creates phantom teams (see plan §4.6 / B2).
-- A map is won when this team's total rounds_won for the map exceeds the opponent's.
-- We compute per-map total rounds for each team_id, then compare the two sides.
with map_totals as (
  select
    match_id,
    map_partition,
    team_id,
    max(team_hltv_id)   as team_hltv_id,
    max(map_name)       as map_name,
    max(match_date)     as match_date,
    sum(rounds_won)     as map_rounds_won,
    sum(rounds_played)  as map_rounds_played
  from ${filtered_team}
  where map_name is not null
  group by match_id, map_partition, team_id
),
map_pairs as (
  select
    a.match_id,
    a.map_partition,
    a.team_id          as focal_team_id,
    a.team_hltv_id     as focal_hltv_id,
    a.map_name,
    a.match_date,
    a.map_rounds_won   as focal_won,
    b.map_rounds_won   as opp_won
  from map_totals a
  join map_totals b
    on  a.match_id      = b.match_id
    and a.map_partition = b.map_partition
    and a.team_id      <> b.team_id
  where a.team_hltv_id = ${inputs.team_filter.value}
)
select
  map_name,
  count(*)                                                 as maps_played,
  sum(case when focal_won > opp_won then 1 else 0 end)    as map_wins,
  sum(case when focal_won < opp_won then 1 else 0 end)    as map_losses,
  sum(case when focal_won = opp_won then 1 else 0 end)    as map_draws,
  sum(focal_won) * 1.0
    / nullif(sum(focal_won + opp_won), 0)                 as round_win_rate
from map_pairs
group by map_name
having count(*) >= 3
order by round_win_rate desc
```

```sql map_pool
-- Per-map side-split rates, gated to maps with >= 3 appearances.
select
  map_name,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played,
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0) as round_win_rate,
  sum(case when team_side = 'CT' then rounds_won    else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0) as ct_win_rate,
  sum(case when team_side = 'T'  then rounds_won    else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T'  then rounds_played else 0 end), 0) as t_win_rate,
  sum(case when team_side = 'CT' then rounds_played else 0 end) as ct_rounds,
  sum(case when team_side = 'T'  then rounds_played else 0 end) as t_rounds
from ${filtered_team}
where map_name is not null
group by map_name
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 3
order by round_win_rate desc
```

```sql side_balance_chart
-- Reshape map pool into CT/T rows for a grouped bar chart.
select map_name, 'CT' as side, ct_win_rate as win_rate
from ${map_pool}
union all
select map_name, 'T'  as side, t_win_rate  as win_rate
from ${map_pool}
order by map_name, side
```

```sql map_pool_full_table
-- Full map pool table joining win counts with side rates.
select
  mp.map_name,
  mp.maps_played,
  coalesce(mw.map_wins,   0) as map_wins,
  coalesce(mw.map_losses, 0) as map_losses,
  mp.round_win_rate,
  mp.ct_win_rate,
  mp.t_win_rate,
  mp.ct_win_rate - mp.t_win_rate as ct_t_delta
from ${map_pool} mp
left join ${map_wins} mw
  on mp.map_name = mw.map_name
order by mp.round_win_rate desc
```

# Team Side & Map Pool

<Grid cols=4>
  <BigValue data={pool_kpi} value=maps_played          title="Maps Played"       fmt=num0  />
  <BigValue data={pool_kpi} value=overall_round_win_rate title="Overall Round Win %" fmt=pct1 />
  <BigValue data={pool_kpi} value=overall_ct_win_rate  title="Overall CT Win %"  fmt=pct1 />
  <BigValue data={pool_kpi} value=overall_t_win_rate   title="Overall T Win %"   fmt=pct1 />
</Grid>

## Map Pool Ranking (Round Win %, min 3 maps)

<BarChart
  data={map_pool}
  x=map_name
  y=round_win_rate
  title="Round Win % by Map"
  yFmt=pct1
  yMin=0
  yMax=1
  sort=y
/>

## CT vs T Side Balance per Map

<BarChart
  data={side_balance_chart}
  x=map_name
  y=win_rate
  series=side
  title="CT vs T Win % by Map"
  yFmt=pct1
  yMin=0
  yMax=1
  sort=x
/>

## Map Pool Table

<DataTable data={map_pool_full_table} sort="round_win_rate desc">
  <Column id=map_name        title="Map"            />
  <Column id=maps_played     title="Maps Played"    fmt=num0 />
  <Column id=map_wins        title="Map W"          fmt=num0 />
  <Column id=map_losses      title="Map L"          fmt=num0 />
  <Column id=round_win_rate  title="Round Win %"    fmt=pct1 contentType=colorscale scaleColor=green />
  <Column id=ct_win_rate     title="CT Win %"       fmt=pct1 contentType=colorscale scaleColor=blue />
  <Column id=t_win_rate      title="T Win %"        fmt=pct1 contentType=colorscale scaleColor=red />
  <Column id=ct_t_delta      title="CT−T Delta"     fmt=pct1 />
</DataTable>
