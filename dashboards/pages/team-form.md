---
title: Team Form & Trajectory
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

```sql kpi_summary
select
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0) as round_win_rate,
  sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0) as ct_win_rate,
  sum(case when team_side = 'T' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T' then rounds_played else 0 end), 0) as t_win_rate,
  sum(rounds_won_after_opening_kill) * 1.0
    / nullif(sum(opening_kills), 0) as opening_kill_conversion,
  sum(full_round_wins) * 1.0 / nullif(sum(full_rounds), 0) as full_buy_win_rate,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played
from ${filtered_team}
```

```sql winrate_over_time
select
  cast(date_trunc('week', cast(match_date as date)) as date) as week_start,
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0) as round_win_rate,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_in_week
from ${filtered_team}
group by date_trunc('week', cast(match_date as date))
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 1
order by week_start
```

```sql ct_vs_t_over_time
select
  cast(date_trunc('week', cast(match_date as date)) as date) as week_start,
  sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0) as ct_win_rate,
  sum(case when team_side = 'T' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T' then rounds_played else 0 end), 0) as t_win_rate
from ${filtered_team}
group by date_trunc('week', cast(match_date as date))
order by week_start
```

```sql economy_over_time
select
  cast(date_trunc('week', cast(match_date as date)) as date) as week_start,
  sum(eco_round_wins) * 1.0 / nullif(sum(eco_rounds), 0) as eco_win_rate,
  sum(force_round_wins) * 1.0 / nullif(sum(force_rounds), 0) as force_win_rate,
  sum(full_round_wins) * 1.0 / nullif(sum(full_rounds), 0) as full_win_rate
from ${filtered_team}
group by date_trunc('week', cast(match_date as date))
order by week_start
```

```sql map_summary
select
  map_name,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played,
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0) as round_win_rate,
  sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0) as ct_win_rate,
  sum(case when team_side = 'T' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T' then rounds_played else 0 end), 0) as t_win_rate
from ${filtered_team}
where map_name is not null
group by map_name
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 1
order by maps_played desc
```

# Team Form & Trajectory

<Grid cols=3>
  <BigValue data={kpi_summary} value=round_win_rate title="Round Win %" fmt=pct1 />
  <BigValue data={kpi_summary} value=ct_win_rate title="CT Win %" fmt=pct1 />
  <BigValue data={kpi_summary} value=t_win_rate title="T Win %" fmt=pct1 />
</Grid>

<Grid cols=3>
  <BigValue data={kpi_summary} value=opening_kill_conversion title="Opening Kill → Win %" fmt=pct1 />
  <BigValue data={kpi_summary} value=full_buy_win_rate title="Full Buy Win %" fmt=pct1 />
  <BigValue data={kpi_summary} value=maps_played title="Maps Played" fmt=num0 />
</Grid>

## Round Win % Over Time

<LineChart
  data={winrate_over_time}
  x=week_start
  y=round_win_rate
  title="Weekly Round Win Rate"
  yFmt=pct1
  yMin=0
  yMax=1
/>

## CT vs T Win Rate Over Time

<LineChart
  data={ct_vs_t_over_time}
  x=week_start
  y={["ct_win_rate", "t_win_rate"]}
  title="CT vs T Win Rate (Weekly)"
  yFmt=pct1
  yMin=0
  yMax=1
/>

## Economy Win Rates Over Time

<LineChart
  data={economy_over_time}
  x=week_start
  y={["eco_win_rate", "force_win_rate", "full_win_rate"]}
  title="Eco / Force / Full Buy Win Rate (Weekly)"
  yFmt=pct1
  yMin=0
  yMax=1
/>

## Map Breakdown

<DataTable data={map_summary} sort="maps_played desc">
  <Column id=map_name title="Map" />
  <Column id=maps_played title="Maps Played" fmt=num0 />
  <Column id=round_win_rate title="Round Win %" fmt=pct1 />
  <Column id=ct_win_rate title="CT Win %" fmt=pct1 />
  <Column id=t_win_rate title="T Win %" fmt=pct1 />
</DataTable>
