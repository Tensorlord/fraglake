---
title: Clutch & Late-Round
---

```sql clutch_base
select *
from duckdb_main.clutch_events
```

```sql event_options
select distinct event_name
from ${clutch_base}
where event_name is not null
order by event_name
```

```sql map_options
select distinct map_name
from ${clutch_base}
where map_name is not null
order by map_name
```

```sql side_options
select distinct clutch_team_side
from ${clutch_base}
where clutch_team_side is not null
order by clutch_team_side
```

<DateRange
  name=date_filter
  title="Date Range"
  data={clutch_base}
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

<Dropdown
  name=side_filter
  title="Clutch Side"
  data={side_options}
  value=clutch_team_side
  label=clutch_team_side
  multiple=true
  selectAllByDefault=true
/>

```sql filtered_clutches
select *
from ${clutch_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and clutch_team_side in ${inputs.side_filter.value}
```

```sql kpi_summary
select
  count(*) as total_clutches,
  sum(clutch_win) * 1.0 / nullif(count(*), 0) as overall_win_pct
from ${filtered_clutches}
```

```sql by_situation
select
  opponents_alive,
  '1v' || cast(opponents_alive as varchar) as clutch_state,
  count(*) as attempts,
  sum(clutch_win) as wins,
  sum(clutch_win) * 1.0 / nullif(count(*), 0) as win_pct,
  count(*) * 1.0 / nullif(sum(count(*)) over (), 0) as opportunity_share
from ${filtered_clutches}
where opponents_alive is not null
group by opponents_alive
having count(*) >= 1
order by opponents_alive
```

```sql by_side
select
  clutch_team_side as side,
  count(*) as attempts,
  sum(clutch_win) as wins,
  sum(clutch_win) * 1.0 / nullif(count(*), 0) as win_pct
from ${filtered_clutches}
where clutch_team_side is not null
group by clutch_team_side
order by clutch_team_side
```

```sql by_clutch_state_label
select
  clutch_state_label,
  count(*) as attempts,
  sum(clutch_win) as wins,
  sum(clutch_win) * 1.0 / nullif(count(*), 0) as win_pct,
  count(*) * 1.0 / nullif(sum(count(*)) over (), 0) as opportunity_share
from ${filtered_clutches}
where clutch_state_label is not null
group by clutch_state_label
having count(*) >= 1
order by attempts desc
```

```sql by_map
select
  map_name,
  count(*) as attempts,
  sum(clutch_win) as wins,
  sum(clutch_win) * 1.0 / nullif(count(*), 0) as win_pct
from ${filtered_clutches}
where map_name is not null
group by map_name
having count(*) >= 5
order by attempts desc
```

```sql player_leaderboard
select
  player_steam_id,
  coalesce(player_name, cast(player_steam_id as varchar)) as player_display,
  team_name,
  count(*) as attempts,
  sum(clutch_win) as wins,
  sum(clutch_win) * 1.0 / nullif(count(*), 0) as win_pct
from ${filtered_clutches}
where clutcher_player_resolved = 1
group by player_steam_id, coalesce(player_name, cast(player_steam_id as varchar)), team_name
having count(*) >= 5
order by win_pct desc
```

```sql player_leaderboard_volume
select
  player_steam_id,
  coalesce(player_name, cast(player_steam_id as varchar)) as player_display,
  team_name,
  count(*) as attempts,
  sum(clutch_win) as wins,
  sum(clutch_win) * 1.0 / nullif(count(*), 0) as win_pct
from ${filtered_clutches}
where clutcher_player_resolved = 1
group by player_steam_id, coalesce(player_name, cast(player_steam_id as varchar)), team_name
having count(*) >= 5
order by attempts desc
```

# Clutch & Late-Round

<Grid cols=2>
  <BigValue data={kpi_summary} value=total_clutches title="Total Clutches" fmt=num0 />
  <BigValue data={kpi_summary} value=overall_win_pct title="Overall Clutch Win %" fmt=pct1 />
</Grid>

## Win % by Situation Size

<Grid cols=2>

<BarChart
  data={by_situation}
  x=clutch_state
  y=win_pct
  title="Clutch Win % by Situation (1vN)"
  yFmt=pct1
  yMin=0
  yMax=1
/>

<BarChart
  data={by_situation}
  x=clutch_state
  y=attempts
  title="Clutch Attempts by Situation"
  yFmt=num0
/>

</Grid>

<DataTable data={by_situation} sort="opponents_alive">
  <Column id=clutch_state title="Situation" />
  <Column id=attempts title="Attempts" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
  <Column id=opportunity_share title="Share" fmt=pct1 />
</DataTable>

## Win % by Side

<Grid cols=2>

<BarChart
  data={by_side}
  x=side
  y=win_pct
  title="Clutch Win % by Side"
  yFmt=pct1
  yMin=0
  yMax=1
/>

<DataTable data={by_side} sort="side">
  <Column id=side title="Side" />
  <Column id=attempts title="Attempts" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
</DataTable>

</Grid>

## Breakdown by Clutch State Label

<DataTable data={by_clutch_state_label} sort="attempts desc">
  <Column id=clutch_state_label title="Clutch State" />
  <Column id=attempts title="Attempts" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
  <Column id=opportunity_share title="Share" fmt=pct1 />
</DataTable>

## Win % by Map

<BarChart
  data={by_map}
  x=map_name
  y=win_pct
  title="Clutch Win % by Map (min 5 attempts)"
  yFmt=pct1
  yMin=0
  yMax=1
/>

<DataTable data={by_map} sort="attempts desc">
  <Column id=map_name title="Map" />
  <Column id=attempts title="Attempts" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
</DataTable>

## Player Leaderboard — Best Win % (min 5 clutches, resolved identity only)

<DataTable data={player_leaderboard} sort="win_pct desc">
  <Column id=player_display title="Player" />
  <Column id=team_name title="Team" />
  <Column id=attempts title="Attempts" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
</DataTable>

## Player Leaderboard — Most Clutches (min 5 clutches, resolved identity only)

<DataTable data={player_leaderboard_volume} sort="attempts desc">
  <Column id=player_display title="Player" />
  <Column id=team_name title="Team" />
  <Column id=attempts title="Attempts" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
</DataTable>
