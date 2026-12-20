---
title: Combat Round Dashboard
---

```sql combat_base
select *
from duckdb_main.team_round_combat
```

```sql pistol_base
select *
from duckdb_main.pistol_followup
```

```sql event_options
select distinct event_name
from ${combat_base}
where event_name is not null
order by event_name
```

```sql map_options
select distinct map_name
from ${combat_base}
where map_name is not null
order by map_name
```

```sql team_options
select distinct
  team_hltv_id,
  team_name
from ${combat_base}
where team_hltv_id > 0
  and team_name is not null
order by team_name
```

```sql side_options
select distinct team_side
from ${combat_base}
where team_side is not null
order by team_side
```

```sql half_options
select distinct
  half_number,
  half_label
from ${combat_base}
where half_number is not null
order by half_number
```

```sql buy_type_options
select distinct buy_type
from ${combat_base}
where buy_type is not null
order by buy_type
```

<DateRange
  name=date_filter
  title="Date Range"
  data={combat_base}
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
  name=team_filter
  title="Team"
  data={team_options}
  value=team_hltv_id
  label=team_name
  multiple=true
  selectAllByDefault=true
/>

<Dropdown
  name=side_filter
  title="Side"
  data={side_options}
  value=team_side
  label=team_side
  multiple=true
  selectAllByDefault=true
/>

<Dropdown
  name=half_filter
  title="Half"
  data={half_options}
  value=half_number
  label=half_label
  multiple=true
  selectAllByDefault=true
/>

<Dropdown
  name=buy_filter
  title="Buy Type"
  data={buy_type_options}
  value=buy_type
  label=buy_type
  multiple=true
  selectAllByDefault=true
/>

```sql filtered_combat
select *
from ${combat_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and team_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql filtered_pistol
select *
from ${pistol_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
```

```sql combat_summary
select
  count(*) as team_rounds,
  count(distinct match_id || '-' || map_partition) as maps_played,
  count(distinct team_hltv_id) as teams,
  avg(kills) as avg_kills_per_round,
  avg(has_kill) as pct_rounds_with_kill,
  avg(case when round_won = 1 then kills end) as avg_kills_per_round_win,
  avg(damage_dealt) as avg_damage_per_round,
  avg(has_multikill) as pct_rounds_with_multikill,
  avg(case when round_won = 1 then damage_dealt end) as avg_damage_per_round_win
from ${filtered_combat}
```

```sql pistol_summary
select
  count(*) as pistol_wins,
  avg(kills_next_3_total) as avg_kills_next_3_total,
  avg(kills_next_3_avg_per_round) as avg_kills_next_3_avg_per_round,
  avg(win_rate_next_3) as avg_win_rate_next_3
from ${filtered_pistol}
```

# Combat Round Dashboard

<Grid cols=4>
  <BigValue data={combat_summary} value=avg_kills_per_round title="Avg Kills / Round" fmt=num2 />
  <BigValue data={combat_summary} value=pct_rounds_with_kill title="Rounds With Kill" fmt=pct1 />
  <BigValue data={combat_summary} value=avg_damage_per_round title="Avg Damage / Round" fmt=num1 />
  <BigValue data={combat_summary} value=pct_rounds_with_multikill title="Rounds With Multikill" fmt=pct1 />
</Grid>

<Grid cols=3>
  <BigValue data={combat_summary} value=avg_kills_per_round_win title="Avg Kills on Round Wins" fmt=num2 />
  <BigValue data={combat_summary} value=avg_damage_per_round_win title="Avg Damage on Round Wins" fmt=num1 />
  <BigValue data={pistol_summary} value=avg_kills_next_3_total title="Kills Next 3 After Pistol Win" fmt=num2 />
</Grid>

```sql map_breakdown
select
  map_name,
  count(*) as team_rounds,
  avg(kills) as avg_kills_per_round,
  avg(damage_dealt) as avg_damage_per_round,
  avg(has_multikill) as pct_rounds_with_multikill
from ${filtered_combat}
group by map_name
order by team_rounds desc
```

```sql side_breakdown
select
  team_side,
  count(*) as team_rounds,
  avg(kills) as avg_kills_per_round,
  avg(case when round_won = 1 then kills end) as avg_kills_per_round_win,
  avg(damage_dealt) as avg_damage_per_round,
  avg(has_multikill) as pct_rounds_with_multikill
from ${filtered_combat}
group by team_side
order by team_side
```

```sql team_leaders
select
  team_name,
  count(*) as team_rounds,
  avg(kills) as avg_kills_per_round,
  avg(has_kill) as pct_rounds_with_kill,
  avg(case when round_won = 1 then kills end) as avg_kills_per_round_win,
  avg(damage_dealt) as avg_damage_per_round,
  avg(has_multikill) as pct_rounds_with_multikill
from ${filtered_combat}
group by team_name
having count(*) >= 50
order by avg_kills_per_round desc
limit 25
```

```sql round_curve
select
  round_num,
  avg(kills) as avg_kills_per_round,
  avg(damage_dealt) as avg_damage_per_round,
  avg(has_multikill) as pct_rounds_with_multikill
from ${filtered_combat}
group by round_num
order by round_num
```

```sql pistol_by_map
select
  map_name,
  count(*) as pistol_wins,
  avg(kills_next_3_total) as avg_kills_next_3_total,
  avg(kills_next_3_avg_per_round) as avg_kills_next_3_avg_per_round,
  avg(win_rate_next_3) as avg_win_rate_next_3
from ${filtered_pistol}
group by map_name
order by pistol_wins desc
```

## Map Profile

<BarChart
  data={map_breakdown}
  x=map_name
  y=avg_kills_per_round
  title="Average Kills per Team-Round by Map"
  yFmt=num2
/>

<BarChart
  data={map_breakdown}
  x=map_name
  y=pct_rounds_with_multikill
  title="Multikill Rate by Map"
  yFmt=pct1
/>

## Side Profile

<DataTable data={side_breakdown} sort="team_side">
  <Column id=team_side title="Side" />
  <Column id=team_rounds title="Team Rounds" fmt=num0 />
  <Column id=avg_kills_per_round title="Avg Kills / Round" fmt=num2 />
  <Column id=avg_kills_per_round_win title="Avg Kills on Wins" fmt=num2 />
  <Column id=avg_damage_per_round title="Avg Damage / Round" fmt=num1 />
  <Column id=pct_rounds_with_multikill title="Multikill Rate" fmt=pct1 />
</DataTable>

## Round Curve

<LineChart
  data={round_curve}
  x=round_num
  y=avg_kills_per_round
  title="Average Kills by Round Number"
  yFmt=num2
/>

## Pistol Follow-Up

<Grid cols=3>
  <BigValue data={pistol_summary} value=pistol_wins title="Pistol Wins" fmt=num0 />
  <BigValue data={pistol_summary} value=avg_kills_next_3_avg_per_round title="Avg Kills / Follow-Up Round" fmt=num2 />
  <BigValue data={pistol_summary} value=avg_win_rate_next_3 title="Next 3 Win Rate" fmt=pct1 />
</Grid>

<DataTable data={pistol_by_map} sort="pistol_wins desc">
  <Column id=map_name title="Map" />
  <Column id=pistol_wins title="Pistol Wins" fmt=num0 />
  <Column id=avg_kills_next_3_total title="Avg Total Kills Next 3" fmt=num2 />
  <Column id=avg_kills_next_3_avg_per_round title="Avg Kills / Follow-Up Round" fmt=num2 />
  <Column id=avg_win_rate_next_3 title="Next 3 Win Rate" fmt=pct1 />
</DataTable>

## Team Leaders

<DataTable data={team_leaders} search sort="avg_kills_per_round desc">
  <Column id=team_name title="Team" />
  <Column id=team_rounds title="Team Rounds" fmt=num0 />
  <Column id=avg_kills_per_round title="Avg Kills / Round" fmt=num2 />
  <Column id=pct_rounds_with_kill title="Rounds With Kill" fmt=pct1 />
  <Column id=avg_kills_per_round_win title="Avg Kills on Wins" fmt=num2 />
  <Column id=avg_damage_per_round title="Avg Damage / Round" fmt=num1 />
  <Column id=pct_rounds_with_multikill title="Multikill Rate" fmt=pct1 />
</DataTable>
