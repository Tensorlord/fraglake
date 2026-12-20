---
title: Player Sniping Dashboard
---

```sql sniping_base
select *
from duckdb_main.player_sniping
```

```sql filter_base
select *
from duckdb_main.role_filter_contract
```

```sql player_dim
select *
from duckdb_main.role_player_dim
```

```sql team_dim
select *
from duckdb_main.role_team_dim
```

```sql event_options
select distinct event_name
from ${filter_base}
where event_name is not null
order by event_name
```

```sql map_options
select distinct map_name
from ${filter_base}
where map_name is not null
order by map_name
```

```sql player_options
select
  d.player_hltv_id,
  d.player_name,
  d.latest_team_name,
  sum(s.player_rounds) as player_rounds,
  sum(s.sniper_kills) as sniper_kills
from ${sniping_base} s
join ${player_dim} d on d.player_hltv_id = s.player_hltv_id
group by d.player_hltv_id, d.player_name, d.latest_team_name
having sum(s.player_rounds) >= 10
order by d.player_name
```

```sql team_options
select distinct
  f.team_hltv_id,
  t.team_name
from ${filter_base} f
join ${team_dim} t on t.team_hltv_id = f.team_hltv_id
where f.team_hltv_id is not null
  and cast(f.match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and f.event_name in ${inputs.event_filter.value}
  and f.map_name in ${inputs.map_filter.value}
  and f.player_hltv_id = ${inputs.player_filter.value}
order by t.team_name
```

```sql side_options
select distinct player_side
from ${filter_base}
where player_side is not null
order by player_side
```

```sql half_options
select distinct
  half_number,
  case
    when half_number = 1 then 'First half'
    when half_number = 2 then 'Second half'
    when half_number = 3 then 'Overtime'
    else 'Unknown'
  end as half_label
from ${filter_base}
where half_number is not null
order by half_number
```

```sql buy_type_options
select distinct buy_type
from ${filter_base}
where buy_type is not null
order by buy_type
```

<DateRange
  name=date_filter
  title="Date Range"
  data={filter_base}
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
  name=player_filter
  title="Player"
  data={player_options}
  value=player_hltv_id
  label=player_name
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
  value=player_side
  label=player_side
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

```sql filtered_sniping
select *
from ${sniping_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and player_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql sniping_summary
select
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(sniper_kills) as sniper_kills,
  1.0 * sum(sniper_kills) / nullif(sum(player_rounds), 0) as sniper_kills_per_round,
  1.0 * sum(sniper_kills) / nullif(sum(total_kills), 0) as sniper_kill_share,
  1.0 * sum(sniper_kill_rounds) / nullif(sum(player_rounds), 0) as sniper_kill_round_pct,
  1.0 * sum(sniper_multikill_rounds) / nullif(sum(player_rounds), 0) as sniper_multikill_rounds_per_round,
  1.0 * sum(sniper_opening_kills) / nullif(sum(player_rounds), 0) as sniper_opening_kills_per_round,
  sum(sniper_shots_fired) as sniper_shots_fired,
  1.0 * sum(sniper_kills) / nullif(sum(sniper_shots_fired), 0) as kills_per_shot,
  1.0 * sum(sniper_headshot_kills) / nullif(sum(sniper_kills), 0) as headshot_rate
from ${filtered_sniping}
```

# Player Sniping Dashboard

V2 silver-derived gap: misses/scoped behavior beyond available AWP and SSG 08 weapon fire aggregates is unavailable in the v1 gold-backed metrics.

<Grid cols=4>
  <BigValue data={sniping_summary} value=sniper_kills_per_round title="Sniper Kills / Round" fmt=num2 />
  <BigValue data={sniping_summary} value=sniper_kill_share title="Sniper Kill Share" fmt=pct1 />
  <BigValue data={sniping_summary} value=sniper_kill_round_pct title="Rounds With Sniper Kill" fmt=pct1 />
  <BigValue data={sniping_summary} value=sniper_multikill_rounds_per_round title="Sniper Multikill Rounds / Round" fmt=pct1 />
</Grid>

<Grid cols=4>
  <BigValue data={sniping_summary} value=sniper_opening_kills_per_round title="Sniper Opening Kills / Round" fmt=num2 />
  <BigValue data={sniping_summary} value=sniper_shots_fired title="Sniper Shots Fired" fmt=num0 />
  <BigValue data={sniping_summary} value=kills_per_shot title="Kills / Shot" fmt=num3 />
  <BigValue data={sniping_summary} value=headshot_rate title="Headshot Rate" fmt=pct1 />
</Grid>

```sql weapon_mix
select
  weapon,
  sniper_kills,
  1.0 * sniper_kills / nullif(sum(sniper_kills) over (), 0) as sniper_kill_share,
  shots_fired,
  1.0 * sniper_kills / nullif(shots_fired, 0) as kills_per_shot,
  1.0 * headshot_kills / nullif(sniper_kills, 0) as headshot_rate,
  opening_kills
from (
  select
    'AWP' as weapon,
    sum(awp_kills) as sniper_kills,
    sum(awp_shots_fired) as shots_fired,
    sum(awp_headshot_kills) as headshot_kills,
    sum(awp_opening_kills) as opening_kills
  from ${filtered_sniping}
  union all
  select
    'SSG 08' as weapon,
    sum(ssg08_kills) as sniper_kills,
    sum(ssg08_shots_fired) as shots_fired,
    sum(ssg08_headshot_kills) as headshot_kills,
    sum(ssg08_opening_kills) as opening_kills
  from ${filtered_sniping}
)
where sniper_kills > 0 or shots_fired > 0 or opening_kills > 0
order by sniper_kills desc
```

```sql map_breakdown
select
  map_name,
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(sniper_kills) as sniper_kills,
  1.0 * sum(sniper_kills) / nullif(sum(player_rounds), 0) as sniper_kills_per_round,
  1.0 * sum(sniper_kills) / nullif(sum(total_kills), 0) as sniper_kill_share,
  1.0 * sum(sniper_kill_rounds) / nullif(sum(player_rounds), 0) as sniper_kill_round_pct,
  1.0 * sum(sniper_multikill_rounds) / nullif(sum(player_rounds), 0) as sniper_multikill_rounds_per_round,
  1.0 * sum(sniper_opening_kills) / nullif(sum(player_rounds), 0) as sniper_opening_kills_per_round,
  sum(sniper_shots_fired) as sniper_shots_fired,
  1.0 * sum(sniper_kills) / nullif(sum(sniper_shots_fired), 0) as kills_per_shot,
  1.0 * sum(sniper_headshot_kills) / nullif(sum(sniper_kills), 0) as headshot_rate
from ${filtered_sniping}
group by map_name
order by player_rounds desc
```

```sql side_breakdown
select
  player_side,
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(sniper_kills) as sniper_kills,
  1.0 * sum(sniper_kills) / nullif(sum(player_rounds), 0) as sniper_kills_per_round,
  1.0 * sum(sniper_kills) / nullif(sum(total_kills), 0) as sniper_kill_share,
  1.0 * sum(sniper_kill_rounds) / nullif(sum(player_rounds), 0) as sniper_kill_round_pct,
  1.0 * sum(sniper_multikill_rounds) / nullif(sum(player_rounds), 0) as sniper_multikill_rounds_per_round,
  1.0 * sum(sniper_opening_kills) / nullif(sum(player_rounds), 0) as sniper_opening_kills_per_round,
  sum(sniper_shots_fired) as sniper_shots_fired,
  1.0 * sum(sniper_kills) / nullif(sum(sniper_shots_fired), 0) as kills_per_shot,
  1.0 * sum(sniper_headshot_kills) / nullif(sum(sniper_kills), 0) as headshot_rate
from ${filtered_sniping}
group by player_side
order by player_side
```

```sql buy_breakdown
select
  buy_type,
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(sniper_kills) as sniper_kills,
  1.0 * sum(sniper_kills) / nullif(sum(player_rounds), 0) as sniper_kills_per_round,
  1.0 * sum(sniper_kills) / nullif(sum(total_kills), 0) as sniper_kill_share,
  1.0 * sum(sniper_kill_rounds) / nullif(sum(player_rounds), 0) as sniper_kill_round_pct,
  1.0 * sum(sniper_multikill_rounds) / nullif(sum(player_rounds), 0) as sniper_multikill_rounds_per_round,
  1.0 * sum(sniper_opening_kills) / nullif(sum(player_rounds), 0) as sniper_opening_kills_per_round,
  sum(sniper_shots_fired) as sniper_shots_fired,
  1.0 * sum(sniper_kills) / nullif(sum(sniper_shots_fired), 0) as kills_per_shot,
  1.0 * sum(sniper_headshot_kills) / nullif(sum(sniper_kills), 0) as headshot_rate
from ${filtered_sniping}
group by buy_type
order by player_rounds desc
```

```sql filtered_grain
select
  match_date,
  event_name,
  map_name,
  team_name,
  player_side,
  half_number,
  buy_type,
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(sniper_kills) as sniper_kills,
  sum(sniper_opening_kills) as sniper_opening_kills,
  sum(sniper_shots_fired) as sniper_shots_fired,
  1.0 * sum(sniper_kills) / nullif(sum(sniper_shots_fired), 0) as kills_per_shot,
  1.0 * sum(sniper_headshot_kills) / nullif(sum(sniper_kills), 0) as headshot_rate
from ${filtered_sniping}
group by
  match_date,
  event_name,
  map_name,
  team_name,
  player_side,
  half_number,
  buy_type
order by match_date desc, event_name, map_name
limit 100
```

## Sniper Weapon Mix

<BarChart
  data={weapon_mix}
  x=weapon
  y=sniper_kills
  title="Sniper Kills by Weapon"
  yFmt=num0
/>

<DataTable data={weapon_mix} sort="sniper_kills desc">
  <Column id=weapon title="Weapon" />
  <Column id=sniper_kills title="Sniper Kills" fmt=num0 />
  <Column id=sniper_kill_share title="Kill Share" fmt=pct1 />
  <Column id=shots_fired title="Shots Fired" fmt=num0 />
  <Column id=kills_per_shot title="Kills / Shot" fmt=num3 />
  <Column id=headshot_rate title="Headshot Rate" fmt=pct1 />
  <Column id=opening_kills title="Opening Kills" fmt=num0 />
</DataTable>

## Map Profile

<BarChart
  data={map_breakdown}
  x=map_name
  y=sniper_kills_per_round
  title="Sniper Kills per Round by Map"
  yFmt=num2
/>

<BarChart
  data={map_breakdown}
  x=map_name
  y=sniper_opening_kills_per_round
  title="Sniper Opening Kills per Round by Map"
  yFmt=num2
/>

## Side Profile

<DataTable data={side_breakdown} sort="player_side">
  <Column id=player_side title="Side" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=total_kills title="Total Kills" fmt=num0 />
  <Column id=sniper_kills title="Sniper Kills" fmt=num0 />
  <Column id=sniper_kills_per_round title="Sniper Kills / Round" fmt=num2 />
  <Column id=sniper_kill_share title="Sniper Kill Share" fmt=pct1 />
  <Column id=sniper_kill_round_pct title="Rounds With Sniper Kill" fmt=pct1 />
  <Column id=sniper_multikill_rounds_per_round title="Sniper Multikill Rounds / Round" fmt=pct1 />
  <Column id=sniper_opening_kills_per_round title="Sniper Opening Kills / Round" fmt=num2 />
  <Column id=sniper_shots_fired title="Shots Fired" fmt=num0 />
  <Column id=kills_per_shot title="Kills / Shot" fmt=num3 />
  <Column id=headshot_rate title="Headshot Rate" fmt=pct1 />
</DataTable>

## Buy Profile

<DataTable data={buy_breakdown} sort="player_rounds desc">
  <Column id=buy_type title="Buy Type" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=total_kills title="Total Kills" fmt=num0 />
  <Column id=sniper_kills title="Sniper Kills" fmt=num0 />
  <Column id=sniper_kills_per_round title="Sniper Kills / Round" fmt=num2 />
  <Column id=sniper_kill_share title="Sniper Kill Share" fmt=pct1 />
  <Column id=sniper_kill_round_pct title="Rounds With Sniper Kill" fmt=pct1 />
  <Column id=sniper_multikill_rounds_per_round title="Sniper Multikill Rounds / Round" fmt=pct1 />
  <Column id=sniper_opening_kills_per_round title="Sniper Opening Kills / Round" fmt=num2 />
  <Column id=sniper_shots_fired title="Shots Fired" fmt=num0 />
  <Column id=kills_per_shot title="Kills / Shot" fmt=num3 />
  <Column id=headshot_rate title="Headshot Rate" fmt=pct1 />
</DataTable>

## Filtered Rows

<DataTable data={filtered_grain} search sort="match_date desc">
  <Column id=match_date title="Date" />
  <Column id=event_name title="Event" />
  <Column id=map_name title="Map" />
  <Column id=team_name title="Team" />
  <Column id=player_side title="Side" />
  <Column id=half_number title="Half" />
  <Column id=buy_type title="Buy Type" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=total_kills title="Total Kills" fmt=num0 />
  <Column id=sniper_kills title="Sniper Kills" fmt=num0 />
  <Column id=sniper_opening_kills title="Sniper Opening Kills" fmt=num0 />
  <Column id=sniper_shots_fired title="Shots Fired" fmt=num0 />
  <Column id=kills_per_shot title="Kills / Shot" fmt=num3 />
  <Column id=headshot_rate title="Headshot Rate" fmt=pct1 />
</DataTable>
