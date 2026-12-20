---
title: Player Utility Dashboard
---

```sql utility_base
select *
from duckdb_main.player_utility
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
  sum(u.player_rounds) as player_rounds,
  sum(u.total_utility_actions) as total_utility_actions
from ${utility_base} u
join ${player_dim} d on d.player_hltv_id = u.player_hltv_id
group by d.player_hltv_id, d.player_name, d.latest_team_name
having sum(u.player_rounds) >= 10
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

```sql filtered_utility
select *
from ${utility_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and player_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql utility_summary
select
  sum(player_rounds) as player_rounds,
  sum(grenade_damage) as grenade_damage,
  1.0 * sum(grenade_damage) / nullif(sum(player_rounds), 0) as utility_damage_per_round,
  sum(grenade_kills) as grenade_kills,
  100.0 * sum(grenade_kills) / nullif(sum(player_rounds), 0) as grenade_kills_per_100_rounds,
  sum(flashes_thrown) as flashes_thrown,
  1.0 * sum(flashes_thrown) / nullif(sum(player_rounds), 0) as flashes_thrown_per_round,
  sum(flash_assists) as flash_assists,
  1.0 * sum(flash_assists) / nullif(sum(player_rounds), 0) as flash_assists_per_round,
  sum(enemy_flash_duration_seconds) as enemy_flash_duration_seconds,
  1.0 * sum(enemy_flash_duration_seconds) / nullif(sum(player_rounds), 0) as opponent_flashed_time_per_round,
  sum(enemy_flashes) as enemy_flashes,
  1.0 * sum(enemy_flashes) / nullif(sum(player_rounds), 0) as enemy_flashes_per_round,
  sum(total_utility_actions) as total_utility_actions,
  1.0 * sum(total_utility_actions) / nullif(sum(player_rounds), 0) as utility_actions_per_round,
  sum(grenades_thrown) as grenades_thrown,
  1.0 * sum(grenades_thrown) / nullif(sum(player_rounds), 0) as grenades_thrown_per_round
from ${filtered_utility}
```

# Player Utility Dashboard

V2 silver-derived gap: lineup locations, smoke quality, and detailed team-flash quality require silver event/location detail and are unavailable in the v1 gold-backed metrics.

<Grid cols=4>
  <BigValue data={utility_summary} value=utility_damage_per_round title="Utility Damage / Round" fmt=num2 />
  <BigValue data={utility_summary} value=grenade_kills_per_100_rounds title="Grenade Kills / 100 Rounds" fmt=num2 />
  <BigValue data={utility_summary} value=flashes_thrown_per_round title="Flashes Thrown / Round" fmt=num2 />
  <BigValue data={utility_summary} value=flash_assists_per_round title="Flash Assists / Round" fmt=num2 />
</Grid>

<Grid cols=4>
  <BigValue data={utility_summary} value=opponent_flashed_time_per_round title="Opponent Flashed Sec / Round" fmt=num2 />
  <BigValue data={utility_summary} value=enemy_flashes_per_round title="Enemy Flashes / Round" fmt=num2 />
  <BigValue data={utility_summary} value=grenades_thrown_per_round title="Grenades Thrown / Round" fmt=num2 />
  <BigValue data={utility_summary} value=utility_actions_per_round title="Utility Actions / Round" fmt=num2 />
</Grid>

```sql grenade_mix
with totals as (
  select
    sum(player_rounds) as player_rounds,
    sum(grenades_thrown) as grenades_thrown
  from ${filtered_utility}
),
mix as (
  select 'Flashbang' as grenade_type, 1 as sort_order, sum(flash_grenades_thrown) as grenades_thrown from ${filtered_utility}
  union all
  select 'HE Grenade' as grenade_type, 2 as sort_order, sum(he_grenades_thrown) as grenades_thrown from ${filtered_utility}
  union all
  select 'Molotov' as grenade_type, 3 as sort_order, sum(molotovs_thrown) as grenades_thrown from ${filtered_utility}
  union all
  select 'Incendiary' as grenade_type, 4 as sort_order, sum(incendiary_grenades_thrown) as grenades_thrown from ${filtered_utility}
  union all
  select 'Smoke' as grenade_type, 5 as sort_order, sum(smokes_thrown) as grenades_thrown from ${filtered_utility}
  union all
  select 'Decoy' as grenade_type, 6 as sort_order, sum(decoys_thrown) as grenades_thrown from ${filtered_utility}
)
select
  mix.grenade_type,
  mix.sort_order,
  mix.grenades_thrown,
  1.0 * mix.grenades_thrown / nullif(totals.player_rounds, 0) as grenades_thrown_per_round,
  1.0 * mix.grenades_thrown / nullif(totals.grenades_thrown, 0) as grenade_mix_share
from mix
cross join totals
where mix.grenades_thrown > 0
order by sort_order
```

```sql grenade_kill_mix
with totals as (
  select
    sum(player_rounds) as player_rounds,
    sum(grenade_kills) as grenade_kills
  from ${filtered_utility}
),
mix as (
  select 'Flashbang' as grenade_type, 1 as sort_order, sum(flashbang_kills) as grenade_kills from ${filtered_utility}
  union all
  select 'HE Grenade' as grenade_type, 2 as sort_order, sum(he_grenade_kills) as grenade_kills from ${filtered_utility}
  union all
  select 'Molotov' as grenade_type, 3 as sort_order, sum(molotov_kills) as grenade_kills from ${filtered_utility}
  union all
  select 'Incendiary' as grenade_type, 4 as sort_order, sum(incendiary_grenade_kills) as grenade_kills from ${filtered_utility}
  union all
  select 'Smoke' as grenade_type, 5 as sort_order, sum(smoke_grenade_kills) as grenade_kills from ${filtered_utility}
)
select
  mix.grenade_type,
  mix.sort_order,
  mix.grenade_kills,
  100.0 * mix.grenade_kills / nullif(totals.player_rounds, 0) as grenade_kills_per_100_rounds,
  1.0 * mix.grenade_kills / nullif(totals.grenade_kills, 0) as grenade_kill_share
from mix
cross join totals
where mix.grenade_kills > 0
order by sort_order
```

```sql map_breakdown
select
  map_name,
  sum(player_rounds) as player_rounds,
  1.0 * sum(grenade_damage) / nullif(sum(player_rounds), 0) as utility_damage_per_round,
  100.0 * sum(grenade_kills) / nullif(sum(player_rounds), 0) as grenade_kills_per_100_rounds,
  1.0 * sum(flashes_thrown) / nullif(sum(player_rounds), 0) as flashes_thrown_per_round,
  1.0 * sum(flash_assists) / nullif(sum(player_rounds), 0) as flash_assists_per_round,
  1.0 * sum(enemy_flash_duration_seconds) / nullif(sum(player_rounds), 0) as opponent_flashed_time_per_round,
  1.0 * sum(enemy_flashes) / nullif(sum(player_rounds), 0) as enemy_flashes_per_round,
  1.0 * sum(total_utility_actions) / nullif(sum(player_rounds), 0) as utility_actions_per_round,
  1.0 * sum(grenades_thrown) / nullif(sum(player_rounds), 0) as grenades_thrown_per_round
from ${filtered_utility}
group by map_name
order by player_rounds desc
```

```sql side_breakdown
select
  player_side,
  sum(player_rounds) as player_rounds,
  1.0 * sum(grenade_damage) / nullif(sum(player_rounds), 0) as utility_damage_per_round,
  100.0 * sum(grenade_kills) / nullif(sum(player_rounds), 0) as grenade_kills_per_100_rounds,
  1.0 * sum(flashes_thrown) / nullif(sum(player_rounds), 0) as flashes_thrown_per_round,
  1.0 * sum(flash_assists) / nullif(sum(player_rounds), 0) as flash_assists_per_round,
  1.0 * sum(enemy_flash_duration_seconds) / nullif(sum(player_rounds), 0) as opponent_flashed_time_per_round,
  1.0 * sum(enemy_flashes) / nullif(sum(player_rounds), 0) as enemy_flashes_per_round,
  1.0 * sum(total_utility_actions) / nullif(sum(player_rounds), 0) as utility_actions_per_round,
  1.0 * sum(grenades_thrown) / nullif(sum(player_rounds), 0) as grenades_thrown_per_round
from ${filtered_utility}
group by player_side
order by player_side
```

```sql buy_breakdown
select
  buy_type,
  sum(player_rounds) as player_rounds,
  1.0 * sum(grenade_damage) / nullif(sum(player_rounds), 0) as utility_damage_per_round,
  100.0 * sum(grenade_kills) / nullif(sum(player_rounds), 0) as grenade_kills_per_100_rounds,
  1.0 * sum(flashes_thrown) / nullif(sum(player_rounds), 0) as flashes_thrown_per_round,
  1.0 * sum(flash_assists) / nullif(sum(player_rounds), 0) as flash_assists_per_round,
  1.0 * sum(enemy_flash_duration_seconds) / nullif(sum(player_rounds), 0) as opponent_flashed_time_per_round,
  1.0 * sum(enemy_flashes) / nullif(sum(player_rounds), 0) as enemy_flashes_per_round,
  1.0 * sum(total_utility_actions) / nullif(sum(player_rounds), 0) as utility_actions_per_round,
  1.0 * sum(grenades_thrown) / nullif(sum(player_rounds), 0) as grenades_thrown_per_round
from ${filtered_utility}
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
  sum(grenade_damage) as grenade_damage,
  1.0 * sum(grenade_damage) / nullif(sum(player_rounds), 0) as utility_damage_per_round,
  sum(grenade_kills) as grenade_kills,
  100.0 * sum(grenade_kills) / nullif(sum(player_rounds), 0) as grenade_kills_per_100_rounds,
  sum(flashes_thrown) as flashes_thrown,
  1.0 * sum(flashes_thrown) / nullif(sum(player_rounds), 0) as flashes_thrown_per_round,
  sum(flash_assists) as flash_assists,
  1.0 * sum(flash_assists) / nullif(sum(player_rounds), 0) as flash_assists_per_round,
  sum(enemy_flash_duration_seconds) as enemy_flash_duration_seconds,
  1.0 * sum(enemy_flash_duration_seconds) / nullif(sum(player_rounds), 0) as opponent_flashed_time_per_round,
  sum(enemy_flashes) as enemy_flashes,
  1.0 * sum(enemy_flashes) / nullif(sum(player_rounds), 0) as enemy_flashes_per_round,
  sum(total_utility_actions) as total_utility_actions,
  1.0 * sum(total_utility_actions) / nullif(sum(player_rounds), 0) as utility_actions_per_round
from ${filtered_utility}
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

## Grenade Mix

<BarChart
  data={grenade_mix}
  x=grenade_type
  y=grenades_thrown_per_round
  title="Grenade Mix per Round"
  yFmt=num2
/>

<DataTable data={grenade_mix} sort="sort_order">
  <Column id=grenade_type title="Grenade" />
  <Column id=grenades_thrown title="Thrown" fmt=num0 />
  <Column id=grenades_thrown_per_round title="Thrown / Round" fmt=num2 />
  <Column id=grenade_mix_share title="Mix Share" fmt=pct1 />
</DataTable>

## Grenade Kills

<DataTable data={grenade_kill_mix} sort="sort_order">
  <Column id=grenade_type title="Grenade" />
  <Column id=grenade_kills title="Kills" fmt=num0 />
  <Column id=grenade_kills_per_100_rounds title="Kills / 100 Rounds" fmt=num2 />
  <Column id=grenade_kill_share title="Kill Share" fmt=pct1 />
</DataTable>

## Map Profile

<BarChart
  data={map_breakdown}
  x=map_name
  y=utility_damage_per_round
  title="Utility Damage per Round by Map"
  yFmt=num2
/>

<BarChart
  data={map_breakdown}
  x=map_name
  y=opponent_flashed_time_per_round
  title="Opponent Flashed Seconds per Round by Map"
  yFmt=num2
/>

## Side Profile

<DataTable data={side_breakdown} sort="player_side">
  <Column id=player_side title="Side" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=utility_damage_per_round title="Utility Damage / Round" fmt=num2 />
  <Column id=grenade_kills_per_100_rounds title="Grenade Kills / 100 Rounds" fmt=num2 />
  <Column id=flashes_thrown_per_round title="Flashes Thrown / Round" fmt=num2 />
  <Column id=flash_assists_per_round title="Flash Assists / Round" fmt=num2 />
  <Column id=opponent_flashed_time_per_round title="Opponent Flashed Sec / Round" fmt=num2 />
  <Column id=enemy_flashes_per_round title="Enemy Flashes / Round" fmt=num2 />
  <Column id=grenades_thrown_per_round title="Grenades Thrown / Round" fmt=num2 />
  <Column id=utility_actions_per_round title="Utility Actions / Round" fmt=num2 />
</DataTable>

## Buy Profile

<DataTable data={buy_breakdown} sort="player_rounds desc">
  <Column id=buy_type title="Buy Type" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=utility_damage_per_round title="Utility Damage / Round" fmt=num2 />
  <Column id=grenade_kills_per_100_rounds title="Grenade Kills / 100 Rounds" fmt=num2 />
  <Column id=flashes_thrown_per_round title="Flashes Thrown / Round" fmt=num2 />
  <Column id=flash_assists_per_round title="Flash Assists / Round" fmt=num2 />
  <Column id=opponent_flashed_time_per_round title="Opponent Flashed Sec / Round" fmt=num2 />
  <Column id=enemy_flashes_per_round title="Enemy Flashes / Round" fmt=num2 />
  <Column id=grenades_thrown_per_round title="Grenades Thrown / Round" fmt=num2 />
  <Column id=utility_actions_per_round title="Utility Actions / Round" fmt=num2 />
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
  <Column id=grenade_damage title="Utility Damage" fmt=num0 />
  <Column id=utility_damage_per_round title="Utility Damage / Round" fmt=num2 />
  <Column id=grenade_kills title="Grenade Kills" fmt=num0 />
  <Column id=grenade_kills_per_100_rounds title="Grenade Kills / 100 Rounds" fmt=num2 />
  <Column id=flashes_thrown title="Flashes Thrown" fmt=num0 />
  <Column id=flashes_thrown_per_round title="Flashes Thrown / Round" fmt=num2 />
  <Column id=flash_assists title="Flash Assists" fmt=num0 />
  <Column id=flash_assists_per_round title="Flash Assists / Round" fmt=num2 />
  <Column id=enemy_flash_duration_seconds title="Opponent Flashed Seconds" fmt=num1 />
  <Column id=opponent_flashed_time_per_round title="Opponent Flashed Sec / Round" fmt=num2 />
  <Column id=enemy_flashes title="Enemy Flashes" fmt=num0 />
  <Column id=enemy_flashes_per_round title="Enemy Flashes / Round" fmt=num2 />
  <Column id=total_utility_actions title="Utility Actions" fmt=num0 />
  <Column id=utility_actions_per_round title="Utility Actions / Round" fmt=num2 />
</DataTable>
