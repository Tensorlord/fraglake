---
title: Player Combat Dashboard
---

```sql player_base
select *
from duckdb_main.player_round_combat
```

```sql player_pistol_base
select *
from duckdb_main.player_pistol_followup
```

```sql player_dim
select *
from duckdb_main.player_dim
```

```sql team_dim
select *
from duckdb_main.team_dim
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

```sql team_options
select distinct
  p.team_hltv_id,
  t.team_name
from ${player_base} p
join ${team_dim} t on t.team_hltv_id = p.team_hltv_id
where p.team_hltv_id is not null
  and cast(p.match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and p.event_name in ${inputs.event_filter.value}
  and p.map_name in ${inputs.map_filter.value}
  and p.player_hltv_id = ${inputs.player_filter.value}
order by t.team_name
```

```sql player_options
select
  d.player_hltv_id,
  d.player_name,
  d.latest_team_name,
  sum(p.player_rounds) as player_rounds
from ${player_base} p
join ${player_dim} d on d.player_hltv_id = p.player_hltv_id
group by d.player_hltv_id, d.player_name, d.latest_team_name
having sum(p.player_rounds) >= 10
order by player_name
```

```sql side_options
select distinct player_side
from ${player_base}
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
from ${player_base}
where half_number is not null
order by half_number
```

```sql buy_type_options
select distinct buy_type
from ${player_base}
where buy_type is not null
order by buy_type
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

```sql filtered_player
select *
from ${player_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and player_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql filtered_player_pistol
select *
from ${player_pistol_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and pistol_side in ${inputs.side_filter.value}
  and pistol_half_number in ${inputs.half_filter.value}
  and pistol_buy_type in ${inputs.buy_filter.value}
```

```sql player_summary
select
  sum(player_rounds) as player_rounds,
  count(distinct player_hltv_id) as players,
  count(distinct team_hltv_id) as teams,
  sum(kills) / nullif(sum(player_rounds), 0) as avg_kills_per_round,
  sum(rounds_with_kill) / nullif(sum(player_rounds), 0) as pct_rounds_with_kill,
  sum(kills_on_team_round_wins) / nullif(sum(team_round_wins), 0) as avg_kills_per_round_win,
  sum(damage_dealt) / nullif(sum(player_rounds), 0) as avg_damage_per_round,
  sum(multikill_rounds) / nullif(sum(player_rounds), 0) as pct_rounds_with_multikill,
  sum(damage_on_team_round_wins) / nullif(sum(team_round_wins), 0) as avg_damage_per_round_win,
  sum(kast_rounds) / nullif(sum(player_rounds), 0) as kast_rate,
  sum(survived_rounds) / nullif(sum(player_rounds), 0) as survival_rate,
  sum(opening_kill_rounds) / nullif(sum(player_rounds), 0) as opening_kill_rate,
  sum(opening_death_rounds) / nullif(sum(player_rounds), 0) as opening_death_rate
from ${filtered_player}
```

```sql pistol_summary
select
  sum(player_pistol_wins) as player_pistol_wins,
  sum(player_kills_next_3_total) / nullif(sum(player_pistol_wins), 0) as avg_player_kills_next_3_total,
  sum(player_kills_next_3_total) / nullif(sum(followup_rounds_available), 0) as avg_player_kills_next_3_avg_per_round,
  sum(team_wins_next_3_total) / nullif(sum(followup_rounds_available), 0) as avg_team_win_rate_next_3
from ${filtered_player_pistol}
```

# Player Combat Dashboard

<Grid cols=4>
  <BigValue data={player_summary} value=avg_kills_per_round title="Avg Kills / Player-Round" fmt=num2 />
  <BigValue data={player_summary} value=pct_rounds_with_kill title="Player Rounds With Kill" fmt=pct1 />
  <BigValue data={player_summary} value=avg_damage_per_round title="Avg Damage / Player-Round" fmt=num1 />
  <BigValue data={player_summary} value=pct_rounds_with_multikill title="Player Multikill Rate" fmt=pct1 />
</Grid>

<Grid cols=4>
  <BigValue data={player_summary} value=avg_kills_per_round_win title="Avg Kills on Team Round Wins" fmt=num2 />
  <BigValue data={player_summary} value=avg_damage_per_round_win title="Avg Damage on Team Round Wins" fmt=num1 />
  <BigValue data={player_summary} value=kast_rate title="KAST Rate" fmt=pct1 />
  <BigValue data={pistol_summary} value=avg_player_kills_next_3_total title="Player Kills Next 3 After Pistol Win" fmt=num2 />
</Grid>

```sql player_leaders
select
  d.player_name,
  max(d.latest_team_name) as team_name,
  sum(player_rounds) as player_rounds,
  sum(kills) / nullif(sum(player_rounds), 0) as avg_kills_per_round,
  sum(rounds_with_kill) / nullif(sum(player_rounds), 0) as pct_rounds_with_kill,
  sum(kills_on_team_round_wins) / nullif(sum(team_round_wins), 0) as avg_kills_per_round_win,
  sum(damage_dealt) / nullif(sum(player_rounds), 0) as avg_damage_per_round,
  sum(multikill_rounds) / nullif(sum(player_rounds), 0) as pct_rounds_with_multikill,
  sum(kast_rounds) / nullif(sum(player_rounds), 0) as kast_rate
from ${filtered_player} p
join ${player_dim} d on d.player_hltv_id = p.player_hltv_id
group by d.player_name
having sum(player_rounds) >= 50
order by avg_kills_per_round desc
limit 50
```

```sql map_breakdown
select
  map_name,
  sum(player_rounds) as player_rounds,
  sum(kills) / nullif(sum(player_rounds), 0) as avg_kills_per_round,
  sum(damage_dealt) / nullif(sum(player_rounds), 0) as avg_damage_per_round,
  sum(multikill_rounds) / nullif(sum(player_rounds), 0) as pct_rounds_with_multikill,
  sum(kast_rounds) / nullif(sum(player_rounds), 0) as kast_rate
from ${filtered_player}
group by map_name
order by player_rounds desc
```

```sql side_breakdown
select
  player_side,
  sum(player_rounds) as player_rounds,
  sum(kills) / nullif(sum(player_rounds), 0) as avg_kills_per_round,
  sum(kills_on_team_round_wins) / nullif(sum(team_round_wins), 0) as avg_kills_per_round_win,
  sum(damage_dealt) / nullif(sum(player_rounds), 0) as avg_damage_per_round,
  sum(multikill_rounds) / nullif(sum(player_rounds), 0) as pct_rounds_with_multikill,
  sum(kast_rounds) / nullif(sum(player_rounds), 0) as kast_rate
from ${filtered_player}
group by player_side
order by player_side
```

```sql pistol_by_player
select
  player_name,
  max(team_name) as team_name,
  sum(player_pistol_wins) as player_pistol_wins,
  sum(player_kills_next_3_total) / nullif(sum(player_pistol_wins), 0) as avg_player_kills_next_3_total,
  sum(player_kills_next_3_total) / nullif(sum(followup_rounds_available), 0) as avg_player_kills_next_3_avg_per_round,
  sum(team_wins_next_3_total) / nullif(sum(followup_rounds_available), 0) as avg_team_win_rate_next_3
from ${filtered_player_pistol}
group by player_name
having sum(player_pistol_wins) >= 5
order by avg_player_kills_next_3_total desc
limit 50
```

## Map Profile

<BarChart
  data={map_breakdown}
  x=map_name
  y=avg_kills_per_round
  title="Average Player Kills by Map"
  yFmt=num2
/>

<BarChart
  data={map_breakdown}
  x=map_name
  y=kast_rate
  title="KAST Rate by Map"
  yFmt=pct1
/>

## Side Profile

<DataTable data={side_breakdown} sort="player_side">
  <Column id=player_side title="Side" />
  <Column id=player_rounds title="Player Rounds" fmt=num0 />
  <Column id=avg_kills_per_round title="Avg Kills / Round" fmt=num2 />
  <Column id=avg_kills_per_round_win title="Avg Kills on Wins" fmt=num2 />
  <Column id=avg_damage_per_round title="Avg Damage / Round" fmt=num1 />
  <Column id=pct_rounds_with_multikill title="Multikill Rate" fmt=pct1 />
  <Column id=kast_rate title="KAST" fmt=pct1 />
</DataTable>

## Pistol Follow-Up

<Grid cols=3>
  <BigValue data={pistol_summary} value=player_pistol_wins title="Player Pistol-Win Rows" fmt=num0 />
  <BigValue data={pistol_summary} value=avg_player_kills_next_3_avg_per_round title="Avg Player Kills / Follow-Up Round" fmt=num2 />
  <BigValue data={pistol_summary} value=avg_team_win_rate_next_3 title="Team Next 3 Win Rate" fmt=pct1 />
</Grid>

<DataTable data={pistol_by_player} search sort="avg_player_kills_next_3_total desc">
  <Column id=player_name title="Player" />
  <Column id=team_name title="Team" />
  <Column id=player_pistol_wins title="Pistol Wins" fmt=num0 />
  <Column id=avg_player_kills_next_3_total title="Avg Player Kills Next 3" fmt=num2 />
  <Column id=avg_player_kills_next_3_avg_per_round title="Avg Kills / Follow-Up Round" fmt=num2 />
  <Column id=avg_team_win_rate_next_3 title="Team Next 3 Win Rate" fmt=pct1 />
</DataTable>

## Player Leaders

<DataTable data={player_leaders} search sort="avg_kills_per_round desc">
  <Column id=player_name title="Player" />
  <Column id=team_name title="Team" />
  <Column id=player_rounds title="Player Rounds" fmt=num0 />
  <Column id=avg_kills_per_round title="Avg Kills / Round" fmt=num2 />
  <Column id=pct_rounds_with_kill title="Rounds With Kill" fmt=pct1 />
  <Column id=avg_kills_per_round_win title="Avg Kills on Wins" fmt=num2 />
  <Column id=avg_damage_per_round title="Avg Damage / Round" fmt=num1 />
  <Column id=pct_rounds_with_multikill title="Multikill Rate" fmt=pct1 />
  <Column id=kast_rate title="KAST" fmt=pct1 />
</DataTable>
