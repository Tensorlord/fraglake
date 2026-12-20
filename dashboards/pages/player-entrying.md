---
title: Player Entrying Dashboard
---

```sql entrying_base
select *
from duckdb_main.player_entrying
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
  sum(e.player_rounds) as player_rounds
from ${entrying_base} e
join ${player_dim} d on d.player_hltv_id = e.player_hltv_id
group by d.player_hltv_id, d.player_name, d.latest_team_name
having sum(e.player_rounds) >= 10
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

```sql filtered_entrying
select *
from ${entrying_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and player_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql entrying_summary
select
  sum(player_rounds) as player_rounds,
  sum(deaths) as deaths,
  sum(deaths) / nullif(sum(player_rounds), 0) as deaths_per_round,
  sum(got_traded_rounds) as got_traded_rounds,
  sum(got_traded_rounds) / nullif(sum(player_rounds), 0) as traded_deaths_per_round,
  sum(got_traded_rounds) / nullif(sum(deaths), 0) as traded_death_pct,
  sum(opening_death_rounds) as opening_death_rounds,
  sum(opening_death_rounds) / nullif(sum(player_rounds), 0) as opening_deaths_per_round,
  sum(opening_deaths_traded_rounds) / nullif(sum(opening_death_rounds), 0) as opening_deaths_traded_pct,
  sum(assists) as assists,
  sum(assists) / nullif(sum(player_rounds), 0) as assists_per_round,
  sum(support_rounds) / nullif(sum(player_rounds), 0) as support_round_pct,
  sum(gold_trade_confirmed_death_rounds) as gold_trade_confirmed_death_rounds,
  sum(opening_deaths_trade_confirmed_rounds) as opening_deaths_trade_confirmed_rounds
from ${filtered_entrying}
```

# Player Entrying Dashboard

V2 silver-derived gap: true first-in/site-entry pathing requires player position or state data and is not available in the v1 gold-backed metrics.

<Grid cols=4>
  <BigValue data={entrying_summary} value=player_rounds title="Rounds Played" fmt=num0 />
  <BigValue data={entrying_summary} value=deaths_per_round title="Deaths / Round" fmt=num2 />
  <BigValue data={entrying_summary} value=traded_deaths_per_round title="Traded Deaths / Round" fmt=num2 />
  <BigValue data={entrying_summary} value=traded_death_pct title="Traded Death %" fmt=pct1 />
</Grid>

<Grid cols=4>
  <BigValue data={entrying_summary} value=opening_deaths_per_round title="Opening Deaths / Round" fmt=num2 />
  <BigValue data={entrying_summary} value=opening_deaths_traded_pct title="Opening Deaths Traded %" fmt=pct1 />
  <BigValue data={entrying_summary} value=assists_per_round title="Assists / Round" fmt=num2 />
  <BigValue data={entrying_summary} value=support_round_pct title="Support-Round %" fmt=pct1 />
</Grid>

```sql map_breakdown
select
  map_name,
  sum(player_rounds) as player_rounds,
  sum(deaths) / nullif(sum(player_rounds), 0) as deaths_per_round,
  sum(got_traded_rounds) / nullif(sum(player_rounds), 0) as traded_deaths_per_round,
  sum(got_traded_rounds) / nullif(sum(deaths), 0) as traded_death_pct,
  sum(opening_death_rounds) / nullif(sum(player_rounds), 0) as opening_deaths_per_round,
  sum(opening_deaths_traded_rounds) / nullif(sum(opening_death_rounds), 0) as opening_deaths_traded_pct,
  sum(assists) / nullif(sum(player_rounds), 0) as assists_per_round,
  sum(support_rounds) / nullif(sum(player_rounds), 0) as support_round_pct
from ${filtered_entrying}
group by map_name
order by player_rounds desc
```

```sql side_breakdown
select
  player_side,
  sum(player_rounds) as player_rounds,
  sum(deaths) / nullif(sum(player_rounds), 0) as deaths_per_round,
  sum(got_traded_rounds) / nullif(sum(player_rounds), 0) as traded_deaths_per_round,
  sum(got_traded_rounds) / nullif(sum(deaths), 0) as traded_death_pct,
  sum(opening_death_rounds) / nullif(sum(player_rounds), 0) as opening_deaths_per_round,
  sum(opening_deaths_traded_rounds) / nullif(sum(opening_death_rounds), 0) as opening_deaths_traded_pct,
  sum(assists) / nullif(sum(player_rounds), 0) as assists_per_round,
  sum(support_rounds) / nullif(sum(player_rounds), 0) as support_round_pct
from ${filtered_entrying}
group by player_side
order by player_side
```

```sql buy_breakdown
select
  buy_type,
  sum(player_rounds) as player_rounds,
  sum(deaths) / nullif(sum(player_rounds), 0) as deaths_per_round,
  sum(got_traded_rounds) / nullif(sum(player_rounds), 0) as traded_deaths_per_round,
  sum(got_traded_rounds) / nullif(sum(deaths), 0) as traded_death_pct,
  sum(opening_death_rounds) / nullif(sum(player_rounds), 0) as opening_deaths_per_round,
  sum(opening_deaths_traded_rounds) / nullif(sum(opening_death_rounds), 0) as opening_deaths_traded_pct,
  sum(assists) / nullif(sum(player_rounds), 0) as assists_per_round,
  sum(support_rounds) / nullif(sum(player_rounds), 0) as support_round_pct
from ${filtered_entrying}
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
  sum(deaths) as deaths,
  sum(got_traded_rounds) as got_traded_rounds,
  sum(opening_death_rounds) as opening_death_rounds,
  sum(opening_deaths_traded_rounds) as opening_deaths_traded_rounds,
  sum(assists) as assists,
  sum(support_rounds) as support_rounds
from ${filtered_entrying}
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

## Map Profile

<BarChart
  data={map_breakdown}
  x=map_name
  y=deaths_per_round
  title="Deaths per Round by Map"
  yFmt=num2
/>

<BarChart
  data={map_breakdown}
  x=map_name
  y=opening_deaths_traded_pct
  title="Opening Deaths Traded by Map"
  yFmt=pct1
/>

## Side Profile

<DataTable data={side_breakdown} sort="player_side">
  <Column id=player_side title="Side" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=deaths_per_round title="Deaths / Round" fmt=num2 />
  <Column id=traded_deaths_per_round title="Traded Deaths / Round" fmt=num2 />
  <Column id=traded_death_pct title="Traded Death %" fmt=pct1 />
  <Column id=opening_deaths_per_round title="Opening Deaths / Round" fmt=num2 />
  <Column id=opening_deaths_traded_pct title="Opening Deaths Traded %" fmt=pct1 />
  <Column id=assists_per_round title="Assists / Round" fmt=num2 />
  <Column id=support_round_pct title="Support-Round %" fmt=pct1 />
</DataTable>

## Buy Profile

<DataTable data={buy_breakdown} sort="player_rounds desc">
  <Column id=buy_type title="Buy Type" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=deaths_per_round title="Deaths / Round" fmt=num2 />
  <Column id=traded_deaths_per_round title="Traded Deaths / Round" fmt=num2 />
  <Column id=traded_death_pct title="Traded Death %" fmt=pct1 />
  <Column id=opening_deaths_per_round title="Opening Deaths / Round" fmt=num2 />
  <Column id=opening_deaths_traded_pct title="Opening Deaths Traded %" fmt=pct1 />
  <Column id=assists_per_round title="Assists / Round" fmt=num2 />
  <Column id=support_round_pct title="Support-Round %" fmt=pct1 />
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
  <Column id=deaths title="Deaths" fmt=num0 />
  <Column id=got_traded_rounds title="Traded Deaths" fmt=num0 />
  <Column id=opening_death_rounds title="Opening Deaths" fmt=num0 />
  <Column id=opening_deaths_traded_rounds title="Opening Deaths Traded" fmt=num0 />
  <Column id=assists title="Assists" fmt=num0 />
  <Column id=support_rounds title="Support Rounds" fmt=num0 />
</DataTable>
