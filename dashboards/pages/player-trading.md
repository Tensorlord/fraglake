---
title: Player Trading Dashboard
---

```sql trading_base
select *
from duckdb_main.player_trading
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
  sum(t.player_rounds) as player_rounds
from ${trading_base} t
join ${player_dim} d on d.player_hltv_id = t.player_hltv_id
group by d.player_hltv_id, d.player_name, d.latest_team_name
having sum(t.player_rounds) >= 10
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

```sql filtered_trading
select *
from ${trading_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and player_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql trading_summary
select
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(trade_kills) as trade_kills,
  sum(trade_kills) / nullif(sum(player_rounds), 0) as trade_kills_per_round,
  sum(trade_kills) / nullif(sum(total_kills), 0) as trade_kill_share,
  sum(time_to_trade_seconds_sum) / nullif(sum(trade_kills), 0) as avg_time_to_trade,
  sum(assists) as assists,
  sum(assists) / nullif(sum(total_kills), 0) as assists_per_kill,
  sum(assist_rounds) / nullif(sum(player_rounds), 0) as assist_round_share,
  sum(damage_dealt) / nullif(sum(total_kills), 0) as damage_per_kill,
  sum(traded_teammate_events) as traded_teammate_events,
  sum(distinct_traded_teammates) as distinct_traded_teammates
from ${filtered_trading}
```

# Player Trading Dashboard

V2 silver-derived gap: strict saved-teammate reconstruction requires silver kill/damage sequence detail and is not available in the v1 gold-backed metrics.

<Grid cols=4>
  <BigValue data={trading_summary} value=trade_kills_per_round title="Trade Kills / Round" fmt=num2 />
  <BigValue data={trading_summary} value=trade_kill_share title="Trade Kill Share" fmt=pct1 />
  <BigValue data={trading_summary} value=avg_time_to_trade title="Avg Time to Trade" fmt=num2 />
  <BigValue data={trading_summary} value=traded_teammate_events title="Traded Teammate Events" fmt=num0 />
</Grid>

<Grid cols=4>
  <BigValue data={trading_summary} value=total_kills title="Total Kills" fmt=num0 />
  <BigValue data={trading_summary} value=assists_per_kill title="Assists / Kill" fmt=num2 />
  <BigValue data={trading_summary} value=assist_round_share title="Assist-Round Share" fmt=pct1 />
  <BigValue data={trading_summary} value=damage_per_kill title="Damage / Kill" fmt=num1 />
</Grid>

```sql speed_bucket_distribution
select
  trade_speed_bucket,
  trade_kills,
  trade_kills / nullif(sum(trade_kills) over (), 0) as trade_kill_share
from (
  select 'instant' as trade_speed_bucket, sum(instant_trade_kills) as trade_kills from ${filtered_trading}
  union all
  select 'fast' as trade_speed_bucket, sum(fast_trade_kills) as trade_kills from ${filtered_trading}
  union all
  select 'late' as trade_speed_bucket, sum(late_trade_kills) as trade_kills from ${filtered_trading}
  union all
  select 'unbucketed' as trade_speed_bucket, sum(unbucketed_trade_kills) as trade_kills from ${filtered_trading}
)
where trade_kills > 0
order by
  case trade_speed_bucket
    when 'instant' then 1
    when 'fast' then 2
    when 'late' then 3
    else 4
  end
```

```sql map_breakdown
select
  map_name,
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(trade_kills) as trade_kills,
  sum(trade_kills) / nullif(sum(player_rounds), 0) as trade_kills_per_round,
  sum(trade_kills) / nullif(sum(total_kills), 0) as trade_kill_share,
  sum(time_to_trade_seconds_sum) / nullif(sum(trade_kills), 0) as avg_time_to_trade,
  sum(assists) / nullif(sum(total_kills), 0) as assists_per_kill,
  sum(damage_dealt) / nullif(sum(total_kills), 0) as damage_per_kill,
  sum(traded_teammate_events) as traded_teammate_events
from ${filtered_trading}
group by map_name
order by player_rounds desc
```

```sql side_breakdown
select
  player_side,
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(trade_kills) as trade_kills,
  sum(trade_kills) / nullif(sum(player_rounds), 0) as trade_kills_per_round,
  sum(trade_kills) / nullif(sum(total_kills), 0) as trade_kill_share,
  sum(time_to_trade_seconds_sum) / nullif(sum(trade_kills), 0) as avg_time_to_trade,
  sum(assists) / nullif(sum(total_kills), 0) as assists_per_kill,
  sum(damage_dealt) / nullif(sum(total_kills), 0) as damage_per_kill,
  sum(traded_teammate_events) as traded_teammate_events
from ${filtered_trading}
group by player_side
order by player_side
```

```sql buy_breakdown
select
  buy_type,
  sum(player_rounds) as player_rounds,
  sum(total_kills) as total_kills,
  sum(trade_kills) as trade_kills,
  sum(trade_kills) / nullif(sum(player_rounds), 0) as trade_kills_per_round,
  sum(trade_kills) / nullif(sum(total_kills), 0) as trade_kill_share,
  sum(time_to_trade_seconds_sum) / nullif(sum(trade_kills), 0) as avg_time_to_trade,
  sum(assists) / nullif(sum(total_kills), 0) as assists_per_kill,
  sum(damage_dealt) / nullif(sum(total_kills), 0) as damage_per_kill,
  sum(traded_teammate_events) as traded_teammate_events
from ${filtered_trading}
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
  sum(trade_kills) as trade_kills,
  sum(time_to_trade_seconds_sum) / nullif(sum(trade_kills), 0) as avg_time_to_trade,
  sum(traded_teammate_events) as traded_teammate_events,
  sum(assists) as assists,
  sum(damage_dealt) as damage_dealt
from ${filtered_trading}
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

## Trade Speed

<BarChart
  data={speed_bucket_distribution}
  x=trade_speed_bucket
  y=trade_kills
  title="Trade Kill Speed Distribution"
  yFmt=num0
/>

<DataTable data={speed_bucket_distribution} sort="trade_speed_bucket">
  <Column id=trade_speed_bucket title="Speed Bucket" />
  <Column id=trade_kills title="Trade Kills" fmt=num0 />
  <Column id=trade_kill_share title="Share" fmt=pct1 />
</DataTable>

## Map Profile

<BarChart
  data={map_breakdown}
  x=map_name
  y=trade_kills_per_round
  title="Trade Kills per Round by Map"
  yFmt=num2
/>

<BarChart
  data={map_breakdown}
  x=map_name
  y=avg_time_to_trade
  title="Average Time to Trade by Map"
  yFmt=num2
/>

## Side Profile

<DataTable data={side_breakdown} sort="player_side">
  <Column id=player_side title="Side" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=total_kills title="Total Kills" fmt=num0 />
  <Column id=trade_kills title="Trade Kills" fmt=num0 />
  <Column id=trade_kills_per_round title="Trade Kills / Round" fmt=num2 />
  <Column id=trade_kill_share title="Trade Kill Share" fmt=pct1 />
  <Column id=avg_time_to_trade title="Avg Time to Trade" fmt=num2 />
  <Column id=assists_per_kill title="Assists / Kill" fmt=num2 />
  <Column id=damage_per_kill title="Damage / Kill" fmt=num1 />
  <Column id=traded_teammate_events title="Traded Teammate Events" fmt=num0 />
</DataTable>

## Buy Profile

<DataTable data={buy_breakdown} sort="player_rounds desc">
  <Column id=buy_type title="Buy Type" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=total_kills title="Total Kills" fmt=num0 />
  <Column id=trade_kills title="Trade Kills" fmt=num0 />
  <Column id=trade_kills_per_round title="Trade Kills / Round" fmt=num2 />
  <Column id=trade_kill_share title="Trade Kill Share" fmt=pct1 />
  <Column id=avg_time_to_trade title="Avg Time to Trade" fmt=num2 />
  <Column id=assists_per_kill title="Assists / Kill" fmt=num2 />
  <Column id=damage_per_kill title="Damage / Kill" fmt=num1 />
  <Column id=traded_teammate_events title="Traded Teammate Events" fmt=num0 />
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
  <Column id=trade_kills title="Trade Kills" fmt=num0 />
  <Column id=avg_time_to_trade title="Avg Time to Trade" fmt=num2 />
  <Column id=traded_teammate_events title="Traded Teammate Events" fmt=num0 />
  <Column id=assists title="Assists" fmt=num0 />
  <Column id=damage_dealt title="Damage" fmt=num0 />
</DataTable>
