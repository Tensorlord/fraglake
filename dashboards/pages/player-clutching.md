---
title: Player Clutching Dashboard
---

```sql clutching_base
select *
from duckdb_main.player_clutching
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
  sum(c.player_rounds) as player_rounds,
  sum(c.clutch_opportunities) as clutch_opportunities
from ${clutching_base} c
join ${player_dim} d on d.player_hltv_id = c.player_hltv_id
group by d.player_hltv_id, d.player_name, d.latest_team_name
having sum(c.player_rounds) >= 10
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

```sql filtered_clutching
select *
from ${clutching_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and player_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql clutching_summary
select
  sum(player_rounds) as player_rounds,
  sum(clutch_opportunities) as clutch_opportunities,
  sum(clutch_wins) as clutch_wins,
  sum(clutch_wins) / nullif(sum(clutch_opportunities), 0) as clutch_win_pct,
  sum(clutch_1v1_wins) / nullif(sum(clutch_1v1_attempts), 0) as clutch_1v1_win_pct,
  sum(clutch_1v2_wins + clutch_1v3_wins + clutch_1v4_wins + clutch_1v5_wins)
    / nullif(sum(clutch_1v2_attempts + clutch_1v3_attempts + clutch_1v4_attempts + clutch_1v5_attempts), 0) as clutch_1vx_win_pct,
  sum(weighted_clutch_points) / nullif(sum(player_rounds), 0) as weighted_clutch_points_per_round,
  sum(clutch_opportunities) / nullif(sum(player_rounds), 0) as last_alive_pct,
  sum(clutch_1v1_attempts) as clutch_1v1_attempts,
  sum(clutch_1v1_wins) as clutch_1v1_wins,
  sum(clutch_1v2_attempts) as clutch_1v2_attempts,
  sum(clutch_1v2_wins) as clutch_1v2_wins,
  sum(clutch_1v3_attempts) as clutch_1v3_attempts,
  sum(clutch_1v3_wins) as clutch_1v3_wins,
  sum(clutch_1v4_attempts) as clutch_1v4_attempts,
  sum(clutch_1v4_wins) as clutch_1v4_wins,
  sum(clutch_1v5_attempts) as clutch_1v5_attempts,
  sum(clutch_1v5_wins) as clutch_1v5_wins
from ${filtered_clutching}
```

# Player Clutching Dashboard

V2 silver-derived gap: exact time-alive and true save detection require silver event/state detail and are unavailable in the v1 gold-backed metrics. Last-alive percentage is represented as gold clutch opportunities divided by player rounds.

<Grid cols=4>
  <BigValue data={clutching_summary} value=clutch_opportunities title="Clutch Opportunities" fmt=num0 />
  <BigValue data={clutching_summary} value=clutch_wins title="Clutch Wins" fmt=num0 />
  <BigValue data={clutching_summary} value=clutch_win_pct title="Clutch Win %" fmt=pct1 />
  <BigValue data={clutching_summary} value=last_alive_pct title="Last-Alive %" fmt=pct1 />
</Grid>

<Grid cols=4>
  <BigValue data={clutching_summary} value=clutch_1v1_win_pct title="1v1 Win %" fmt=pct1 />
  <BigValue data={clutching_summary} value=clutch_1vx_win_pct title="1vX Win %" fmt=pct1 />
  <BigValue data={clutching_summary} value=weighted_clutch_points_per_round title="Weighted Clutch Points / Round" fmt=num2 />
  <BigValue data={clutching_summary} value=player_rounds title="Rounds Played" fmt=num0 />
</Grid>

```sql clutch_bucket_distribution
select
  clutch_state,
  clutch_state_sort,
  attempts,
  wins,
  wins / nullif(attempts, 0) as win_pct,
  attempts / nullif(sum(attempts) over (), 0) as opportunity_share
from (
  select '1v1' as clutch_state, 1 as clutch_state_sort, sum(clutch_1v1_attempts) as attempts, sum(clutch_1v1_wins) as wins from ${filtered_clutching}
  union all
  select '1v2' as clutch_state, 2 as clutch_state_sort, sum(clutch_1v2_attempts) as attempts, sum(clutch_1v2_wins) as wins from ${filtered_clutching}
  union all
  select '1v3' as clutch_state, 3 as clutch_state_sort, sum(clutch_1v3_attempts) as attempts, sum(clutch_1v3_wins) as wins from ${filtered_clutching}
  union all
  select '1v4' as clutch_state, 4 as clutch_state_sort, sum(clutch_1v4_attempts) as attempts, sum(clutch_1v4_wins) as wins from ${filtered_clutching}
  union all
  select '1v5' as clutch_state, 5 as clutch_state_sort, sum(clutch_1v5_attempts) as attempts, sum(clutch_1v5_wins) as wins from ${filtered_clutching}
)
where attempts > 0
order by clutch_state_sort
```

```sql map_breakdown
select
  map_name,
  sum(player_rounds) as player_rounds,
  sum(clutch_opportunities) as clutch_opportunities,
  sum(clutch_wins) as clutch_wins,
  sum(clutch_wins) / nullif(sum(clutch_opportunities), 0) as clutch_win_pct,
  sum(clutch_1v1_wins) / nullif(sum(clutch_1v1_attempts), 0) as clutch_1v1_win_pct,
  sum(clutch_1v2_wins + clutch_1v3_wins + clutch_1v4_wins + clutch_1v5_wins)
    / nullif(sum(clutch_1v2_attempts + clutch_1v3_attempts + clutch_1v4_attempts + clutch_1v5_attempts), 0) as clutch_1vx_win_pct,
  sum(weighted_clutch_points) / nullif(sum(player_rounds), 0) as weighted_clutch_points_per_round,
  sum(clutch_opportunities) / nullif(sum(player_rounds), 0) as last_alive_pct
from ${filtered_clutching}
group by map_name
order by player_rounds desc
```

```sql side_breakdown
select
  player_side,
  sum(player_rounds) as player_rounds,
  sum(clutch_opportunities) as clutch_opportunities,
  sum(clutch_wins) as clutch_wins,
  sum(clutch_wins) / nullif(sum(clutch_opportunities), 0) as clutch_win_pct,
  sum(clutch_1v1_wins) / nullif(sum(clutch_1v1_attempts), 0) as clutch_1v1_win_pct,
  sum(clutch_1v2_wins + clutch_1v3_wins + clutch_1v4_wins + clutch_1v5_wins)
    / nullif(sum(clutch_1v2_attempts + clutch_1v3_attempts + clutch_1v4_attempts + clutch_1v5_attempts), 0) as clutch_1vx_win_pct,
  sum(weighted_clutch_points) / nullif(sum(player_rounds), 0) as weighted_clutch_points_per_round,
  sum(clutch_opportunities) / nullif(sum(player_rounds), 0) as last_alive_pct
from ${filtered_clutching}
group by player_side
order by player_side
```

```sql buy_breakdown
select
  buy_type,
  sum(player_rounds) as player_rounds,
  sum(clutch_opportunities) as clutch_opportunities,
  sum(clutch_wins) as clutch_wins,
  sum(clutch_wins) / nullif(sum(clutch_opportunities), 0) as clutch_win_pct,
  sum(clutch_1v1_wins) / nullif(sum(clutch_1v1_attempts), 0) as clutch_1v1_win_pct,
  sum(clutch_1v2_wins + clutch_1v3_wins + clutch_1v4_wins + clutch_1v5_wins)
    / nullif(sum(clutch_1v2_attempts + clutch_1v3_attempts + clutch_1v4_attempts + clutch_1v5_attempts), 0) as clutch_1vx_win_pct,
  sum(weighted_clutch_points) / nullif(sum(player_rounds), 0) as weighted_clutch_points_per_round,
  sum(clutch_opportunities) / nullif(sum(player_rounds), 0) as last_alive_pct
from ${filtered_clutching}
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
  sum(clutch_opportunities) as clutch_opportunities,
  sum(clutch_wins) as clutch_wins,
  sum(clutch_wins) / nullif(sum(clutch_opportunities), 0) as clutch_win_pct,
  sum(clutch_1v1_attempts) as clutch_1v1_attempts,
  sum(clutch_1v1_wins) as clutch_1v1_wins,
  sum(clutch_1v2_attempts) as clutch_1v2_attempts,
  sum(clutch_1v2_wins) as clutch_1v2_wins,
  sum(clutch_1v3_attempts) as clutch_1v3_attempts,
  sum(clutch_1v3_wins) as clutch_1v3_wins,
  sum(clutch_1v4_attempts) as clutch_1v4_attempts,
  sum(clutch_1v4_wins) as clutch_1v4_wins,
  sum(clutch_1v5_attempts) as clutch_1v5_attempts,
  sum(clutch_1v5_wins) as clutch_1v5_wins
from ${filtered_clutching}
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

## 1vX State

<BarChart
  data={clutch_bucket_distribution}
  x=clutch_state
  y=attempts
  series=clutch_state
  title="Clutch Opportunities by State"
  yFmt=num0
/>

<DataTable data={clutch_bucket_distribution} sort="clutch_state_sort">
  <Column id=clutch_state title="State" />
  <Column id=attempts title="Attempts" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
  <Column id=opportunity_share title="Opportunity Share" fmt=pct1 />
</DataTable>

## Map Profile

<BarChart
  data={map_breakdown}
  x=map_name
  y=clutch_opportunities
  title="Clutch Opportunities by Map"
  yFmt=num0
/>

<BarChart
  data={map_breakdown}
  x=map_name
  y=clutch_win_pct
  title="Clutch Win % by Map"
  yFmt=pct1
/>

## Side Profile

<DataTable data={side_breakdown} sort="player_side">
  <Column id=player_side title="Side" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=clutch_opportunities title="Clutch Opportunities" fmt=num0 />
  <Column id=clutch_wins title="Clutch Wins" fmt=num0 />
  <Column id=clutch_win_pct title="Clutch Win %" fmt=pct1 />
  <Column id=clutch_1v1_win_pct title="1v1 Win %" fmt=pct1 />
  <Column id=clutch_1vx_win_pct title="1vX Win %" fmt=pct1 />
  <Column id=weighted_clutch_points_per_round title="Weighted Points / Round" fmt=num2 />
  <Column id=last_alive_pct title="Last-Alive %" fmt=pct1 />
</DataTable>

## Buy Profile

<DataTable data={buy_breakdown} sort="player_rounds desc">
  <Column id=buy_type title="Buy Type" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=clutch_opportunities title="Clutch Opportunities" fmt=num0 />
  <Column id=clutch_wins title="Clutch Wins" fmt=num0 />
  <Column id=clutch_win_pct title="Clutch Win %" fmt=pct1 />
  <Column id=clutch_1v1_win_pct title="1v1 Win %" fmt=pct1 />
  <Column id=clutch_1vx_win_pct title="1vX Win %" fmt=pct1 />
  <Column id=weighted_clutch_points_per_round title="Weighted Points / Round" fmt=num2 />
  <Column id=last_alive_pct title="Last-Alive %" fmt=pct1 />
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
  <Column id=clutch_opportunities title="Clutch Opportunities" fmt=num0 />
  <Column id=clutch_wins title="Clutch Wins" fmt=num0 />
  <Column id=clutch_win_pct title="Clutch Win %" fmt=pct1 />
  <Column id=clutch_1v1_attempts title="1v1 Attempts" fmt=num0 />
  <Column id=clutch_1v1_wins title="1v1 Wins" fmt=num0 />
  <Column id=clutch_1v2_attempts title="1v2 Attempts" fmt=num0 />
  <Column id=clutch_1v2_wins title="1v2 Wins" fmt=num0 />
  <Column id=clutch_1v3_attempts title="1v3 Attempts" fmt=num0 />
  <Column id=clutch_1v3_wins title="1v3 Wins" fmt=num0 />
  <Column id=clutch_1v4_attempts title="1v4 Attempts" fmt=num0 />
  <Column id=clutch_1v4_wins title="1v4 Wins" fmt=num0 />
  <Column id=clutch_1v5_attempts title="1v5 Attempts" fmt=num0 />
  <Column id=clutch_1v5_wins title="1v5 Wins" fmt=num0 />
</DataTable>
