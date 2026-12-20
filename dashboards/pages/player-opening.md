---
title: Player Opening Dashboard
---

```sql opening_base
select *
from duckdb_main.player_opening
```

```sql opening_weapon_mix_base
select *
from duckdb_main.player_opening_weapon_mix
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
  sum(o.player_rounds) as player_rounds
from ${opening_base} o
join ${player_dim} d on d.player_hltv_id = o.player_hltv_id
group by d.player_hltv_id, d.player_name, d.latest_team_name
having sum(o.player_rounds) >= 10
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

```sql filtered_opening
select *
from ${opening_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and player_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql filtered_opening_weapon_mix
select *
from ${opening_weapon_mix_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name in ${inputs.map_filter.value}
  and team_hltv_id in ${inputs.team_filter.value}
  and player_hltv_id = ${inputs.player_filter.value}
  and player_side in ${inputs.side_filter.value}
  and half_number in ${inputs.half_filter.value}
  and buy_type in ${inputs.buy_filter.value}
```

```sql opening_summary
select
  sum(player_rounds) as player_rounds,
  sum(opening_kills) as opening_kills,
  sum(opening_deaths) as opening_deaths,
  sum(opening_attempts) as opening_attempts,
  sum(opening_kills) / nullif(sum(player_rounds), 0) as opening_kills_per_round,
  sum(opening_deaths) / nullif(sum(player_rounds), 0) as opening_deaths_per_round,
  sum(opening_attempts) / nullif(sum(player_rounds), 0) as opening_attempt_rate,
  sum(opening_kills) / nullif(sum(opening_attempts), 0) as opening_success_rate,
  sum(opening_kill_round_wins) / nullif(sum(opening_kill_outcome_rounds), 0) as win_pct_after_opening_kill,
  sum(opening_attempt_timing_seconds_sum) / nullif(sum(opening_attempt_timing_samples), 0) as avg_opening_attempt_time,
  sum(opening_kill_timing_seconds_sum) / nullif(sum(opening_kill_timing_samples), 0) as avg_opening_kill_time
from ${filtered_opening}
```

# Player Opening Dashboard

V2 silver-derived gap: attacks-per-round and movement-based aggression require silver player state data and are unavailable in the v1 gold-backed metrics.

<Grid cols=4>
  <BigValue data={opening_summary} value=opening_kills_per_round title="Opening Kills / Round" fmt=num2 />
  <BigValue data={opening_summary} value=opening_deaths_per_round title="Opening Deaths / Round" fmt=num2 />
  <BigValue data={opening_summary} value=opening_attempt_rate title="Opening Attempt Rate" fmt=pct1 />
  <BigValue data={opening_summary} value=opening_success_rate title="Opening Success Rate" fmt=pct1 />
</Grid>

<Grid cols=4>
  <BigValue data={opening_summary} value=win_pct_after_opening_kill title="Win % After Opening Kill" fmt=pct1 />
  <BigValue data={opening_summary} value=avg_opening_attempt_time title="Avg Opening Timing" fmt=num2 />
  <BigValue data={opening_summary} value=opening_attempts title="Opening Attempts" fmt=num0 />
  <BigValue data={opening_summary} value=player_rounds title="Rounds Played" fmt=num0 />
</Grid>

```sql weapon_mix
select
  opening_weapon_class,
  sum(opening_duels) as opening_kills,
  sum(opening_duels) / nullif(sum(sum(opening_duels)) over (), 0) as opening_kill_share,
  sum(opening_headshots) / nullif(sum(opening_duels), 0) as opening_headshot_pct
from ${filtered_opening_weapon_mix}
where opening_duel_role = 'opening_kill'
group by opening_weapon_class
having sum(opening_duels) > 0
order by opening_kills desc
```

```sql timing_distribution
select
  opening_timing_bucket,
  min(opening_timing_bucket_sort) as opening_timing_bucket_sort,
  sum(opening_duels) as opening_attempts,
  sum(opening_duels) / nullif(sum(sum(opening_duels)) over (), 0) as opening_attempt_share,
  sum(opening_timing_seconds_sum) / nullif(sum(opening_timing_samples), 0) as avg_opening_time
from ${filtered_opening_weapon_mix}
group by opening_timing_bucket
having sum(opening_duels) > 0
order by opening_timing_bucket_sort
```

```sql map_breakdown
select
  map_name,
  sum(player_rounds) as player_rounds,
  sum(opening_kills) as opening_kills,
  sum(opening_deaths) as opening_deaths,
  sum(opening_attempts) as opening_attempts,
  sum(opening_kills) / nullif(sum(player_rounds), 0) as opening_kills_per_round,
  sum(opening_deaths) / nullif(sum(player_rounds), 0) as opening_deaths_per_round,
  sum(opening_attempts) / nullif(sum(player_rounds), 0) as opening_attempt_rate,
  sum(opening_kills) / nullif(sum(opening_attempts), 0) as opening_success_rate,
  sum(opening_kill_round_wins) / nullif(sum(opening_kill_outcome_rounds), 0) as win_pct_after_opening_kill,
  sum(opening_attempt_timing_seconds_sum) / nullif(sum(opening_attempt_timing_samples), 0) as avg_opening_attempt_time
from ${filtered_opening}
group by map_name
order by player_rounds desc
```

```sql side_breakdown
select
  player_side,
  sum(player_rounds) as player_rounds,
  sum(opening_kills) as opening_kills,
  sum(opening_deaths) as opening_deaths,
  sum(opening_attempts) as opening_attempts,
  sum(opening_kills) / nullif(sum(player_rounds), 0) as opening_kills_per_round,
  sum(opening_deaths) / nullif(sum(player_rounds), 0) as opening_deaths_per_round,
  sum(opening_attempts) / nullif(sum(player_rounds), 0) as opening_attempt_rate,
  sum(opening_kills) / nullif(sum(opening_attempts), 0) as opening_success_rate,
  sum(opening_kill_round_wins) / nullif(sum(opening_kill_outcome_rounds), 0) as win_pct_after_opening_kill,
  sum(opening_attempt_timing_seconds_sum) / nullif(sum(opening_attempt_timing_samples), 0) as avg_opening_attempt_time
from ${filtered_opening}
group by player_side
order by player_side
```

```sql buy_breakdown
select
  buy_type,
  sum(player_rounds) as player_rounds,
  sum(opening_kills) as opening_kills,
  sum(opening_deaths) as opening_deaths,
  sum(opening_attempts) as opening_attempts,
  sum(opening_kills) / nullif(sum(player_rounds), 0) as opening_kills_per_round,
  sum(opening_deaths) / nullif(sum(player_rounds), 0) as opening_deaths_per_round,
  sum(opening_attempts) / nullif(sum(player_rounds), 0) as opening_attempt_rate,
  sum(opening_kills) / nullif(sum(opening_attempts), 0) as opening_success_rate,
  sum(opening_kill_round_wins) / nullif(sum(opening_kill_outcome_rounds), 0) as win_pct_after_opening_kill,
  sum(opening_attempt_timing_seconds_sum) / nullif(sum(opening_attempt_timing_samples), 0) as avg_opening_attempt_time
from ${filtered_opening}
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
  sum(opening_kills) as opening_kills,
  sum(opening_deaths) as opening_deaths,
  sum(opening_attempts) as opening_attempts,
  sum(opening_kills) / nullif(sum(opening_attempts), 0) as opening_success_rate,
  sum(opening_kill_round_wins) / nullif(sum(opening_kill_outcome_rounds), 0) as win_pct_after_opening_kill,
  sum(opening_attempt_timing_seconds_sum) / nullif(sum(opening_attempt_timing_samples), 0) as avg_opening_attempt_time
from ${filtered_opening}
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

## Opening Weapon Mix

<BarChart
  data={weapon_mix}
  x=opening_weapon_class
  y=opening_kills
  title="Opening Kill Weapon Mix"
  yFmt=num0
/>

<DataTable data={weapon_mix} sort="opening_kills desc">
  <Column id=opening_weapon_class title="Weapon Class" />
  <Column id=opening_kills title="Opening Kills" fmt=num0 />
  <Column id=opening_kill_share title="Share" fmt=pct1 />
  <Column id=opening_headshot_pct title="Headshot %" fmt=pct1 />
</DataTable>

## Opening Timing

<BarChart
  data={timing_distribution}
  x=opening_timing_bucket
  y=opening_attempts
  title="Opening Duel Timing from Freeze End"
  yFmt=num0
/>

<DataTable data={timing_distribution} sort="opening_timing_bucket_sort">
  <Column id=opening_timing_bucket title="Timing Bucket" />
  <Column id=opening_attempts title="Opening Attempts" fmt=num0 />
  <Column id=opening_attempt_share title="Share" fmt=pct1 />
  <Column id=avg_opening_time title="Avg Timing" fmt=num2 />
</DataTable>

## Map Profile

<BarChart
  data={map_breakdown}
  x=map_name
  y=opening_attempt_rate
  title="Opening Attempt Rate by Map"
  yFmt=pct1
/>

<BarChart
  data={map_breakdown}
  x=map_name
  y=opening_success_rate
  title="Opening Success Rate by Map"
  yFmt=pct1
/>

## Side Profile

<DataTable data={side_breakdown} sort="player_side">
  <Column id=player_side title="Side" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=opening_kills title="Opening Kills" fmt=num0 />
  <Column id=opening_deaths title="Opening Deaths" fmt=num0 />
  <Column id=opening_attempts title="Opening Attempts" fmt=num0 />
  <Column id=opening_kills_per_round title="Opening Kills / Round" fmt=num2 />
  <Column id=opening_deaths_per_round title="Opening Deaths / Round" fmt=num2 />
  <Column id=opening_attempt_rate title="Opening Attempt Rate" fmt=pct1 />
  <Column id=opening_success_rate title="Opening Success Rate" fmt=pct1 />
  <Column id=win_pct_after_opening_kill title="Win % After Opening Kill" fmt=pct1 />
  <Column id=avg_opening_attempt_time title="Avg Opening Timing" fmt=num2 />
</DataTable>

## Buy Profile

<DataTable data={buy_breakdown} sort="player_rounds desc">
  <Column id=buy_type title="Buy Type" />
  <Column id=player_rounds title="Rounds Played" fmt=num0 />
  <Column id=opening_kills title="Opening Kills" fmt=num0 />
  <Column id=opening_deaths title="Opening Deaths" fmt=num0 />
  <Column id=opening_attempts title="Opening Attempts" fmt=num0 />
  <Column id=opening_kills_per_round title="Opening Kills / Round" fmt=num2 />
  <Column id=opening_deaths_per_round title="Opening Deaths / Round" fmt=num2 />
  <Column id=opening_attempt_rate title="Opening Attempt Rate" fmt=pct1 />
  <Column id=opening_success_rate title="Opening Success Rate" fmt=pct1 />
  <Column id=win_pct_after_opening_kill title="Win % After Opening Kill" fmt=pct1 />
  <Column id=avg_opening_attempt_time title="Avg Opening Timing" fmt=num2 />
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
  <Column id=opening_kills title="Opening Kills" fmt=num0 />
  <Column id=opening_deaths title="Opening Deaths" fmt=num0 />
  <Column id=opening_attempts title="Opening Attempts" fmt=num0 />
  <Column id=opening_success_rate title="Opening Success Rate" fmt=pct1 />
  <Column id=win_pct_after_opening_kill title="Win % After Opening Kill" fmt=pct1 />
  <Column id=avg_opening_attempt_time title="Avg Opening Timing" fmt=num2 />
</DataTable>
