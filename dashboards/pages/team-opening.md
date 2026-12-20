---
title: Team Opening Duels
---

```sql od_base
select *
from duckdb_main.opening_duels
```

```sql tms_base
select *
from duckdb_main.team_match_summary
```

```sql team_options
select distinct
  team_hltv_id,
  team_name
from ${tms_base}
where team_hltv_id > 0
  and team_name is not null
order by team_name
```

<DateRange
  name=date_filter
  title="Date Range"
  data={tms_base}
  dates=match_date
/>

<Dropdown
  name=team_filter
  title="Team"
  data={team_options}
  value=team_hltv_id
  label=team_name
/>

```sql od_filtered
-- Union killer rows (win for selected team) and victim rows (loss for selected team)
-- within the date/team filters applied to the opening_duels source.
select
  match_id,
  map_partition,
  round_num,
  match_date,
  map_name,
  event_name,
  opening_killer_side      as side,
  opening_weapon,
  opening_weapon_class,
  opening_kill_round_time_from_freeze_end as timing_sec,
  1                        as is_win,
  round_won
from ${od_base}
where killer_team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date

union all

select
  match_id,
  map_partition,
  round_num,
  match_date,
  map_name,
  event_name,
  opening_victim_side      as side,
  opening_weapon,
  opening_weapon_class,
  opening_kill_round_time_from_freeze_end as timing_sec,
  0                        as is_win,
  -- victim team loses the round when killer team wins
  case when round_won = 1 then 0 else 1 end as round_won
from ${od_base}
where victim_team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql tms_filtered
select *
from ${tms_base}
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql kpi_opening
select
  count(*)                                                              as total_duels,
  sum(is_win) * 1.0 / nullif(count(*), 0)                              as opening_win_pct,
  sum(case when side = 'CT' then is_win else 0 end) * 1.0
    / nullif(sum(case when side = 'CT' then 1 else 0 end), 0)          as ct_win_pct,
  sum(case when side = 'T'  then is_win else 0 end) * 1.0
    / nullif(sum(case when side = 'T'  then 1 else 0 end), 0)          as t_win_pct
from ${od_filtered}
```

```sql kpi_conversion
select
  sum(rounds_won_after_opening_kill) * 1.0
    / nullif(sum(opening_kills), 0)  as win_after_opener_pct,
  sum(opening_kills)                 as opening_kills_total
from ${tms_filtered}
```

```sql side_breakdown
select
  side,
  count(*)                                         as duels,
  sum(is_win) * 1.0 / nullif(count(*), 0)          as win_pct
from ${od_filtered}
where side in ('CT', 'T')
group by side
order by side
```

```sql weapon_mix
select
  opening_weapon_class,
  opening_weapon,
  count(*)                                         as duels,
  sum(is_win)                                      as wins,
  sum(is_win) * 1.0 / nullif(count(*), 0)          as win_pct
from ${od_filtered}
where opening_weapon is not null
group by opening_weapon_class, opening_weapon
having count(*) >= 5
order by duels desc
```

```sql weapon_class_mix
select
  coalesce(opening_weapon_class, 'unknown')        as weapon_class,
  count(*)                                         as duels,
  sum(is_win) * 1.0 / nullif(count(*), 0)          as win_pct
from ${od_filtered}
group by opening_weapon_class
order by duels desc
```

```sql timing_buckets
select
  case
    when timing_sec < 5  then '0–5 s'
    when timing_sec < 10 then '5–10 s'
    when timing_sec < 15 then '10–15 s'
    when timing_sec < 20 then '15–20 s'
    when timing_sec < 30 then '20–30 s'
    else                      '30 s+'
  end                                              as timing_bucket,
  case
    when timing_sec < 5  then 1
    when timing_sec < 10 then 2
    when timing_sec < 15 then 3
    when timing_sec < 20 then 4
    when timing_sec < 30 then 5
    else                      6
  end                                              as bucket_order,
  count(*)                                         as duels,
  sum(is_win) * 1.0 / nullif(count(*), 0)          as win_pct
from ${od_filtered}
where timing_sec is not null
group by 1, 2
order by bucket_order
```

```sql map_breakdown
select
  map_name,
  count(*)                                         as duels,
  sum(is_win) * 1.0 / nullif(count(*), 0)          as win_pct,
  sum(case when side = 'CT' then is_win else 0 end) * 1.0
    / nullif(sum(case when side = 'CT' then 1 else 0 end), 0) as ct_win_pct,
  sum(case when side = 'T'  then is_win else 0 end) * 1.0
    / nullif(sum(case when side = 'T'  then 1 else 0 end), 0) as t_win_pct
from ${od_filtered}
where map_name is not null
group by map_name
having count(*) >= 10
order by duels desc
```

# Team Opening Duels

## Key Metrics

<Grid cols=3>
  <BigValue data={kpi_opening} value=opening_win_pct title="Opening Win %" fmt=pct1 />
  <BigValue data={kpi_opening} value=ct_win_pct title="Opening Win % (CT)" fmt=pct1 />
  <BigValue data={kpi_opening} value=t_win_pct title="Opening Win % (T)" fmt=pct1 />
</Grid>

<Grid cols=3>
  <BigValue data={kpi_conversion} value=win_after_opener_pct title="Win After Opener %" fmt=pct1 />
  <BigValue data={kpi_opening} value=total_duels title="Opening Attempts" fmt=num0 />
  <BigValue data={kpi_conversion} value=opening_kills_total title="Opening Kills (as Killer)" fmt=num0 />
</Grid>

## Opening Win % by Side

<BarChart
  data={side_breakdown}
  x=side
  y=win_pct
  title="Opening Win % — CT vs T"
  yFmt=pct1
  yMin=0
  yMax=1
  labels=true
/>

## Opening Kill Timing Distribution

<BarChart
  data={timing_buckets}
  x=timing_bucket
  y=duels
  title="Opening Kill Timing (seconds from freeze end)"
  yFmt=num0
  labels=true
/>

## Opening Win % by Timing Bucket

<BarChart
  data={timing_buckets}
  x=timing_bucket
  y=win_pct
  title="Opening Win % by Timing Window"
  yFmt=pct1
  yMin=0
  yMax=1
  labels=true
/>

## Opening Weapon Class Mix

<BarChart
  data={weapon_class_mix}
  x=weapon_class
  y=duels
  title="Opening Duels by Weapon Class"
  yFmt=num0
  labels=true
/>

## Opening Weapon Detail

<DataTable data={weapon_mix} sort="duels desc">
  <Column id=opening_weapon_class title="Class" />
  <Column id=opening_weapon title="Weapon" />
  <Column id=duels title="Duels" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
</DataTable>

## Per-Map Breakdown

<DataTable data={map_breakdown} sort="duels desc">
  <Column id=map_name title="Map" />
  <Column id=duels title="Duels" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
  <Column id=ct_win_pct title="CT Win %" fmt=pct1 />
  <Column id=t_win_pct title="T Win %" fmt=pct1 />
</DataTable>
