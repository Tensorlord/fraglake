---
title: Team Combat & Trade Coordination
---

```sql team_base
select *
from duckdb_main.team_match_summary
```

```sql team_options
select distinct
  team_hltv_id,
  team_name
from ${team_base}
where team_hltv_id > 0
  and team_name is not null
order by team_name
```

<Dropdown
  name=team_filter
  title="Team"
  data={team_options}
  value=team_hltv_id
  label=team_name
/>

<DateRange
  name=date_filter
  title="Date Range"
  data={team_base}
  dates=match_date
/>

```sql filtered_summary
select *
from ${team_base}
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql trades_raw
select *
from duckdb_main.team_trades
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql combat_raw
select *
from duckdb_main.team_round_combat
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql kpi_tiles
select
  -- trade-kill share: trade_kills / kills (from match_summary stint grain, sum then divide)
  sum(trade_kills) * 1.0 / nullif(sum(kills), 0)                    as trade_kill_share,
  -- avg time-to-trade from team_trades (per-event grain, arithmetic mean of seconds)
  (select avg(time_to_trade_seconds) from ${trades_raw}
   where time_to_trade_seconds is not null)                          as avg_time_to_trade,
  -- % fast trades = instant+fast buckets out of all counted trades
  (select
     count(*) filter (where trade_speed_bucket in ('instant','fast'))
       * 1.0 / nullif(count(*), 0)
   from ${trades_raw})                                               as pct_fast_trades,
  -- total trade events (count(*) per N2 rule)
  (select count(*) from ${trades_raw})                               as total_trades,
  -- trade efficiency precomputed rate — take weighted mean via sum(num)/sum(den) proxy
  sum(trade_kills) * 1.0 / nullif(sum(deaths), 0)                   as trade_efficiency_ratio,
  sum(kills) * 1.0 / nullif(sum(rounds_played), 0)                  as kills_per_round
from ${filtered_summary}
```

```sql trade_speed_dist
select
  trade_speed_bucket,
  count(*)                                            as trade_count,
  count(*) * 1.0 / nullif(sum(count(*)) over (), 0)  as trade_share
from ${trades_raw}
where trade_speed_bucket is not null
group by trade_speed_bucket
order by
  case trade_speed_bucket
    when 'instant' then 1
    when 'fast'    then 2
    when 'late'    then 3
    else 4
  end
```

```sql time_to_trade_dist
select
  round(time_to_trade_seconds, 1) as seconds_bucket,
  count(*)                         as trade_count
from ${trades_raw}
where time_to_trade_seconds is not null
  and time_to_trade_seconds >= 0
  and time_to_trade_seconds <= 15
group by round(time_to_trade_seconds, 1)
order by seconds_bucket
```

```sql trade_weapon_mix
select
  trade_weapon,
  count(*)                                            as trade_count,
  count(*) * 1.0 / nullif(sum(count(*)) over (), 0)  as weapon_share,
  sum(case when trade_is_headshot then 1 else 0 end) * 1.0
    / nullif(count(*), 0)                             as hs_rate
from ${trades_raw}
where trade_weapon is not null
group by trade_weapon
having count(*) >= 5
order by trade_count desc
```

```sql trade_by_side
select
  trade_killer_side,
  trade_speed_bucket,
  count(*) as trade_count
from ${trades_raw}
where trade_killer_side is not null
  and trade_speed_bucket is not null
group by trade_killer_side, trade_speed_bucket
order by trade_killer_side, trade_speed_bucket
```

```sql trade_kill_share_over_time
select
  cast(date_trunc('week', cast(match_date as date)) as date)  as week_start,
  sum(trade_kills) * 1.0 / nullif(sum(kills), 0)             as trade_kill_share,
  sum(trade_kills)                                            as trade_kills_total,
  sum(kills)                                                  as kills_total,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_in_week
from ${filtered_summary}
group by date_trunc('week', cast(match_date as date))
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 1
order by week_start
```

```sql combat_by_buy_type
select
  coalesce(buy_type, 'unknown')                              as buy_type,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar) || '-' || cast(round_num as varchar)) as rounds,
  sum(kills)                                                 as kills_total,
  sum(kills) * 1.0 / nullif(
    count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar) || '-' || cast(round_num as varchar)), 0
  )                                                          as kills_per_round,
  sum(case when round_won = true then 1 else 0 end) * 1.0
    / nullif(count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar) || '-' || cast(round_num as varchar)), 0) as round_win_rate
from ${combat_raw}
where buy_type is not null
group by coalesce(buy_type, 'unknown')
order by rounds desc
```

```sql trade_speed_by_buy_type
select
  t.trade_speed_bucket,
  coalesce(c.buy_type, 'unknown') as buy_type,
  count(*)                         as trade_count
from ${trades_raw} t
left join ${combat_raw} c
  on  t.match_id      = c.match_id
  and t.map_partition = c.map_partition
  and t.round_num     = c.round_num
where t.trade_speed_bucket is not null
  and c.buy_type is not null
group by t.trade_speed_bucket, coalesce(c.buy_type, 'unknown')
order by t.trade_speed_bucket, trade_count desc
```

# Team Combat & Trade Coordination

<Grid cols=3>
  <BigValue
    data={kpi_tiles}
    value=trade_kill_share
    title="Trade-Kill Share"
    fmt=pct1
  />
  <BigValue
    data={kpi_tiles}
    value=avg_time_to_trade
    title="Avg Time to Trade (s)"
    fmt=num1
  />
  <BigValue
    data={kpi_tiles}
    value=pct_fast_trades
    title="% Fast Trades (Instant+Fast)"
    fmt=pct1
  />
</Grid>

<Grid cols=3>
  <BigValue
    data={kpi_tiles}
    value=trade_efficiency_ratio
    title="Trade / Death Ratio"
    fmt=num2
  />
  <BigValue
    data={kpi_tiles}
    value=kills_per_round
    title="Kills per Round"
    fmt=num2
  />
  <BigValue
    data={kpi_tiles}
    value=total_trades
    title="Total Trade Events"
    fmt=num0
  />
</Grid>

## Trade-Speed Distribution

<Grid cols=2>

<BarChart
  data={trade_speed_dist}
  x=trade_speed_bucket
  y=trade_count
  title="Trade Count by Speed Bucket"
  yFmt=num0
/>

<BarChart
  data={trade_speed_dist}
  x=trade_speed_bucket
  y=trade_share
  title="Trade Share by Speed Bucket"
  yFmt=pct1
/>

</Grid>

## Time-to-Trade Distribution (0–15 s)

<BarChart
  data={time_to_trade_dist}
  x=seconds_bucket
  y=trade_count
  title="Trades by Time-to-Trade (seconds)"
  xFmt=num1
  yFmt=num0
/>

## Trade-Kill Share Over Time

<LineChart
  data={trade_kill_share_over_time}
  x=week_start
  y=trade_kill_share
  title="Weekly Trade-Kill Share"
  yFmt=pct1
  yMin=0
/>

## CT vs T Trade Speed Breakdown

<BarChart
  data={trade_by_side}
  x=trade_speed_bucket
  y=trade_count
  series=trade_killer_side
  title="Trade Speed by Killer Side (CT / T)"
  yFmt=num0
  type=grouped
/>

## Trade Weapon Mix

<DataTable data={trade_weapon_mix} sort="trade_count desc">
  <Column id=trade_weapon     title="Weapon" />
  <Column id=trade_count      title="Trades"       fmt=num0 />
  <Column id=weapon_share     title="Share"         fmt=pct1 />
  <Column id=hs_rate          title="HS Rate"       fmt=pct1 />
</DataTable>

## Combat by Buy Type

<DataTable data={combat_by_buy_type} sort="rounds desc">
  <Column id=buy_type        title="Buy Type" />
  <Column id=rounds          title="Rounds"         fmt=num0 />
  <Column id=kills_total     title="Kills"          fmt=num0 />
  <Column id=kills_per_round title="Kills / Round"  fmt=num2 />
  <Column id=round_win_rate  title="Round Win %"    fmt=pct1 />
</DataTable>

## Trade Speed by Buy Type

<BarChart
  data={trade_speed_by_buy_type}
  x=buy_type
  y=trade_count
  series=trade_speed_bucket
  title="Trade Speed Distribution by Buy Type"
  yFmt=num0
  type=stacked
/>
