---
title: Team Economy
---

```sql econ_base
select *
from duckdb_main.team_round_economy
```

```sql team_options
select distinct
  team_hltv_id,
  team_name
from ${econ_base}
where team_hltv_id > 0
  and team_name is not null
order by team_name
```

<DateRange
  name=date_filter
  title="Date Range"
  data={econ_base}
  dates=match_date
/>

<Dropdown
  name=team_filter
  title="Team"
  data={team_options}
  value=team_hltv_id
  label=team_name
/>

```sql filtered_econ
select *
from ${econ_base}
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql kpi_summary
select
  sum(round_won) * 1.0 / nullif(count(*), 0)                                             as overall_win_rate,
  sum(case when coalesce(buy_type,'unknown') = 'full'  then round_won else 0 end) * 1.0
    / nullif(sum(case when coalesce(buy_type,'unknown') = 'full'  then 1 else 0 end), 0)  as full_win_rate,
  sum(case when coalesce(buy_type,'unknown') = 'eco'   then round_won else 0 end) * 1.0
    / nullif(sum(case when coalesce(buy_type,'unknown') = 'eco'   then 1 else 0 end), 0)  as eco_win_rate,
  count(buy_type) * 1.0 / nullif(count(*), 0)                                            as buy_type_coverage
from ${filtered_econ}
```

```sql buy_type_distribution
select
  coalesce(buy_type, 'unknown') as buy_type_label,
  count(*) as rounds
from ${filtered_econ}
group by coalesce(buy_type, 'unknown')
order by rounds desc
```

```sql win_rate_by_buy_type
select
  coalesce(buy_type, 'unknown') as buy_type_label,
  count(*) as rounds,
  sum(round_won) * 1.0 / nullif(count(*), 0) as win_rate
from ${filtered_econ}
group by coalesce(buy_type, 'unknown')
having count(*) >= 1
order by win_rate desc
```

```sql force_roi
select
  coalesce(buy_type, 'unknown') as buy_type_label,
  sum(round_won) * 1.0 / nullif(count(*), 0)                                       as win_rate,
  avg(freeze_end_equipment_value)                                                   as avg_equip_value,
  avg(freeze_start_money - freeze_end_money)                                         as avg_spend,
  avg(case when round_won = 1 then freeze_end_equipment_value else null end)        as avg_equip_win,
  avg(case when round_won = 0 then freeze_end_equipment_value else null end)        as avg_equip_loss,
  count(*) as rounds
from ${filtered_econ}
where coalesce(buy_type,'unknown') in ('force', 'eco', 'full', 'unknown')
group by coalesce(buy_type, 'unknown')
having count(*) >= 1
order by avg_spend desc
```

```sql save_discipline
select
  coalesce(buy_type, 'unknown') as buy_type_label,
  avg(freeze_start_money)       as avg_start_money,
  avg(freeze_end_money)         as avg_end_money,
  avg(freeze_start_money - freeze_end_money) as avg_spend_in_freeze,
  count(*) as rounds
from ${filtered_econ}
group by coalesce(buy_type, 'unknown')
having count(*) >= 1
order by avg_start_money desc
```

```sql spend_over_time
select
  cast(date_trunc('week', cast(match_date as date)) as date) as week_start,
  avg(freeze_start_money - freeze_end_money) as avg_spend,
  avg(freeze_start_money)         as avg_start_money,
  avg(freeze_end_money)           as avg_end_money,
  avg(freeze_end_equipment_value) as avg_equip_value,
  count(*) as rounds
from ${filtered_econ}
group by date_trunc('week', cast(match_date as date))
having count(*) >= 1
order by week_start
```

```sql buy_vs_opp_matrix
select
  coalesce(buy_type, 'unknown')     as buy_type_label,
  coalesce(opp_buy_type, 'unknown') as opp_buy_type_label,
  count(*)                           as rounds,
  sum(round_won) * 1.0 / nullif(count(*), 0) as win_rate
from ${filtered_econ}
group by
  coalesce(buy_type, 'unknown'),
  coalesce(opp_buy_type, 'unknown')
having count(*) >= 1
order by buy_type_label, opp_buy_type_label
```

# Team Economy

<Grid cols=4>
  <BigValue data={kpi_summary} value=overall_win_rate  title="Overall Round Win %"   fmt=pct1 />
  <BigValue data={kpi_summary} value=full_win_rate     title="Full-Buy Win %"         fmt=pct1 />
  <BigValue data={kpi_summary} value=eco_win_rate      title="Eco Win %"              fmt=pct1 />
  <BigValue data={kpi_summary} value=buy_type_coverage title="Buy-Type Coverage %"    fmt=pct1 />
</Grid>

> **Coverage note:** buy_type is NULL for ~8% of rounds (concentrated Apr 1–13 2026 — upstream economy-model gap). The coverage tile above reflects the real fill rate; `unknown` buckets below include those rounds.

## Buy-Type Distribution

<BarChart
  data={buy_type_distribution}
  x=buy_type_label
  y=rounds
  title="Rounds by Buy Type"
  yFmt=num0
/>

## Win % by Buy Type

<BarChart
  data={win_rate_by_buy_type}
  x=buy_type_label
  y=win_rate
  title="Round Win Rate by Buy Type"
  yFmt=pct1
  yMin=0
  yMax=1
/>

## Force-Buy ROI

<DataTable data={force_roi} sort="avg_spend desc">
  <Column id=buy_type_label    title="Buy Type" />
  <Column id=rounds            title="Rounds"       fmt=num0 />
  <Column id=win_rate          title="Win %"         fmt=pct1 />
  <Column id=avg_spend         title="Avg Spend ($)" fmt=num0 />
  <Column id=avg_equip_value   title="Avg Equip ($)" fmt=num0 />
  <Column id=avg_equip_win     title="Avg Equip (W)" fmt=num0 />
  <Column id=avg_equip_loss    title="Avg Equip (L)" fmt=num0 />
</DataTable>

## Save Discipline — Start vs End Money

<DataTable data={save_discipline} sort="avg_start_money desc">
  <Column id=buy_type_label      title="Buy Type" />
  <Column id=rounds              title="Rounds"           fmt=num0 />
  <Column id=avg_start_money     title="Avg Start ($)"    fmt=num0 />
  <Column id=avg_end_money       title="Avg End ($)"      fmt=num0 />
  <Column id=avg_spend_in_freeze title="Avg Freeze Spend" fmt=num0 />
</DataTable>

## Spend Over Time

<LineChart
  data={spend_over_time}
  x=week_start
  y={["avg_spend", "avg_equip_value", "avg_start_money", "avg_end_money"]}
  title="Weekly Economy: Spend & Money (avg per round)"
  yFmt=num0
/>

## Team Buy × Opponent Buy Matrix

<DataTable data={buy_vs_opp_matrix} sort="buy_type_label asc">
  <Column id=buy_type_label     title="Own Buy Type" />
  <Column id=opp_buy_type_label title="Opp Buy Type" />
  <Column id=rounds             title="Rounds"   fmt=num0 />
  <Column id=win_rate           title="Win %"     fmt=pct1 />
</DataTable>
