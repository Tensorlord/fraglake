---
title: Player Economy
---

```sql base
select *
from duckdb_main.player_round_economy
```

```sql player_options
select distinct
  player_steam_id,
  player_name
from ${base}
where player_steam_id is not null
  and player_name is not null
order by player_name
```

<DateRange
  name=date_filter
  title="Date Range"
  data={base}
  dates=match_date
/>

<Dropdown
  name=player_filter
  title="Player"
  data={player_options}
  value=player_steam_id
  label=player_name
/>

```sql filtered
select *
from ${base}
where player_steam_id = ${inputs.player_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql coverage_kpi
select
  count(*) as total_rounds,
  count(case when own_buy_type <> 'unknown' then 1 end) as resolved_rounds,
  count(case when own_buy_type <> 'unknown' then 1 end) * 1.0
    / nullif(count(*), 0) as coverage_pct
from ${filtered}
```

```sql overall_kpi
select
  count(*) as rounds_played,
  sum(kills) * 1.0 / nullif(count(*), 0) as kpr,
  sum(damage_dealt) * 1.0 / nullif(count(*), 0) as adr,
  sum(round_won) * 1.0 / nullif(count(*), 0) as win_pct,
  sum(survived) * 1.0 / nullif(count(*), 0) as survival_pct
from ${filtered}
```

```sql buy_distribution
select
  own_buy_type,
  count(*) as rounds,
  count(*) * 1.0 / nullif(sum(count(*)) over (), 0) as share
from ${filtered}
group by own_buy_type
order by rounds desc
```

```sql win_pct_by_buy
select
  own_buy_type,
  count(*) as rounds,
  sum(round_won) * 1.0 / nullif(count(*), 0) as win_pct,
  sum(kills) * 1.0 / nullif(count(*), 0) as kpr,
  sum(damage_dealt) * 1.0 / nullif(count(*), 0) as adr,
  sum(survived) * 1.0 / nullif(count(*), 0) as survival_pct
from ${filtered}
group by own_buy_type
having count(*) >= 10
order by
  case own_buy_type
    when 'full' then 1
    when 'force' then 2
    when 'eco' then 3
    when 'unknown' then 4
    else 5
  end
```

```sql matrix_win_pct
select
  own_buy_type,
  opp_buy_type,
  count(*) as rounds,
  sum(round_won) * 1.0 / nullif(count(*), 0) as win_pct,
  sum(kills) * 1.0 / nullif(count(*), 0) as kpr,
  sum(damage_dealt) * 1.0 / nullif(count(*), 0) as adr,
  sum(survived) * 1.0 / nullif(count(*), 0) as survival_pct
from ${filtered}
group by own_buy_type, opp_buy_type
having count(*) >= 10
order by
  case own_buy_type
    when 'full' then 1
    when 'force' then 2
    when 'eco' then 3
    when 'unknown' then 4
    else 5
  end,
  case opp_buy_type
    when 'full' then 1
    when 'force' then 2
    when 'eco' then 3
    when 'unknown' then 4
    else 5
  end
```

# Player Economy

## KPIs

<Grid cols=4>
  <BigValue data={overall_kpi} value=rounds_played title="Rounds Played" fmt=num0 />
  <BigValue data={coverage_kpi} value=coverage_pct title="Buy-Type Resolution %" fmt=pct1 />
  <BigValue data={overall_kpi} value=kpr title="KPR" fmt=num2 />
  <BigValue data={overall_kpi} value=adr title="ADR" fmt=num1 />
</Grid>

<Grid cols=2>
  <BigValue data={overall_kpi} value=win_pct title="Round Win %" fmt=pct1 />
  <BigValue data={overall_kpi} value=survival_pct title="Survival %" fmt=pct1 />
</Grid>

> **Resolution note:** Buy-type resolution % is the share of this player's rounds whose **own** buy type was resolved from equipment-state data (`gold_team_round_stats`). This is an equipment-derived classification and is near-complete (~99.6%); unresolved rounds appear as `unknown` in the breakdowns below.
>
> This tile does **not** measure the money-derived Apr 1–13 2026 economy gap (~8% of rounds), which only exists in `gold_economy_round` and is surfaced on the **Team Economy** page (~91.6% coverage). The own-buy axis on this page does not carry that money-derived column, so the gap is not visible here.

## Buy Distribution

<BarChart
  data={buy_distribution}
  x=own_buy_type
  y=rounds
  title="Rounds by Own Buy Type"
  yFmt=num0
/>

## Performance by Own Buy Type

> Cells with fewer than 10 rounds are suppressed.

<BarChart
  data={win_pct_by_buy}
  x=own_buy_type
  y=win_pct
  title="Round Win % by Own Buy Type"
  yFmt=pct1
  yMin=0
  yMax=1
/>

<DataTable data={win_pct_by_buy} sort="rounds desc">
  <Column id=own_buy_type title="Own Buy Type" />
  <Column id=rounds title="Rounds" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
  <Column id=kpr title="KPR" fmt=num2 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=survival_pct title="Survival %" fmt=pct1 />
</DataTable>

## Own × Opp Buy Matrix

> Rows = own buy type, columns = opponent buy type. Cells with fewer than 10 rounds are suppressed.

<DataTable data={matrix_win_pct}>
  <Column id=own_buy_type title="Own Buy" />
  <Column id=opp_buy_type title="Opp Buy" />
  <Column id=rounds title="Rounds" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
  <Column id=kpr title="KPR" fmt=num2 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=survival_pct title="Survival %" fmt=pct1 />
</DataTable>
