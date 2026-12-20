---
title: Team Head-to-Head / Matchup
---

```sql base_tms
select *
from duckdb_main.team_match_summary
```

```sql base_pms
select *
from duckdb_main.player_match_summary
```

```sql team_options_a
select distinct
  team_hltv_id,
  team_name
from ${base_tms}
where team_hltv_id > 0
  and team_name is not null
order by team_name
```

```sql team_options_b
select distinct
  team_hltv_id,
  team_name
from ${base_tms}
where team_hltv_id > 0
  and team_name is not null
order by team_name
```

<Dropdown
  name=team_a
  title="Team A"
  data={team_options_a}
  value=team_hltv_id
  label=team_name
/>

<Dropdown
  name=team_b
  title="Team B"
  data={team_options_b}
  value=team_hltv_id
  label=team_name
/>

```sql filtered_a
select *
from ${base_tms}
where team_hltv_id = ${inputs.team_a.value}
```

```sql filtered_b
select *
from ${base_tms}
where team_hltv_id = ${inputs.team_b.value}
```

```sql kpi_a
select
  max(team_name)                                                                    as team_name,
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0)                            as round_win_rate,
  sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0)     as ct_win_rate,
  sum(case when team_side = 'T'  then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T'  then rounds_played else 0 end), 0)     as t_win_rate,
  sum(rounds_won_after_opening_kill) * 1.0
    / nullif(sum(opening_kills), 0)                                                as opening_conversion,
  sum(eco_round_wins)   * 1.0 / nullif(sum(eco_rounds),   0)                       as eco_win_rate,
  sum(force_round_wins) * 1.0 / nullif(sum(force_rounds), 0)                       as force_win_rate,
  sum(full_round_wins)  * 1.0 / nullif(sum(full_rounds),  0)                       as full_win_rate,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played
from ${filtered_a}
```

```sql kpi_b
select
  max(team_name)                                                                    as team_name,
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0)                            as round_win_rate,
  sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0)     as ct_win_rate,
  sum(case when team_side = 'T'  then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T'  then rounds_played else 0 end), 0)     as t_win_rate,
  sum(rounds_won_after_opening_kill) * 1.0
    / nullif(sum(opening_kills), 0)                                                as opening_conversion,
  sum(eco_round_wins)   * 1.0 / nullif(sum(eco_rounds),   0)                       as eco_win_rate,
  sum(force_round_wins) * 1.0 / nullif(sum(force_rounds), 0)                       as force_win_rate,
  sum(full_round_wins)  * 1.0 / nullif(sum(full_rounds),  0)                       as full_win_rate,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played
from ${filtered_b}
```

```sql map_pool_a
select
  map_name,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played,
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0)                             as round_win_rate,
  sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0)      as ct_win_rate,
  sum(case when team_side = 'T'  then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T'  then rounds_played else 0 end), 0)      as t_win_rate
from ${filtered_a}
where map_name is not null
group by map_name
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 1
order by maps_played desc
```

```sql map_pool_b
select
  map_name,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played,
  sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0)                             as round_win_rate,
  sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0)      as ct_win_rate,
  sum(case when team_side = 'T'  then rounds_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T'  then rounds_played else 0 end), 0)      as t_win_rate
from ${filtered_b}
where map_name is not null
group by map_name
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 1
order by maps_played desc
```

```sql map_overlap
-- Maps where both teams have played; compare their respective win rates on shared maps
with a as (
  select
    map_name,
    count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as a_maps,
    sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0)                             as a_rwr,
    sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
      / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0)      as a_ct,
    sum(case when team_side = 'T'  then rounds_won else 0 end) * 1.0
      / nullif(sum(case when team_side = 'T'  then rounds_played else 0 end), 0)      as a_t
  from ${filtered_a}
  where map_name is not null
  group by map_name
),
b as (
  select
    map_name,
    count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as b_maps,
    sum(rounds_won) * 1.0 / nullif(sum(rounds_played), 0)                             as b_rwr,
    sum(case when team_side = 'CT' then rounds_won else 0 end) * 1.0
      / nullif(sum(case when team_side = 'CT' then rounds_played else 0 end), 0)      as b_ct,
    sum(case when team_side = 'T'  then rounds_won else 0 end) * 1.0
      / nullif(sum(case when team_side = 'T'  then rounds_played else 0 end), 0)      as b_t
  from ${filtered_b}
  where map_name is not null
  group by map_name
)
select
  a.map_name,
  a.a_maps,
  a.a_rwr,
  a.a_ct,
  a.a_t,
  b.b_maps,
  b.b_rwr,
  b.b_ct,
  b.b_t
from a
inner join b on a.map_name = b.map_name
order by a.a_maps + b.b_maps desc
```

```sql direct_meetings
-- Matches where team_a and team_b appear as team1/team2 (direct encounters)
-- Use team_id rollup per §4.6 to avoid hltv-id flicker; max_by for display ids
with maps as (
  select distinct
    match_id,
    map_partition,
    max_by(match_date,   cast(match_id as varchar)) as match_date,
    max_by(map_name,     cast(match_id as varchar)) as map_name,
    max_by(event_name,   cast(match_id as varchar)) as event_name,
    max_by(team1_name,   cast(match_id as varchar)) as team1_name,
    max_by(team2_name,   cast(match_id as varchar)) as team2_name,
    max_by(team1_hltv_id,cast(match_id as varchar)) as team1_hltv_id,
    max_by(team2_hltv_id,cast(match_id as varchar)) as team2_hltv_id
  from ${base_tms}
  where
    team1_hltv_id is not null
    and team2_hltv_id is not null
    and (
      (team1_hltv_id = ${inputs.team_a.value} and team2_hltv_id = ${inputs.team_b.value})
      or
      (team1_hltv_id = ${inputs.team_b.value} and team2_hltv_id = ${inputs.team_a.value})
    )
  group by match_id, map_partition
),
-- For each map sum each team's stint rounds to get per-map winner (team_id rollup)
team_totals as (
  select
    s.match_id,
    s.map_partition,
    s.team_id,
    max_by(s.team_hltv_id, cast(s.match_id as varchar)) as team_hltv_id,
    sum(s.rounds_won) as rounds_won
  from ${base_tms} s
  inner join maps m on s.match_id = m.match_id and s.map_partition = m.map_partition
  group by s.match_id, s.map_partition, s.team_id
),
map_results as (
  select
    tt.match_id,
    tt.map_partition,
    max_by(case when tt.team_hltv_id = ${inputs.team_a.value} then tt.rounds_won end,
      cast(tt.match_id as varchar))                        as a_rounds_won,
    max_by(case when tt.team_hltv_id = ${inputs.team_b.value} then tt.rounds_won end,
      cast(tt.match_id as varchar))                        as b_rounds_won
  from team_totals tt
  group by tt.match_id, tt.map_partition
)
select
  m.match_date,
  m.event_name,
  m.map_name,
  m.team1_name,
  m.team2_name,
  r.a_rounds_won,
  r.b_rounds_won,
  case
    when r.a_rounds_won > r.b_rounds_won then 'Team A Win'
    when r.b_rounds_won > r.a_rounds_won then 'Team B Win'
    else 'Draw'
  end as result
from maps m
inner join map_results r on m.match_id = r.match_id and m.map_partition = r.map_partition
order by m.match_date desc
```

```sql metric_comparison
-- Side-by-side per-metric comparison table (one row per metric)
with a as (select * from ${kpi_a}),
b as (select * from ${kpi_b})
select 'Round Win %'       as metric, a.round_win_rate  as team_a_value, b.round_win_rate  as team_b_value from a, b union all
select 'CT Win %'          as metric, a.ct_win_rate      as team_a_value, b.ct_win_rate      as team_b_value from a, b union all
select 'T Win %'           as metric, a.t_win_rate       as team_a_value, b.t_win_rate       as team_b_value from a, b union all
select 'Opening → Win %'  as metric, a.opening_conversion as team_a_value, b.opening_conversion as team_b_value from a, b union all
select 'Eco Win %'         as metric, a.eco_win_rate     as team_a_value, b.eco_win_rate     as team_b_value from a, b union all
select 'Force Win %'       as metric, a.force_win_rate   as team_a_value, b.force_win_rate   as team_b_value from a, b union all
select 'Full Buy Win %'    as metric, a.full_win_rate    as team_a_value, b.full_win_rate    as team_b_value from a, b
```

```sql top_players_a
select
  player_name,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps,
  sum(kills) * 1.0 / nullif(sum(rounds_played), 0)                                  as kpr,
  sum(damage_dealt) * 1.0 / nullif(sum(rounds_played), 0)                           as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(rounds_played), 0)                            as kast_rate,
  sum(opening_kills) * 1.0 / nullif(sum(opening_duel_attempts), 0)                  as open_win_rate
from ${base_pms}
where player_team_hltv_id = ${inputs.team_a.value}
  and player_name is not null
group by player_name
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 2
order by adr desc
limit 5
```

```sql top_players_b
select
  player_name,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps,
  sum(kills) * 1.0 / nullif(sum(rounds_played), 0)                                  as kpr,
  sum(damage_dealt) * 1.0 / nullif(sum(rounds_played), 0)                           as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(rounds_played), 0)                            as kast_rate,
  sum(opening_kills) * 1.0 / nullif(sum(opening_duel_attempts), 0)                  as open_win_rate
from ${base_pms}
where player_team_hltv_id = ${inputs.team_b.value}
  and player_name is not null
group by player_name
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 2
order by adr desc
limit 5
```

# Team Head-to-Head / Matchup

## Headline KPIs

<Grid cols=2>
  <div>

### Team A

<Grid cols=3>
  <BigValue data={kpi_a} value=round_win_rate title="Round Win %" fmt=pct1 />
  <BigValue data={kpi_a} value=ct_win_rate    title="CT Win %"    fmt=pct1 />
  <BigValue data={kpi_a} value=t_win_rate     title="T Win %"     fmt=pct1 />
</Grid>

<Grid cols=3>
  <BigValue data={kpi_a} value=opening_conversion title="Opening → Win %" fmt=pct1 />
  <BigValue data={kpi_a} value=full_win_rate       title="Full Buy Win %"  fmt=pct1 />
  <BigValue data={kpi_a} value=maps_played         title="Maps Played"     fmt=num0 />
</Grid>

  </div>
  <div>

### Team B

<Grid cols=3>
  <BigValue data={kpi_b} value=round_win_rate title="Round Win %" fmt=pct1 />
  <BigValue data={kpi_b} value=ct_win_rate    title="CT Win %"    fmt=pct1 />
  <BigValue data={kpi_b} value=t_win_rate     title="T Win %"     fmt=pct1 />
</Grid>

<Grid cols=3>
  <BigValue data={kpi_b} value=opening_conversion title="Opening → Win %" fmt=pct1 />
  <BigValue data={kpi_b} value=full_win_rate       title="Full Buy Win %"  fmt=pct1 />
  <BigValue data={kpi_b} value=maps_played         title="Maps Played"     fmt=num0 />
</Grid>

  </div>
</Grid>

---

## Metric Comparison

<BarChart
  data={metric_comparison}
  x=metric
  y={["team_a_value", "team_b_value"]}
  title="Team A vs Team B — Rate Comparison"
  yFmt=pct1
  yMin=0
  yMax=1
  swapXY=true
/>

<DataTable data={metric_comparison}>
  <Column id=metric        title="Metric" />
  <Column id=team_a_value  title="Team A" fmt=pct1 />
  <Column id=team_b_value  title="Team B" fmt=pct1 />
</DataTable>

---

## Economy Breakdown

<Grid cols=2>

### Team A Economy

<Grid cols=3>
  <BigValue data={kpi_a} value=eco_win_rate   title="Eco Win %"   fmt=pct1 />
  <BigValue data={kpi_a} value=force_win_rate title="Force Win %"  fmt=pct1 />
  <BigValue data={kpi_a} value=full_win_rate  title="Full Win %"   fmt=pct1 />
</Grid>

### Team B Economy

<Grid cols=3>
  <BigValue data={kpi_b} value=eco_win_rate   title="Eco Win %"   fmt=pct1 />
  <BigValue data={kpi_b} value=force_win_rate title="Force Win %"  fmt=pct1 />
  <BigValue data={kpi_b} value=full_win_rate  title="Full Win %"   fmt=pct1 />
</Grid>

</Grid>

---

## Shared Map Pool

<DataTable data={map_overlap} sort="a_maps desc">
  <Column id=map_name title="Map" />
  <Column id=a_maps   title="A Played"  fmt=num0 />
  <Column id=a_rwr    title="A Round %" fmt=pct1 />
  <Column id=a_ct     title="A CT %"    fmt=pct1 />
  <Column id=a_t      title="A T %"     fmt=pct1 />
  <Column id=b_maps   title="B Played"  fmt=num0 />
  <Column id=b_rwr    title="B Round %" fmt=pct1 />
  <Column id=b_ct     title="B CT %"    fmt=pct1 />
  <Column id=b_t      title="B T %"     fmt=pct1 />
</DataTable>

---

## Team A — Full Map Pool

<DataTable data={map_pool_a} sort="maps_played desc">
  <Column id=map_name    title="Map" />
  <Column id=maps_played title="Maps Played" fmt=num0 />
  <Column id=round_win_rate title="Round Win %" fmt=pct1 />
  <Column id=ct_win_rate    title="CT Win %"    fmt=pct1 />
  <Column id=t_win_rate     title="T Win %"     fmt=pct1 />
</DataTable>

## Team B — Full Map Pool

<DataTable data={map_pool_b} sort="maps_played desc">
  <Column id=map_name    title="Map" />
  <Column id=maps_played title="Maps Played" fmt=num0 />
  <Column id=round_win_rate title="Round Win %" fmt=pct1 />
  <Column id=ct_win_rate    title="CT Win %"    fmt=pct1 />
  <Column id=t_win_rate     title="T Win %"     fmt=pct1 />
</DataTable>

---

## Direct Meeting History

<DataTable data={direct_meetings} sort="match_date desc">
  <Column id=match_date  title="Date" />
  <Column id=event_name  title="Event" />
  <Column id=map_name    title="Map" />
  <Column id=a_rounds_won title="Team A Rounds" fmt=num0 />
  <Column id=b_rounds_won title="Team B Rounds" fmt=num0 />
  <Column id=result      title="Result" />
</DataTable>

---

## Top Performers

<Grid cols=2>

### Team A — Top 5 by ADR

<DataTable data={top_players_a}>
  <Column id=player_name    title="Player" />
  <Column id=maps           title="Maps"    fmt=num0 />
  <Column id=adr            title="ADR"     fmt=num1 />
  <Column id=kpr            title="KPR"     fmt=num2 />
  <Column id=kast_rate      title="KAST %"  fmt=pct1 />
  <Column id=open_win_rate  title="Open Win %" fmt=pct1 />
</DataTable>

### Team B — Top 5 by ADR

<DataTable data={top_players_b}>
  <Column id=player_name    title="Player" />
  <Column id=maps           title="Maps"    fmt=num0 />
  <Column id=adr            title="ADR"     fmt=num1 />
  <Column id=kpr            title="KPR"     fmt=num2 />
  <Column id=kast_rate      title="KAST %"  fmt=pct1 />
  <Column id=open_win_rate  title="Open Win %" fmt=pct1 />
</DataTable>

</Grid>
