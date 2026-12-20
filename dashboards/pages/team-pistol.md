---
title: Team Pistol & Following Rounds
---

```sql pistol_base
select *
from duckdb_main.team_round_combat
where is_pistol_round = true
```

```sql followup_base
select *
from duckdb_main.pistol_followup
```

```sql player_followup_base
select *
from duckdb_main.player_pistol_followup
```

```sql team_options
select distinct
  team_hltv_id,
  team_name
from ${pistol_base}
where team_hltv_id > 0
  and team_name is not null
order by team_name
```

<DateRange
  name=date_filter
  title="Date Range"
  data={pistol_base}
  dates=match_date
/>

<Dropdown
  name=team_filter
  title="Team"
  data={team_options}
  value=team_hltv_id
  label=team_name
/>

```sql filtered_pistol
-- Raw pistol-round win% source: team_round_combat filtered to pistol rounds (all outcomes)
select *
from ${pistol_base}
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql filtered_followup
-- Pistol-win conversion source: pistol_followup (pistol WINS only — measures what happens AFTER winning the pistol)
select *
from ${followup_base}
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql filtered_player_followup
select *
from ${player_followup_base}
where team_hltv_id = ${inputs.team_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql kpi_pistol
-- Pistol win% from team_round_combat (all pistol rounds — wins + losses)
select
  sum(round_won) * 1.0 / nullif(count(*), 0)                                    as pistol_win_pct,
  sum(case when team_side = 'CT'  then round_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT'  then 1 else 0 end), 0)             as ct_pistol_win_pct,
  sum(case when team_side = 'T'   then round_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T'   then 1 else 0 end), 0)             as t_pistol_win_pct,
  count(*)                                                                        as pistol_rounds_played,
  sum(case when team_side = 'CT'  then 1 else 0 end)                            as ct_pistol_rounds,
  sum(case when team_side = 'T'   then 1 else 0 end)                            as t_pistol_rounds
from ${filtered_pistol}
```

```sql kpi_conversion
-- Conversion from pistol_followup (pistol WINS only — tracks following-round outcomes)
select
  sum(wins_next_3_total) * 1.0 / nullif(sum(followup_rounds_available), 0)      as followup_win_pct,
  sum(case when pistol_side = 'CT' then wins_next_3_total  else 0 end) * 1.0
    / nullif(sum(case when pistol_side = 'CT' then followup_rounds_available else 0 end), 0) as ct_followup_win_pct,
  sum(case when pistol_side = 'T'  then wins_next_3_total  else 0 end) * 1.0
    / nullif(sum(case when pistol_side = 'T'  then followup_rounds_available else 0 end), 0) as t_followup_win_pct,
  count(*)                                                                        as pistol_wins_total
from ${filtered_followup}
where followup_rounds_available > 0
```

```sql pistol_by_side
-- Pistol win% split by side — from team_round_combat (all pistol rounds)
select
  team_side                                                                       as side,
  count(*)                                                                        as rounds,
  sum(round_won)                                                                  as wins,
  sum(round_won) * 1.0 / nullif(count(*), 0)                                    as win_pct
from ${filtered_pistol}
group by team_side
having count(*) >= 1
order by side
```

```sql followup_by_side
-- Next-3-round conversion after a pistol WIN — from pistol_followup (wins only)
select
  pistol_side                                                                     as side,
  count(*)                                                                        as pistol_wins,
  sum(followup_rounds_available)                                                  as followup_rounds,
  sum(wins_next_3_total)                                                          as wins_in_followup,
  sum(wins_next_3_total) * 1.0 / nullif(sum(followup_rounds_available), 0)      as followup_win_pct
from ${filtered_followup}
where followup_rounds_available > 0
group by pistol_side
order by side
```

```sql pistol_over_time
-- Weekly pistol win% — from team_round_combat
select
  cast(date_trunc('week', cast(match_date as date)) as date)                     as week_start,
  sum(round_won) * 1.0 / nullif(count(*), 0)                                    as pistol_win_pct,
  sum(case when team_side = 'CT' then round_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'CT' then 1 else 0 end), 0)              as ct_pistol_win_pct,
  sum(case when team_side = 'T'  then round_won else 0 end) * 1.0
    / nullif(sum(case when team_side = 'T'  then 1 else 0 end), 0)              as t_pistol_win_pct,
  count(*)                                                                        as pistol_rounds
from ${filtered_pistol}
group by date_trunc('week', cast(match_date as date))
having count(*) >= 1
order by week_start
```

```sql conversion_over_time
-- Weekly next-3-round followup win% — from pistol_followup (wins only)
select
  cast(date_trunc('week', cast(match_date as date)) as date)                     as week_start,
  sum(wins_next_3_total) * 1.0 / nullif(sum(followup_rounds_available), 0)      as followup_win_pct,
  count(*)                                                                        as pistol_wins
from ${filtered_followup}
where followup_rounds_available > 0
group by date_trunc('week', cast(match_date as date))
having count(*) >= 1
order by week_start
```

```sql map_pistol
-- Per-map pistol breakdown — win% from team_round_combat, conversion from pistol_followup
select
  p.map_name,
  count(distinct cast(p.match_id as varchar) || '-' || cast(p.map_partition as varchar)) as maps_played,
  count(*)                                                                                as pistol_rounds,
  sum(p.round_won) * 1.0 / nullif(count(*), 0)                                          as pistol_win_pct,
  sum(case when p.team_side = 'CT' then p.round_won else 0 end) * 1.0
    / nullif(sum(case when p.team_side = 'CT' then 1 else 0 end), 0)                    as ct_pistol_win_pct,
  sum(case when p.team_side = 'T'  then p.round_won else 0 end) * 1.0
    / nullif(sum(case when p.team_side = 'T'  then 1 else 0 end), 0)                    as t_pistol_win_pct
from ${filtered_pistol} p
where p.map_name is not null
group by p.map_name
having count(*) >= 10
order by maps_played desc
```

```sql map_conversion
-- Per-map followup conversion — from pistol_followup (wins only)
select
  map_name,
  count(*)                                                                        as pistol_wins,
  sum(followup_rounds_available)                                                  as followup_rounds,
  sum(wins_next_3_total) * 1.0 / nullif(sum(followup_rounds_available), 0)      as followup_win_pct
from ${filtered_followup}
where map_name is not null
  and followup_rounds_available > 0
group by map_name
having count(*) >= 5
order by pistol_wins desc
```

```sql player_followup_summary
-- Player contributions to following rounds after a team pistol win — from player_pistol_followup
select
  player_name,
  player_hltv_id,
  pistol_side                                                                     as side,
  sum(player_pistol_wins)                                                         as pistol_wins,
  sum(followup_rounds_available)                                                  as followup_rounds,
  sum(player_kills_next_3_total)                                                  as kills_in_followup,
  sum(player_kills_next_3_total) * 1.0
    / nullif(sum(followup_rounds_available), 0)                                  as kills_per_followup_round,
  sum(team_wins_next_3_total) * 1.0
    / nullif(sum(followup_rounds_available), 0)                                  as team_followup_win_pct
from ${filtered_player_followup}
where player_name is not null
  and followup_rounds_available > 0
group by player_name, player_hltv_id, pistol_side
having sum(player_pistol_wins) >= 3
order by kills_per_followup_round desc
```

# Team Pistol & Following Rounds

> **Pistol Win %** — computed from `team_round_combat` across all pistol rounds (wins + losses).
> **Following-Round Conversion** — computed from `pistol_followup` which tracks only pistol **wins** and measures how the team performs in the next 3 rounds.

## Pistol Round Win %

<Grid cols=3>
  <BigValue data={kpi_pistol} value=pistol_win_pct title="Overall Pistol Win %" fmt=pct1 />
  <BigValue data={kpi_pistol} value=ct_pistol_win_pct title="CT Pistol Win %" fmt=pct1 />
  <BigValue data={kpi_pistol} value=t_pistol_win_pct title="T Pistol Win %" fmt=pct1 />
</Grid>

<Grid cols=3>
  <BigValue data={kpi_pistol} value=pistol_rounds_played title="Pistol Rounds Played" fmt=num0 />
  <BigValue data={kpi_pistol} value=ct_pistol_rounds title="CT Pistol Rounds" fmt=num0 />
  <BigValue data={kpi_pistol} value=t_pistol_rounds title="T Pistol Rounds" fmt=num0 />
</Grid>

## Pistol Win → Next-3-Round Conversion

<Grid cols=3>
  <BigValue data={kpi_conversion} value=followup_win_pct title="Overall Followup Win %" fmt=pct1 />
  <BigValue data={kpi_conversion} value=ct_followup_win_pct title="CT Pistol → Followup Win %" fmt=pct1 />
  <BigValue data={kpi_conversion} value=t_followup_win_pct title="T Pistol → Followup Win %" fmt=pct1 />
</Grid>

<Grid cols=2>
  <BigValue data={kpi_conversion} value=pistol_wins_total title="Pistol Wins Analysed" fmt=num0 />
</Grid>

## Win % by Side

<BarChart
  data={pistol_by_side}
  x=side
  y=win_pct
  title="Pistol Round Win % by Side (all pistol rounds — team_round_combat)"
  yFmt=pct1
  yMin=0
  yMax=1
/>

<DataTable data={pistol_by_side}>
  <Column id=side title="Side" />
  <Column id=rounds title="Pistol Rounds" fmt=num0 />
  <Column id=wins title="Wins" fmt=num0 />
  <Column id=win_pct title="Win %" fmt=pct1 />
</DataTable>

## Next-3-Round Conversion by Side

<BarChart
  data={followup_by_side}
  x=side
  y=followup_win_pct
  title="Following-Round Win % After Pistol Win by Side (pistol_followup — wins only)"
  yFmt=pct1
  yMin=0
  yMax=1
/>

<DataTable data={followup_by_side}>
  <Column id=side title="Pistol Side" />
  <Column id=pistol_wins title="Pistol Wins" fmt=num0 />
  <Column id=followup_rounds title="Followup Rounds" fmt=num0 />
  <Column id=wins_in_followup title="Followup Wins" fmt=num0 />
  <Column id=followup_win_pct title="Followup Win %" fmt=pct1 />
</DataTable>

## Pistol Win % Over Time

<LineChart
  data={pistol_over_time}
  x=week_start
  y={["ct_pistol_win_pct", "t_pistol_win_pct"]}
  title="CT vs T Pistol Win % (Weekly — team_round_combat)"
  yFmt=pct1
  yMin=0
  yMax=1
/>

## Following-Round Conversion Over Time

<LineChart
  data={conversion_over_time}
  x=week_start
  y=followup_win_pct
  title="Next-3-Round Win % After Pistol Win (Weekly — pistol_followup)"
  yFmt=pct1
  yMin=0
  yMax=1
/>

## Per-Map Pistol Stats

<DataTable data={map_pistol} sort="maps_played desc">
  <Column id=map_name title="Map" />
  <Column id=maps_played title="Maps Played" fmt=num0 />
  <Column id=pistol_rounds title="Pistol Rounds" fmt=num0 />
  <Column id=pistol_win_pct title="Pistol Win %" fmt=pct1 />
  <Column id=ct_pistol_win_pct title="CT Pistol Win %" fmt=pct1 />
  <Column id=t_pistol_win_pct title="T Pistol Win %" fmt=pct1 />
</DataTable>

## Per-Map Followup Conversion

<DataTable data={map_conversion} sort="pistol_wins desc">
  <Column id=map_name title="Map" />
  <Column id=pistol_wins title="Pistol Wins" fmt=num0 />
  <Column id=followup_rounds title="Followup Rounds" fmt=num0 />
  <Column id=followup_win_pct title="Next-3 Win %" fmt=pct1 />
</DataTable>

## Player Contributions in Following Rounds

_Kills and team win-rate during the 3 rounds following a pistol win. Minimum 3 pistol wins._

<DataTable data={player_followup_summary} sort="kills_per_followup_round desc">
  <Column id=player_name title="Player" />
  <Column id=side title="Pistol Side" />
  <Column id=pistol_wins title="Pistol Wins" fmt=num0 />
  <Column id=followup_rounds title="Followup Rounds" fmt=num0 />
  <Column id=kills_in_followup title="Total Kills" fmt=num0 />
  <Column id=kills_per_followup_round title="Kills / Followup Rd" fmt=num2 />
  <Column id=team_followup_win_pct title="Team Win % in Followup" fmt=pct1 />
</DataTable>
