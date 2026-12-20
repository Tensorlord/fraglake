---
title: Player Form & Trajectory
---

```sql player_base
select *
from duckdb_main.player_match_summary
```

```sql player_options
select distinct
  player_steam_id,
  player_name
from ${player_base}
where player_steam_id is not null
  and player_name is not null
order by player_name
```

```sql rolling_window_options
select 5 as window_size, '5 maps' as window_label
union all
select 10 as window_size, '10 maps' as window_label
```

<DateRange
  name=date_filter
  title="Date Range"
  data={player_base}
  dates=match_date
/>

<Dropdown
  name=player_filter
  title="Player"
  data={player_options}
  value=player_steam_id
  label=player_name
/>

<Dropdown
  name=rolling_window
  title="Rolling Window"
  data={rolling_window_options}
  value=window_size
  label=window_label
/>

```sql filtered_player
select *
from ${player_base}
where player_steam_id = '${inputs.player_filter.value}'
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql kpi_summary
select
  -- Rating proxy: HLTV-style approximation from available numerators/denominators.
  -- Formula: (kills + 0.7*assists + 0.7*kast_rounds - deaths) / nullif(rounds_played,0)
  -- normalised to ~1.0 at average by adding 1 and dividing by 2 (linear rescale).
  -- This is an approximation; no true HLTV rating 2.0 data is available in this dataset.
  (
    sum(kills) * 1.0
    + 0.7 * sum(assists)
    + 0.7 * sum(kast_rounds)
    - sum(deaths)
  ) / nullif(sum(rounds_played), 0) / 2.0 + 0.5 as rating_proxy,
  sum(damage_dealt) * 1.0 / nullif(sum(rounds_played), 0)        as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(rounds_played), 0)         as kast_rate,
  sum(kills) * 1.0 / nullif(sum(deaths), 0)                      as kdr,
  sum(opening_kills) * 1.0
    / nullif(sum(opening_duel_attempts), 0)                       as opening_success_rate,
  (sum(rounds_2k) + sum(rounds_3k) + sum(rounds_4k) + sum(rounds_5k)) * 1.0
    / nullif(sum(rounds_played), 0)                               as multikill_rate,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played
from ${filtered_player}
```

```sql form_over_time
select
  cast(date_trunc('week', cast(match_date as date)) as date) as week_start,
  (
    sum(kills) * 1.0
    + 0.7 * sum(assists)
    + 0.7 * sum(kast_rounds)
    - sum(deaths)
  ) / nullif(sum(rounds_played), 0) / 2.0 + 0.5               as rating_proxy,
  sum(damage_dealt) * 1.0 / nullif(sum(rounds_played), 0)      as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(rounds_played), 0)       as kast_rate,
  sum(kills) * 1.0 / nullif(sum(deaths), 0)                    as kdr,
  sum(opening_kills) * 1.0
    / nullif(sum(opening_duel_attempts), 0)                     as opening_success_rate,
  (sum(rounds_2k) + sum(rounds_3k) + sum(rounds_4k) + sum(rounds_5k)) * 1.0
    / nullif(sum(rounds_played), 0)                             as multikill_rate,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_in_week
from ${filtered_player}
group by date_trunc('week', cast(match_date as date))
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 1
order by week_start
```

```sql recent_maps
select
  cast(match_date as date) as match_date,
  map_name,
  event_name,
  opponent_name,
  rounds_played,
  kills,
  deaths,
  assists,
  kills * 1.0 / nullif(deaths, 0)                              as kdr,
  damage_dealt * 1.0 / nullif(rounds_played, 0)                as adr,
  kast_rounds * 1.0 / nullif(rounds_played, 0)                 as kast_rate,
  opening_kills * 1.0 / nullif(opening_duel_attempts, 0)       as opening_success_rate,
  (rounds_2k + rounds_3k + rounds_4k + rounds_5k) * 1.0
    / nullif(rounds_played, 0)                                  as multikill_rate
from ${filtered_player}
order by cast(match_date as date) desc, match_id desc
limit 20
```

```sql map_breakdown
select
  map_name,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played,
  (
    sum(kills) * 1.0
    + 0.7 * sum(assists)
    + 0.7 * sum(kast_rounds)
    - sum(deaths)
  ) / nullif(sum(rounds_played), 0) / 2.0 + 0.5               as rating_proxy,
  sum(damage_dealt) * 1.0 / nullif(sum(rounds_played), 0)      as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(rounds_played), 0)       as kast_rate,
  sum(kills) * 1.0 / nullif(sum(deaths), 0)                    as kdr,
  sum(opening_kills) * 1.0
    / nullif(sum(opening_duel_attempts), 0)                     as opening_success_rate,
  (sum(rounds_2k) + sum(rounds_3k) + sum(rounds_4k) + sum(rounds_5k)) * 1.0
    / nullif(sum(rounds_played), 0)                             as multikill_rate
from ${filtered_player}
where map_name is not null
group by map_name
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 1
order by maps_played desc
```

```sql opponent_breakdown
select
  opponent_name,
  count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) as maps_played,
  (
    sum(kills) * 1.0
    + 0.7 * sum(assists)
    + 0.7 * sum(kast_rounds)
    - sum(deaths)
  ) / nullif(sum(rounds_played), 0) / 2.0 + 0.5               as rating_proxy,
  sum(damage_dealt) * 1.0 / nullif(sum(rounds_played), 0)      as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(rounds_played), 0)       as kast_rate,
  sum(kills) * 1.0 / nullif(sum(deaths), 0)                    as kdr
from ${filtered_player}
where opponent_name is not null
group by opponent_name
having count(distinct cast(match_id as varchar) || '-' || cast(map_partition as varchar)) >= 1
order by maps_played desc
```

# Player Form & Trajectory

> **Rating proxy formula** — approximated from available columns as:
> `(kills + 0.7×assists + 0.7×kast_rounds − deaths) ÷ rounds_played ÷ 2 + 0.5`
> This is a linear rescale targeting ~1.0 at average performance. No HLTV Rating 2.0 values are stored in this dataset.

<Grid cols=4>
  <BigValue data={kpi_summary} value=rating_proxy title="Rating Proxy" fmt=num2 />
  <BigValue data={kpi_summary} value=adr title="ADR" fmt=num1 />
  <BigValue data={kpi_summary} value=kast_rate title="KAST %" fmt=pct1 />
  <BigValue data={kpi_summary} value=maps_played title="Maps Played" fmt=num0 />
</Grid>

<Grid cols=3>
  <BigValue data={kpi_summary} value=kdr title="K/D Ratio" fmt=num2 />
  <BigValue data={kpi_summary} value=opening_success_rate title="Opening Duel %" fmt=pct1 />
  <BigValue data={kpi_summary} value=multikill_rate title="Multikill Round %" fmt=pct1 />
</Grid>

## Rating Proxy & ADR Over Time (Weekly)

<LineChart
  data={form_over_time}
  x=week_start
  y={["rating_proxy", "adr"]}
  title="Weekly Rating Proxy & ADR"
  yFmt=num2
  yMin=0
/>

## KAST & Opening Duel % Over Time (Weekly)

<LineChart
  data={form_over_time}
  x=week_start
  y={["kast_rate", "opening_success_rate", "multikill_rate"]}
  title="Weekly KAST / Opening Duel / Multikill Rates"
  yFmt=pct1
  yMin=0
  yMax=1
/>

## Recent Maps (Last 20)

<DataTable data={recent_maps} sort="match_date desc">
  <Column id=match_date title="Date" />
  <Column id=map_name title="Map" />
  <Column id=event_name title="Event" />
  <Column id=opponent_name title="Opponent" />
  <Column id=rounds_played title="Rounds" fmt=num0 />
  <Column id=kills title="K" fmt=num0 />
  <Column id=deaths title="D" fmt=num0 />
  <Column id=assists title="A" fmt=num0 />
  <Column id=kdr title="K/D" fmt=num2 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=kast_rate title="KAST" fmt=pct1 />
  <Column id=opening_success_rate title="Opening %" fmt=pct1 />
  <Column id=multikill_rate title="MK %" fmt=pct1 />
</DataTable>

## Per-Map Breakdown

<DataTable data={map_breakdown} sort="maps_played desc">
  <Column id=map_name title="Map" />
  <Column id=maps_played title="Maps" fmt=num0 />
  <Column id=rating_proxy title="Rating Proxy" fmt=num2 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=kast_rate title="KAST" fmt=pct1 />
  <Column id=kdr title="K/D" fmt=num2 />
  <Column id=opening_success_rate title="Opening %" fmt=pct1 />
  <Column id=multikill_rate title="MK %" fmt=pct1 />
</DataTable>

## Per-Opponent Breakdown

<DataTable data={opponent_breakdown} sort="maps_played desc">
  <Column id=opponent_name title="Opponent" />
  <Column id=maps_played title="Maps" fmt=num0 />
  <Column id=rating_proxy title="Rating Proxy" fmt=num2 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=kast_rate title="KAST" fmt=pct1 />
  <Column id=kdr title="K/D" fmt=num2 />
</DataTable>
