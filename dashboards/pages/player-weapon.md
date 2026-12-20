---
title: Weapon & Loadout
---

```sql weapon_base
select *
from duckdb_main.weapon_usage
```

```sql player_options
select distinct
  player_steam_id,
  player_name
from ${weapon_base}
where player_steam_id is not null
  and player_name is not null
order by player_name
```

<DateRange
  name=date_filter
  title="Date Range"
  data={weapon_base}
  dates=match_date
/>

<Dropdown
  name=player_filter
  title="Player"
  data={player_options}
  value=player_steam_id
  label=player_name
/>

```sql filtered_player
select *
from ${weapon_base}
where player_steam_id = ${inputs.player_filter.value}
  and cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql kpi_summary
select
  sum(kills)                                                          as total_kills,
  sum(headshot_kills) * 1.0 / nullif(sum(kills), 0)                  as overall_hs_rate,
  count(distinct weapon)                                              as distinct_weapons
from ${filtered_player}
```

```sql kills_by_weapon
select
  weapon,
  weapon_class_name,
  sum(kills)                                                          as kills,
  sum(shots_fired)                                                    as shots_fired,
  sum(headshot_kills)                                                 as headshot_kills,
  sum(kills) * 1.0 / nullif(sum(shots_fired), 0)                     as kills_per_shot,
  sum(headshot_kills) * 1.0 / nullif(sum(kills), 0)                  as headshot_rate
from ${filtered_player}
group by weapon, weapon_class_name
having sum(kills) >= 3
   or  sum(shots_fired) >= 10
order by kills desc
```

```sql class_mix
select
  weapon_class_name,
  sum(kills)                                                          as kills,
  sum(shots_fired)                                                    as shots_fired,
  sum(kills) * 1.0 / nullif(sum(shots_fired), 0)                     as kills_per_shot,
  sum(headshot_kills) * 1.0 / nullif(sum(kills), 0)                  as headshot_rate,
  sum(kills) * 1.0 / nullif(sum(sum(kills)) over (), 0)              as kill_share
from ${filtered_player}
group by weapon_class_name
having sum(kills) >= 3
   or  sum(shots_fired) >= 10
order by kills desc
```

```sql pistol_round_weapons
select
  weapon,
  weapon_class_name,
  sum(kills)                                                          as kills,
  sum(shots_fired)                                                    as shots_fired,
  sum(kills) * 1.0 / nullif(sum(shots_fired), 0)                     as kills_per_shot,
  sum(headshot_kills) * 1.0 / nullif(sum(kills), 0)                  as headshot_rate
from ${filtered_player}
where is_pistol_round = true
group by weapon, weapon_class_name
having sum(kills) >= 3
   or  sum(shots_fired) >= 10
order by kills desc
```

```sql normal_round_weapons
select
  weapon,
  weapon_class_name,
  sum(kills)                                                          as kills,
  sum(shots_fired)                                                    as shots_fired,
  sum(kills) * 1.0 / nullif(sum(shots_fired), 0)                     as kills_per_shot,
  sum(headshot_kills) * 1.0 / nullif(sum(kills), 0)                  as headshot_rate
from ${filtered_player}
where is_pistol_round = false
group by weapon, weapon_class_name
having sum(kills) >= 3
   or  sum(shots_fired) >= 10
order by kills desc
```

# Weapon & Loadout

> **Note:** No accuracy (hits) column exists in this dataset. `kills_per_shot` is used as the only available lethality proxy — it reflects how often a shot results in a kill, not raw shot accuracy.

## Player KPIs

<Grid cols=3>
  <BigValue data={kpi_summary} value=total_kills title="Total Kills" fmt=num0 />
  <BigValue data={kpi_summary} value=overall_hs_rate title="Overall Headshot Rate" fmt=pct1 />
  <BigValue data={kpi_summary} value=distinct_weapons title="Distinct Weapons Used" fmt=num0 />
</Grid>

## Top Weapons by Kills

<BarChart
  data={kills_by_weapon}
  x=weapon
  y=kills
  title="Kills by Weapon"
  yFmt=num0
  swapXY=true
/>

<DataTable data={kills_by_weapon} sort="kills desc">
  <Column id=weapon title="Weapon" />
  <Column id=weapon_class_name title="Class" />
  <Column id=kills title="Kills" fmt=num0 />
  <Column id=shots_fired title="Shots Fired" fmt=num0 />
  <Column id=kills_per_shot title="Kills/Shot (Lethality Proxy)" fmt=pct2 />
  <Column id=headshot_rate title="Headshot Rate" fmt=pct1 />
</DataTable>

## Kills per Shot by Weapon (Lethality Proxy)

<BarChart
  data={kills_by_weapon}
  x=weapon
  y=kills_per_shot
  title="Kills per Shot — Lethality Proxy (min 3 kills or 10 shots)"
  yFmt=pct2
  swapXY=true
/>

## Headshot Rate by Weapon

<BarChart
  data={kills_by_weapon}
  x=weapon
  y=headshot_rate
  title="Headshot Rate by Weapon (min 3 kills or 10 shots)"
  yFmt=pct1
  swapXY=true
/>

## Weapon Class Mix

<Grid cols=2>
  <BarChart
    data={class_mix}
    x=weapon_class_name
    y=kills
    title="Kills by Weapon Class"
    yFmt=num0
    swapXY=true
  />
  <BarChart
    data={class_mix}
    x=weapon_class_name
    y=kill_share
    title="Kill Share by Weapon Class"
    yFmt=pct1
    swapXY=true
  />
</Grid>

<DataTable data={class_mix} sort="kills desc">
  <Column id=weapon_class_name title="Weapon Class" />
  <Column id=kills title="Kills" fmt=num0 />
  <Column id=kill_share title="Kill Share" fmt=pct1 />
  <Column id=kills_per_shot title="Kills/Shot (Lethality Proxy)" fmt=pct2 />
  <Column id=headshot_rate title="Headshot Rate" fmt=pct1 />
</DataTable>

## Pistol Round Weapons

_Rounds where `is_pistol_round = true` (round 1 and round 13)._

<DataTable data={pistol_round_weapons} sort="kills desc">
  <Column id=weapon title="Weapon" />
  <Column id=weapon_class_name title="Class" />
  <Column id=kills title="Kills" fmt=num0 />
  <Column id=shots_fired title="Shots Fired" fmt=num0 />
  <Column id=kills_per_shot title="Kills/Shot (Lethality Proxy)" fmt=pct2 />
  <Column id=headshot_rate title="Headshot Rate" fmt=pct1 />
</DataTable>

## Non-Pistol Round Weapons

<DataTable data={normal_round_weapons} sort="kills desc">
  <Column id=weapon title="Weapon" />
  <Column id=weapon_class_name title="Class" />
  <Column id=kills title="Kills" fmt=num0 />
  <Column id=shots_fired title="Shots Fired" fmt=num0 />
  <Column id=kills_per_shot title="Kills/Shot (Lethality Proxy)" fmt=pct2 />
  <Column id=headshot_rate title="Headshot Rate" fmt=pct1 />
</DataTable>
