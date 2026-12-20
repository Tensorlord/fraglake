---
title: Player Role Fingerprint
---

```sql fingerprint_base
select *
from duckdb_main.player_role_fingerprint
```

```sql event_options
select distinct event_name
from ${fingerprint_base}
where event_name is not null
order by event_name
```

```sql map_options
select distinct map_name
from ${fingerprint_base}
where map_name is not null
order by map_name
```

```sql side_options
select 'CT' as player_side, 'CT' as side_label
union all
select 'T'  as player_side, 'T'  as side_label
union all
select 'all' as player_side, 'All' as side_label
```

```sql buy_type_options
select distinct buy_type
from ${fingerprint_base}
where buy_type is not null
order by buy_type
```

```sql min_rounds_options
select 50  as min_rounds, '50 rounds (min)' as rounds_label
union all
select 100 as min_rounds, '100 rounds'       as rounds_label
union all
select 200 as min_rounds, '200 rounds'       as rounds_label
union all
select 500 as min_rounds, '500 rounds'       as rounds_label
```

<DateRange
  name=date_filter
  title="Date Range"
  data={fingerprint_base}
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
  name=side_filter
  title="Side"
  data={side_options}
  value=player_side
  label=side_label
/>

<Dropdown
  name=buy_type_filter
  title="Buy Type"
  data={buy_type_options}
  value=buy_type
  label=buy_type
  multiple=true
  selectAllByDefault=true
/>

<Dropdown
  name=min_rounds_filter
  title="Min Rounds (Peer Gate)"
  data={min_rounds_options}
  value=min_rounds
  label=rounds_label
/>

```sql filtered_base
select *
from ${fingerprint_base}
where cast(match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
  and event_name in ${inputs.event_filter.value}
  and map_name   in ${inputs.map_filter.value}
  and buy_type   in ${inputs.buy_type_filter.value}
  and (
    '${inputs.side_filter.value}' = 'all'
    or player_side = '${inputs.side_filter.value}'
  )
```

```sql player_options
select distinct
  player_hltv_id,
  max(player_name) as player_name
from ${filtered_base}
where player_hltv_id is not null
group by player_hltv_id
order by max(player_name)
```

<Dropdown
  name=player_filter
  title="Player"
  data={player_options}
  value=player_hltv_id
  label=player_name
/>

```sql peer_pool
-- Aggregate each player across the filtered slices; gate by min_rounds.
-- Each axis rate = sum(numerator) / nullif(sum(player_rounds), 0)
-- Never avg() a rate.
select
  player_hltv_id,
  max(player_name)                                                                  as player_name,
  max(team_name)                                                                    as team_name,
  sum(player_rounds)                                                                as total_rounds,

  -- COMBAT
  sum(combat_kills)        * 1.0 / nullif(sum(player_rounds), 0)                   as combat_kills_per_round,
  sum(combat_damage)       * 1.0 / nullif(sum(player_rounds), 0)                   as combat_damage_per_round,
  sum(combat_kast_rounds)  * 1.0 / nullif(sum(player_rounds), 0)                   as combat_kast_rate,

  -- OPENING / ENTRY
  sum(opening_kills)       * 1.0 / nullif(sum(player_rounds), 0)                   as opening_kills_per_round,
  sum(opening_deaths)      * 1.0 / nullif(sum(player_rounds), 0)                   as opening_deaths_per_round,
  sum(opening_kills)       * 1.0 / nullif(sum(opening_attempts), 0)                as opening_success_rate,

  -- TRADING
  sum(trade_kills)                * 1.0 / nullif(sum(player_rounds), 0)             as trade_kills_per_round,
  sum(traded_teammate_events)     * 1.0 / nullif(sum(player_rounds), 0)             as traded_teammate_per_round,
  sum(trading_total_kills)        * 1.0 / nullif(sum(player_rounds), 0)             as trading_total_per_round,

  -- UTILITY
  sum(util_grenade_damage)        * 1.0 / nullif(sum(player_rounds), 0)             as util_nade_dmg_per_round,
  sum(util_flash_assists)         * 1.0 / nullif(sum(player_rounds), 0)             as util_flash_assists_per_round,
  sum(util_enemy_flash_seconds)   * 1.0 / nullif(sum(player_rounds), 0)             as util_enemy_flash_sec_per_round,
  sum(util_total_actions)         * 1.0 / nullif(sum(player_rounds), 0)             as util_actions_per_round,

  -- CLUTCH
  sum(clutch_wins)                * 1.0 / nullif(sum(clutch_opportunities), 0)      as clutch_win_rate,
  sum(clutch_opportunities)       * 1.0 / nullif(sum(player_rounds), 0)             as clutch_opps_per_round,
  sum(weighted_clutch_points)     * 1.0 / nullif(sum(player_rounds), 0)             as weighted_clutch_per_round,

  -- SNIPING
  sum(sniper_kills)               * 1.0 / nullif(sum(player_rounds), 0)             as sniper_kills_per_round,
  sum(awp_kills)                  * 1.0 / nullif(sum(player_rounds), 0)             as awp_kills_per_round,
  sum(sniper_opening_kills)       * 1.0 / nullif(sum(player_rounds), 0)             as sniper_opening_per_round

from ${filtered_base}
where player_hltv_id is not null
group by player_hltv_id
having sum(player_rounds) >= ${inputs.min_rounds_filter.value}
```

```sql peer_count
select count(*) as n_players
from ${peer_pool}
```

```sql percentile_pool
-- Compute percent_rank() for each axis across the gated peer pool.
-- percent_rank() = (rank - 1) / (n - 1), range [0, 1].
select
  player_hltv_id,
  player_name,
  team_name,
  total_rounds,

  -- raw rates (kept for table display)
  combat_kills_per_round,
  combat_damage_per_round,
  combat_kast_rate,
  opening_kills_per_round,
  opening_deaths_per_round,
  opening_success_rate,
  trade_kills_per_round,
  traded_teammate_per_round,
  trading_total_per_round,
  util_nade_dmg_per_round,
  util_flash_assists_per_round,
  util_enemy_flash_sec_per_round,
  util_actions_per_round,
  clutch_win_rate,
  clutch_opps_per_round,
  weighted_clutch_per_round,
  sniper_kills_per_round,
  awp_kills_per_round,
  sniper_opening_per_round,

  -- RADAR AXES: composite per-axis percentile (0-100)
  -- Combat axis: blend kills + damage + kast rank, take mean percent_rank
  round(100.0 * (
    percent_rank() over (order by combat_kills_per_round)
    + percent_rank() over (order by combat_damage_per_round)
    + percent_rank() over (order by combat_kast_rate)
  ) / 3.0, 1)                                                           as pct_combat,

  -- Entry axis: opening kills/round weighted with success rate
  round(100.0 * (
    percent_rank() over (order by opening_kills_per_round)
    + percent_rank() over (order by opening_success_rate)
  ) / 2.0, 1)                                                           as pct_entry,

  -- Trading axis: trade kills + trading total per round
  round(100.0 * (
    percent_rank() over (order by trade_kills_per_round)
    + percent_rank() over (order by trading_total_per_round)
  ) / 2.0, 1)                                                           as pct_trading,

  -- Utility axis: nade damage + flash assists + enemy blind time + total actions
  round(100.0 * (
    percent_rank() over (order by util_nade_dmg_per_round)
    + percent_rank() over (order by util_flash_assists_per_round)
    + percent_rank() over (order by util_enemy_flash_sec_per_round)
    + percent_rank() over (order by util_actions_per_round)
  ) / 4.0, 1)                                                           as pct_utility,

  -- Clutch axis: win rate + weighted points per round
  round(100.0 * (
    percent_rank() over (order by clutch_win_rate)
    + percent_rank() over (order by weighted_clutch_per_round)
  ) / 2.0, 1)                                                           as pct_clutch,

  -- Sniping axis: sniper kills + awp kills + sniper opening kills per round
  round(100.0 * (
    percent_rank() over (order by sniper_kills_per_round)
    + percent_rank() over (order by awp_kills_per_round)
    + percent_rank() over (order by sniper_opening_per_round)
  ) / 3.0, 1)                                                           as pct_sniping

from ${peer_pool}
```

```sql selected_player
select *
from ${percentile_pool}
where player_hltv_id = ${inputs.player_filter.value}
```

```sql radar_data
-- Unpivot the 6 axis percentiles into rows for ECharts radar series.
select 'Combat'  as axis, pct_combat   as percentile from ${selected_player}
union all
select 'Entry',           pct_entry    as percentile from ${selected_player}
union all
select 'Trading',         pct_trading  as percentile from ${selected_player}
union all
select 'Utility',         pct_utility  as percentile from ${selected_player}
union all
select 'Clutch',          pct_clutch   as percentile from ${selected_player}
union all
select 'Sniping',         pct_sniping  as percentile from ${selected_player}
```

```sql axis_table
-- Per-axis breakdown: raw rate + percentile, for the detail table.
select
  'Combat'                                      as role_axis,
  'Kills/Round + ADR + KAST rate'               as components,
  round(combat_kills_per_round, 3)              as primary_rate,
  'kills/round'                                 as rate_unit,
  pct_combat                                    as percentile
from ${selected_player}
union all
select
  'Entry',
  'Opening Kills/Round + Opening Success %',
  round(opening_kills_per_round, 3),
  'opens/round',
  pct_entry
from ${selected_player}
union all
select
  'Trading',
  'Trade Kills/Round + Total Trading Kills/Round',
  round(trade_kills_per_round, 3),
  'trade kills/round',
  pct_trading
from ${selected_player}
union all
select
  'Utility',
  'Nade Dmg + Flash Assists + Enemy Blind Sec + Total Actions (per round)',
  round(util_nade_dmg_per_round, 2),
  'nade dmg/round',
  pct_utility
from ${selected_player}
union all
select
  'Clutch',
  'Clutch Win Rate + Weighted Clutch Points/Round',
  round(clutch_win_rate, 3),
  'win rate',
  pct_clutch
from ${selected_player}
union all
select
  'Sniping',
  'Sniper Kills + AWP Kills + Sniper Openings (per round)',
  round(sniper_kills_per_round, 3),
  'sniper kills/round',
  pct_sniping
from ${selected_player}
```

```sql detail_rates
-- Full rate breakdown per axis for the expanded detail table.
select
  round(combat_kills_per_round, 3)             as combat_kills_per_round,
  round(combat_damage_per_round, 1)            as adr,
  round(combat_kast_rate * 100, 1)             as kast_pct,
  round(opening_kills_per_round, 3)            as opening_kills_per_round,
  round(opening_success_rate * 100, 1)         as opening_success_pct,
  round(trade_kills_per_round, 3)              as trade_kills_per_round,
  round(trading_total_per_round, 3)            as trading_total_per_round,
  round(util_nade_dmg_per_round, 2)            as nade_dmg_per_round,
  round(util_flash_assists_per_round, 3)       as flash_assists_per_round,
  round(util_enemy_flash_sec_per_round, 2)     as enemy_blind_sec_per_round,
  round(util_actions_per_round, 3)             as util_actions_per_round,
  round(clutch_win_rate * 100, 1)              as clutch_win_pct,
  round(weighted_clutch_per_round, 3)          as weighted_clutch_per_round,
  round(sniper_kills_per_round, 3)             as sniper_kills_per_round,
  round(awp_kills_per_round, 3)                as awp_kills_per_round,
  round(sniper_opening_per_round, 3)           as sniper_opening_per_round,
  total_rounds
from ${selected_player}
```

# Player Role Fingerprint

> Role shape for the selected player vs the filtered peer pool (players meeting the minimum rounds gate). Each axis is the player's **percentile rank (0–100)** within the peer pool, computed from per-round rates. Higher = more prominent in that role.

<Grid cols=3>
  <BigValue data={selected_player} value=player_name title="Player" />
  <BigValue data={selected_player} value=team_name title="Team" />
  <BigValue data={selected_player} value=total_rounds title="Rounds in Filter" fmt=num0 />
</Grid>

<Grid cols=3>
  <BigValue data={peer_count} value=n_players title="Peer Pool Size" fmt=num0 />
  <BigValue data={selected_player} value=pct_combat title="Combat Percentile" fmt=num1 />
  <BigValue data={selected_player} value=pct_sniping title="Sniping Percentile" fmt=num1 />
</Grid>

## Role Radar

> Spider chart of the player's percentile (0–100) on each of the 6 role axes. A balanced hexagon = all-rounder; spikes reveal specialisation.

{#if selected_player.length > 0}

<ECharts config={
  {
    backgroundColor: 'transparent',
    radar: {
      indicator: [
        { name: 'Combat',  max: 100 },
        { name: 'Entry',   max: 100 },
        { name: 'Trading', max: 100 },
        { name: 'Utility', max: 100 },
        { name: 'Clutch',  max: 100 },
        { name: 'Sniping', max: 100 }
      ],
      shape: 'polygon',
      splitNumber: 5,
      axisName: {
        color: '#555',
        fontSize: 13,
        fontWeight: 'bold'
      },
      splitLine: {
        lineStyle: { color: ['#e0e0e0','#d4d4d4','#c8c8c8','#bcbcbc','#b0b0b0'] }
      },
      splitArea: {
        areaStyle: { color: ['rgba(250,250,250,0.3)','rgba(220,220,220,0.3)','rgba(195,195,195,0.3)','rgba(170,170,170,0.3)','rgba(145,145,145,0.3)'] }
      },
      axisLine: { lineStyle: { color: '#aaa' } }
    },
    series: [
      {
        type: 'radar',
        name: 'Role Fingerprint',
        data: [
          {
            value: [
              selected_player[0].pct_combat,
              selected_player[0].pct_entry,
              selected_player[0].pct_trading,
              selected_player[0].pct_utility,
              selected_player[0].pct_clutch,
              selected_player[0].pct_sniping
            ],
            name: selected_player[0].player_name,
            areaStyle: { opacity: 0.25, color: '#1d6fa4' },
            lineStyle: { color: '#1d6fa4', width: 2 },
            itemStyle: { color: '#1d6fa4' },
            label: {
              show: true,
              formatter: function(p) { return p.value != null ? p.value.toFixed(0) : ''; },
              fontSize: 11,
              color: '#1d6fa4',
              fontWeight: 'bold'
            }
          }
        ]
      }
    ],
    tooltip: {
      trigger: 'item',
      formatter: function(p) {
        var axes = ['Combat','Entry','Trading','Utility','Clutch','Sniping'];
        var vals = p.value;
        var out = p.name + '<br/>';
        for (var i = 0; i < axes.length; i++) {
          out += axes[i] + ': <b>' + vals[i].toFixed(1) + '</b>p<br/>';
        }
        return out;
      }
    }
  }
} />

{:else}

> No data for this player in the current filter. Try widening the date range, relaxing filters, or lowering the minimum rounds gate.

{/if}

## Axis Percentile Summary

<DataTable data={axis_table}>
  <Column id=role_axis title="Role Axis" />
  <Column id=components title="Components" />
  <Column id=primary_rate title="Primary Rate" fmt=num3 />
  <Column id=rate_unit title="Unit" />
  <Column id=percentile title="Percentile (0–100)" fmt=num1 />
</DataTable>

## Raw Rates Detail

<DataTable data={detail_rates}>
  <Column id=total_rounds title="Rounds" fmt=num0 />
  <Column id=combat_kills_per_round title="Kills/Rd" fmt=num3 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=kast_pct title="KAST %" fmt=num1 />
  <Column id=opening_kills_per_round title="Opens/Rd" fmt=num3 />
  <Column id=opening_success_pct title="Open Succ%" fmt=num1 />
  <Column id=trade_kills_per_round title="Trade K/Rd" fmt=num3 />
  <Column id=trading_total_per_round title="Trade Tot/Rd" fmt=num3 />
  <Column id=nade_dmg_per_round title="Nade Dmg/Rd" fmt=num2 />
  <Column id=flash_assists_per_round title="Flash Ast/Rd" fmt=num3 />
  <Column id=enemy_blind_sec_per_round title="Blind Sec/Rd" fmt=num2 />
  <Column id=util_actions_per_round title="Util Act/Rd" fmt=num3 />
  <Column id=clutch_win_pct title="Clutch Win%" fmt=num1 />
  <Column id=weighted_clutch_per_round title="Wt Clutch/Rd" fmt=num3 />
  <Column id=sniper_kills_per_round title="Sniper K/Rd" fmt=num3 />
  <Column id=awp_kills_per_round title="AWP K/Rd" fmt=num3 />
  <Column id=sniper_opening_per_round title="Sniper Open/Rd" fmt=num3 />
</DataTable>

## Full Peer Pool Percentile Rankings

<DataTable data={percentile_pool} search sort="pct_combat desc">
  <Column id=player_name title="Player" />
  <Column id=team_name title="Team" />
  <Column id=total_rounds title="Rounds" fmt=num0 />
  <Column id=pct_combat title="Combat" fmt=num1 />
  <Column id=pct_entry title="Entry" fmt=num1 />
  <Column id=pct_trading title="Trading" fmt=num1 />
  <Column id=pct_utility title="Utility" fmt=num1 />
  <Column id=pct_clutch title="Clutch" fmt=num1 />
  <Column id=pct_sniping title="Sniping" fmt=num1 />
</DataTable>
