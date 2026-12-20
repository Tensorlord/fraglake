---
title: Player vs Opponent / Matchup
---

```sql combat_base
select *
from duckdb_main.player_round_combat
```

```sql match_base
select
  match_id,
  map_partition,
  match_date,
  map_name,
  event_name,
  player_hltv_id,
  team_hltv_id,
  player_steam_id,
  player_name,
  opponent_hltv_id,
  opponent_name
from duckdb_main.player_match_summary
where player_steam_id is not null
  and opponent_hltv_id is not null
  and player_hltv_id is not null
  and team_hltv_id is not null
```

```sql player_options
select distinct
  mb.player_steam_id,
  mb.player_name
from ${match_base} mb
where mb.player_steam_id is not null
  and mb.player_name is not null
order by mb.player_name
```

<DateRange
  name=date_filter
  title="Date Range"
  data={combat_base}
  dates=match_date
/>

<Dropdown
  name=player_filter
  title="Player"
  data={player_options}
  value=player_steam_id
  label=player_name
/>

```sql player_combat_with_opponent
select
  cb.match_date,
  cb.event_name,
  cb.map_name,
  cb.team_hltv_id,
  cb.player_hltv_id,
  cb.player_side,
  cb.half_number,
  cb.buy_type,
  cb.player_rounds,
  cb.kills,
  cb.rounds_with_kill,
  cb.team_round_wins,
  cb.kills_on_team_round_wins,
  cb.damage_dealt,
  cb.damage_on_team_round_wins,
  cb.multikill_rounds,
  cb.kast_rounds,
  cb.survived_rounds,
  cb.opening_kill_rounds,
  cb.opening_death_rounds,
  mb.opponent_hltv_id,
  mb.opponent_name
from ${combat_base} cb
join ${match_base} mb
  on cb.match_id = mb.match_id
  and cb.map_partition = mb.map_partition
  and cb.player_hltv_id = mb.player_hltv_id
where mb.player_steam_id = '${inputs.player_filter.value}'
  and cast(cb.match_date as date) between '${inputs.date_filter.start}'::date and '${inputs.date_filter.end}'::date
```

```sql overall_kpis
select
  sum(player_rounds)                                              as player_rounds,
  sum(kills) * 1.0 / nullif(sum(player_rounds), 0)               as kpr,
  sum(damage_dealt) * 1.0 / nullif(sum(player_rounds), 0)        as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(player_rounds), 0)         as kast_rate,
  sum(multikill_rounds) * 1.0 / nullif(sum(player_rounds), 0)    as multikill_rate,
  sum(opening_kill_rounds) * 1.0 / nullif(sum(player_rounds), 0) as opening_kill_rate,
  sum(survived_rounds) * 1.0 / nullif(sum(player_rounds), 0)     as survival_rate
from ${player_combat_with_opponent}
```

```sql opponent_splits
select
  opponent_hltv_id,
  opponent_name,
  sum(player_rounds)                                              as player_rounds,
  sum(kills) * 1.0 / nullif(sum(player_rounds), 0)               as kpr,
  sum(damage_dealt) * 1.0 / nullif(sum(player_rounds), 0)        as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(player_rounds), 0)         as kast_rate,
  sum(multikill_rounds) * 1.0 / nullif(sum(player_rounds), 0)    as multikill_rate,
  sum(opening_kill_rounds) * 1.0 / nullif(sum(player_rounds), 0) as opening_kill_rate,
  sum(kills_on_team_round_wins) * 1.0
    / nullif(sum(team_round_wins), 0)                            as kills_on_wins,
  sum(survived_rounds) * 1.0 / nullif(sum(player_rounds), 0)     as survival_rate
from ${player_combat_with_opponent}
where opponent_hltv_id is not null
  and opponent_name is not null
group by opponent_hltv_id, opponent_name
having sum(player_rounds) >= 20
order by player_rounds desc
```

```sql kpr_by_opponent
select
  opponent_name,
  sum(player_rounds)                                        as player_rounds,
  sum(kills) * 1.0 / nullif(sum(player_rounds), 0)         as kpr
from ${player_combat_with_opponent}
where opponent_hltv_id is not null
  and opponent_name is not null
group by opponent_name
having sum(player_rounds) >= 20
order by kpr desc
```

```sql overall_kpr_scalar
select sum(kills) * 1.0 / nullif(sum(player_rounds), 0) as overall_kpr
from ${player_combat_with_opponent}
```

```sql strong_vs_weak
select
  case
    when kpr > (select overall_kpr from ${overall_kpr_scalar}) then 'Above Average'
    else 'Below Average'
  end as performance_bucket,
  count(*) as opponents_faced,
  sum(player_rounds) as total_rounds,
  sum(kills) * 1.0 / nullif(sum(player_rounds), 0)      as avg_kpr,
  sum(damage_dealt) * 1.0 / nullif(sum(player_rounds), 0) as avg_adr,
  sum(kast_rounds) * 1.0 / nullif(sum(player_rounds), 0)  as avg_kast_rate
from (
  select
    opponent_name,
    sum(player_rounds) as player_rounds,
    sum(kills) as kills,
    sum(damage_dealt) as damage_dealt,
    sum(kast_rounds) as kast_rounds,
    sum(kills) * 1.0 / nullif(sum(player_rounds), 0) as kpr
  from ${player_combat_with_opponent}
  where opponent_hltv_id is not null
    and opponent_name is not null
  group by opponent_name
  having sum(player_rounds) >= 20
)
group by performance_bucket
order by performance_bucket desc
```

```sql event_tier_breakdown
select
  -- Event tier is ESTIMATED from event_name keywords — treat as approximate
  case
    when lower(event_name) like '%major%'
      then '1 — Major (estimated)'
    when lower(event_name) like '%blast%'
      or lower(event_name) like '%esl pro%'
      or lower(event_name) like '%iem cologne%'
      or lower(event_name) like '%iem katowice%'
      or lower(event_name) like '%iem dallas%'
      or lower(event_name) like '%pgl cs2%'
      or lower(event_name) like '%faze clan invitational%'
      or lower(event_name) like '%faceit champions%'
      then '2 — S-tier (estimated)'
    when lower(event_name) like '%esl%'
      or lower(event_name) like '%iem%'
      or lower(event_name) like '%esea%'
      or lower(event_name) like '%lans%'
      or lower(event_name) like '%open%'
      then '3 — A-tier (estimated)'
    else '4 — Other / Online (estimated)'
  end as event_tier,
  event_name,
  sum(player_rounds)                                              as player_rounds,
  sum(kills) * 1.0 / nullif(sum(player_rounds), 0)               as kpr,
  sum(damage_dealt) * 1.0 / nullif(sum(player_rounds), 0)        as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(player_rounds), 0)         as kast_rate,
  sum(multikill_rounds) * 1.0 / nullif(sum(player_rounds), 0)    as multikill_rate
from ${player_combat_with_opponent}
where event_name is not null
group by event_tier, event_name
order by event_tier, player_rounds desc
```

```sql event_tier_summary
select
  event_tier,
  sum(player_rounds)                                              as player_rounds,
  sum(kills) * 1.0 / nullif(sum(player_rounds), 0)               as kpr,
  sum(damage_dealt) * 1.0 / nullif(sum(player_rounds), 0)        as adr,
  sum(kast_rounds) * 1.0 / nullif(sum(player_rounds), 0)         as kast_rate,
  sum(multikill_rounds) * 1.0 / nullif(sum(player_rounds), 0)    as multikill_rate,
  count(distinct event_name)                                      as events_in_tier
from (
  select
    case
      when lower(event_name) like '%major%'
        then '1 — Major (estimated)'
      when lower(event_name) like '%blast%'
        or lower(event_name) like '%esl pro%'
        or lower(event_name) like '%iem cologne%'
        or lower(event_name) like '%iem katowice%'
        or lower(event_name) like '%iem dallas%'
        or lower(event_name) like '%pgl cs2%'
        or lower(event_name) like '%faze clan invitational%'
        or lower(event_name) like '%faceit champions%'
        then '2 — S-tier (estimated)'
      when lower(event_name) like '%esl%'
        or lower(event_name) like '%iem%'
        or lower(event_name) like '%esea%'
        or lower(event_name) like '%lans%'
        or lower(event_name) like '%open%'
        then '3 — A-tier (estimated)'
      else '4 — Other / Online (estimated)'
    end as event_tier,
    event_name,
    player_rounds,
    kills,
    damage_dealt,
    kast_rounds,
    multikill_rounds
  from ${player_combat_with_opponent}
  where event_name is not null
)
group by event_tier
order by event_tier
```

# Player vs Opponent / Matchup

> **Event tier labels are estimated** from event name keywords and are not authoritative.

## Overall Performance

<Grid cols=4>
  <BigValue data={overall_kpis} value=player_rounds title="Player Rounds" fmt=num0 />
  <BigValue data={overall_kpis} value=kpr title="Kills / Round" fmt=num2 />
  <BigValue data={overall_kpis} value=adr title="Damage / Round" fmt=num1 />
  <BigValue data={overall_kpis} value=kast_rate title="KAST Rate" fmt=pct1 />
</Grid>

<Grid cols=3>
  <BigValue data={overall_kpis} value=multikill_rate title="Multikill Rate" fmt=pct1 />
  <BigValue data={overall_kpis} value=opening_kill_rate title="Opening Kill Rate" fmt=pct1 />
  <BigValue data={overall_kpis} value=survival_rate title="Survival Rate" fmt=pct1 />
</Grid>

## KPR by Opponent

> Opponents with fewer than 20 rounds excluded.

<BarChart
  data={kpr_by_opponent}
  x=opponent_name
  y=kpr
  title="Kills per Round by Opponent (min 20 rounds)"
  yFmt=num2
  swapXY=true
/>

## Strong-vs-Weak Splits

> Buckets opponents by whether KPR vs that opponent is above or below this player's overall KPR in the selected window. Opponents with fewer than 20 rounds excluded.

<Grid cols=2>
  <BigValue data={strong_vs_weak} value=opponents_faced title="Opponents in Bucket" fmt=num0 />
  <BigValue data={strong_vs_weak} value=total_rounds title="Total Rounds" fmt=num0 />
</Grid>

<DataTable data={strong_vs_weak}>
  <Column id=performance_bucket title="Performance Bucket" />
  <Column id=opponents_faced title="Distinct Opponents" fmt=num0 />
  <Column id=total_rounds title="Rounds" fmt=num0 />
  <Column id=avg_kpr title="Avg KPR" fmt=num2 />
  <Column id=avg_adr title="Avg ADR" fmt=num1 />
  <Column id=avg_kast_rate title="Avg KAST" fmt=pct1 />
</DataTable>

## Opponent Split Table

> Minimum 20 rounds per opponent required.

<DataTable data={opponent_splits} search sort="player_rounds desc">
  <Column id=opponent_name title="Opponent" />
  <Column id=player_rounds title="Rounds" fmt=num0 />
  <Column id=kpr title="KPR" fmt=num2 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=kast_rate title="KAST" fmt=pct1 />
  <Column id=multikill_rate title="Multikill %" fmt=pct1 />
  <Column id=opening_kill_rate title="Opening Kill %" fmt=pct1 />
  <Column id=kills_on_wins title="Kills on Team Wins" fmt=num2 />
  <Column id=survival_rate title="Survival %" fmt=pct1 />
</DataTable>

## Event Tier Summary

> Tier labels are **estimated** heuristics from event name keywords — not sourced from HLTV tier data.

<DataTable data={event_tier_summary} sort="event_tier">
  <Column id=event_tier title="Tier (estimated)" />
  <Column id=events_in_tier title="Events" fmt=num0 />
  <Column id=player_rounds title="Rounds" fmt=num0 />
  <Column id=kpr title="KPR" fmt=num2 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=kast_rate title="KAST" fmt=pct1 />
  <Column id=multikill_rate title="Multikill %" fmt=pct1 />
</DataTable>

## Event Breakdown

<DataTable data={event_tier_breakdown} search sort="player_rounds desc">
  <Column id=event_tier title="Tier (estimated)" />
  <Column id=event_name title="Event" />
  <Column id=player_rounds title="Rounds" fmt=num0 />
  <Column id=kpr title="KPR" fmt=num2 />
  <Column id=adr title="ADR" fmt=num1 />
  <Column id=kast_rate title="KAST" fmt=pct1 />
  <Column id=multikill_rate title="Multikill %" fmt=pct1 />
</DataTable>
