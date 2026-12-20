create schema if not exists evidence_views;

create or replace view evidence_views.v_player_role_fingerprint as
-- Grain = the 7 non-team role-contract keys
-- (match_date,event_name,map_name,player_hltv_id,player_side,half_number,buy_type).
-- Spine = spine_agg, which collapses v_role_player_filter_contract to those 7 keys
-- (player_rounds summed, team_hltv_id/team_name/player_name chosen via max_by on
-- latest_match_datetime). This eliminates the team-identity-flicker fan-out: when a
-- player appears under two team_hltv_id values in one slice (~2.8% of multi-map
-- pairs), the spine emits ONE row, so the six axis numerators are joined 1:1 and
-- are not double-counted.
-- Each axis source is also PRE-AGGREGATED (sum) to those 7 keys in its own CTE
-- BEFORE the join (each CTE is unique on the 7 keys).
-- Numerators COALESCE to 0 (a player absent from a role view for a slice
-- contributed 0). Page derives each axis as a per-round rate then PERCENT_RANK
-- percentile vs the peer pool.
with spine_agg as (
  select
    match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type,
    max_by(team_hltv_id, latest_match_datetime)  as team_hltv_id,
    max_by(team_name, latest_match_datetime)      as team_name,
    max_by(team_canonical_name, latest_match_datetime) as team_canonical_name,
    max_by(player_name, latest_match_datetime)    as player_name,
    sum(player_rounds)                            as player_rounds
  from evidence_views.v_role_player_filter_contract
  group by match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type
),
combat as (
  select
    match_date,
    event_name,
    map_name,
    player_hltv_id,
    player_side,
    half_number,
    coalesce(buy_type, 'unknown') as buy_type,
    sum(kills)        as combat_kills,
    sum(damage_dealt) as combat_damage,
    sum(kast_round)   as combat_kast_rounds
  from evidence_views.v_player_round_combat
  where player_hltv_id is not null
  group by
    match_date, event_name, map_name, player_hltv_id, player_side, half_number, coalesce(buy_type, 'unknown')
),
opening_agg as (
  select
    match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type,
    sum(opening_kills)    as opening_kills,
    sum(opening_deaths)   as opening_deaths,
    sum(opening_attempts) as opening_attempts
  from evidence_views.v_player_opening_metrics
  group by match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type
),
trading_agg as (
  select
    match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type,
    sum(trade_kills)            as trade_kills,
    sum(traded_teammate_events) as traded_teammate_events,
    sum(total_kills)            as total_kills
  from evidence_views.v_player_trading_metrics
  group by match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type
),
utility_agg as (
  select
    match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type,
    sum(grenade_damage)               as grenade_damage,
    sum(flash_assists)                as flash_assists,
    sum(enemy_flash_duration_seconds) as enemy_flash_duration_seconds,
    sum(total_utility_actions)        as total_utility_actions
  from evidence_views.v_player_utility_metrics
  group by match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type
),
clutch_agg as (
  select
    match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type,
    sum(clutch_opportunities)   as clutch_opportunities,
    sum(clutch_wins)            as clutch_wins,
    sum(weighted_clutch_points) as weighted_clutch_points
  from evidence_views.v_player_clutching_metrics
  group by match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type
),
sniping_agg as (
  select
    match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type,
    sum(sniper_kills)         as sniper_kills,
    sum(awp_kills)            as awp_kills,
    sum(sniper_opening_kills) as sniper_opening_kills
  from evidence_views.v_player_sniping_metrics
  group by match_date, event_name, map_name, player_hltv_id, player_side, half_number, buy_type
)
select
  c.match_date,
  c.event_name,
  c.map_name,
  c.team_hltv_id,
  c.player_hltv_id,
  c.player_side,
  c.half_number,
  c.buy_type,
  c.player_name,
  coalesce(c.team_canonical_name, c.team_name, concat('team_', c.team_hltv_id)) as team_name,
  c.player_rounds,
  coalesce(cb.combat_kills,              0) as combat_kills,
  coalesce(cb.combat_damage,             0) as combat_damage,
  coalesce(cb.combat_kast_rounds,        0) as combat_kast_rounds,
  coalesce(oa.opening_kills,             0) as opening_kills,
  coalesce(oa.opening_deaths,            0) as opening_deaths,
  coalesce(oa.opening_attempts,          0) as opening_attempts,
  coalesce(ta.trade_kills,               0) as trade_kills,
  coalesce(ta.traded_teammate_events,    0) as traded_teammate_events,
  coalesce(ta.total_kills,               0) as trading_total_kills,
  coalesce(ua.grenade_damage,            0) as util_grenade_damage,
  coalesce(ua.flash_assists,             0) as util_flash_assists,
  coalesce(ua.enemy_flash_duration_seconds, 0) as util_enemy_flash_seconds,
  coalesce(ua.total_utility_actions,     0) as util_total_actions,
  coalesce(cla.clutch_opportunities,     0) as clutch_opportunities,
  coalesce(cla.clutch_wins,              0) as clutch_wins,
  coalesce(cla.weighted_clutch_points,   0) as weighted_clutch_points,
  coalesce(sna.sniper_kills,             0) as sniper_kills,
  coalesce(sna.awp_kills,                0) as awp_kills,
  coalesce(sna.sniper_opening_kills,     0) as sniper_opening_kills
from spine_agg c
left join combat cb
  on cb.match_date     = c.match_date
 and cb.event_name     = c.event_name
 and cb.map_name       = c.map_name
 and cb.player_hltv_id = c.player_hltv_id
 and cb.player_side    = c.player_side
 and cb.half_number    = c.half_number
 and cb.buy_type       = c.buy_type
left join opening_agg oa
  on oa.match_date     = c.match_date
 and oa.event_name     = c.event_name
 and oa.map_name       = c.map_name
 and oa.player_hltv_id = c.player_hltv_id
 and oa.player_side    = c.player_side
 and oa.half_number    = c.half_number
 and oa.buy_type       = c.buy_type
left join trading_agg ta
  on ta.match_date     = c.match_date
 and ta.event_name     = c.event_name
 and ta.map_name       = c.map_name
 and ta.player_hltv_id = c.player_hltv_id
 and ta.player_side    = c.player_side
 and ta.half_number    = c.half_number
 and ta.buy_type       = c.buy_type
left join utility_agg ua
  on ua.match_date     = c.match_date
 and ua.event_name     = c.event_name
 and ua.map_name       = c.map_name
 and ua.player_hltv_id = c.player_hltv_id
 and ua.player_side    = c.player_side
 and ua.half_number    = c.half_number
 and ua.buy_type       = c.buy_type
left join clutch_agg cla
  on cla.match_date     = c.match_date
 and cla.event_name     = c.event_name
 and cla.map_name       = c.map_name
 and cla.player_hltv_id = c.player_hltv_id
 and cla.player_side    = c.player_side
 and cla.half_number    = c.half_number
 and cla.buy_type       = c.buy_type
left join sniping_agg sna
  on sna.match_date     = c.match_date
 and sna.event_name     = c.event_name
 and sna.map_name       = c.map_name
 and sna.player_hltv_id = c.player_hltv_id
 and sna.player_side    = c.player_side
 and sna.half_number    = c.half_number
 and sna.buy_type       = c.buy_type
