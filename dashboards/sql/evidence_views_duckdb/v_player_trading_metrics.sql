create schema if not exists evidence_views;

create or replace view evidence_views.v_player_trading_metrics as
with filter_dims as (
  select distinct
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    half_number,
    buy_type,
    team_tier,
    team_world_rank
  from evidence_views.v_player_round_combat
  where player_steam_id is not null
    and half_number is not null
    and buy_type is not null
),
trade_kill_events as (
  select
    match_key,
    map_partition,
    round_num,
    trade_event_key,
    trade_killer_steam_id,
    max_by(trade_speed_bucket, trade_kill_tick) as trade_speed_bucket,
    avg(time_to_trade_seconds) as time_to_trade_seconds,
    count(distinct death_event_key) as traded_teammate_events,
    count(distinct traded_player_steam_id) as distinct_traded_teammates
  from gold.gold_trades
  where trade_killer_steam_id is not null
    and trade_event_key is not null
  group by
    match_key,
    map_partition,
    round_num,
    trade_event_key,
    trade_killer_steam_id
),
trade_kills_by_round as (
  select
    match_key,
    map_partition,
    round_num,
    trade_killer_steam_id,
    count(*) as trade_kills,
    sum(time_to_trade_seconds) as time_to_trade_seconds_sum,
    sum(traded_teammate_events) as traded_teammate_events,
    sum(distinct_traded_teammates) as distinct_traded_teammates,
    sum(case when trade_speed_bucket = 'instant' then 1 else 0 end) as instant_trade_kills,
    sum(case when trade_speed_bucket = 'fast' then 1 else 0 end) as fast_trade_kills,
    sum(case when trade_speed_bucket = 'late' then 1 else 0 end) as late_trade_kills,
    sum(case when trade_speed_bucket is null or trade_speed_bucket not in ('instant', 'fast', 'late') then 1 else 0 end) as unbucketed_trade_kills
  from trade_kill_events
  group by
    match_key,
    map_partition,
    round_num,
    trade_killer_steam_id
),
normalized_player_rounds as (
  select
    prs.match_date,
    prs.match_datetime,
    prs.event_name,
    prs.map_name,
    case
      when prs.player_team_hltv_id is not null then prs.player_team_hltv_id
      when prs.player_team_id is not null then -abs(prs.player_team_id)
    end as team_hltv_id,
    case
      when prs.player_team_hltv_id is not null then 'hltv'
      when prs.player_team_id is not null then 'transient_team_id'
    end as team_identity_source,
    prs.player_team_hltv_id as source_team_hltv_id,
    prs.player_team_id as source_team_id,
    coalesce(prs.team_canonical_name, prs.player_clan_name, prs.clan_name, concat('team_', prs.player_team_id)) as team_name,
    prs.player_hltv_id,
    coalesce(prs.player_canonical_name, prs.player_name) as player_name,
    prs.player_side,
    fd.half_number,
    fd.buy_type,
    fd.team_tier,
    fd.team_world_rank,
    prs.kills,
    prs.assists,
    prs.has_assist,
    prs.damage_dealt,
    coalesce(tkr.trade_kills, 0) as trade_kills,
    coalesce(tkr.time_to_trade_seconds_sum, 0e0) as time_to_trade_seconds_sum,
    coalesce(tkr.traded_teammate_events, 0) as traded_teammate_events,
    coalesce(tkr.distinct_traded_teammates, 0) as distinct_traded_teammates,
    coalesce(tkr.instant_trade_kills, 0) as instant_trade_kills,
    coalesce(tkr.fast_trade_kills, 0) as fast_trade_kills,
    coalesce(tkr.late_trade_kills, 0) as late_trade_kills,
    coalesce(tkr.unbucketed_trade_kills, 0) as unbucketed_trade_kills
  from gold.gold_player_round_stats prs
  join filter_dims fd
    on fd.match_key = prs.match_key
   and fd.map_partition = prs.map_partition
   and fd.round_num = prs.round_num
   and fd.player_steam_id = prs.player_steam_id
  left join trade_kills_by_round tkr
    on tkr.match_key = prs.match_key
   and tkr.map_partition = prs.map_partition
   and tkr.round_num = prs.round_num
   and tkr.trade_killer_steam_id = prs.player_steam_id
  where prs.match_date is not null
    and prs.event_name is not null
    and prs.map_name is not null
    and prs.player_hltv_id is not null
    and (prs.player_team_hltv_id is not null or prs.player_team_id is not null)
    and prs.player_side is not null
)
select
  match_date,
  event_name,
  map_name,
  team_hltv_id,
  player_hltv_id,
  player_side,
  half_number,
  buy_type,
  max_by(player_name, match_datetime) as player_name,
  max_by(team_name, match_datetime) as team_name,
  team_identity_source,
  max_by(team_tier, match_datetime) as team_tier,
  max_by(team_world_rank, match_datetime) as team_world_rank,
  max_by(source_team_hltv_id, match_datetime) as source_team_hltv_id,
  max_by(source_team_id, match_datetime) as source_team_id,
  min(match_datetime) as first_match_datetime,
  max(match_datetime) as latest_match_datetime,
  count(*) as player_rounds,
  sum(coalesce(kills, 0)) as total_kills,
  sum(coalesce(assists, 0)) as assists,
  sum(coalesce(has_assist, 0)) as assist_rounds,
  sum(coalesce(damage_dealt, 0)) as damage_dealt,
  sum(trade_kills) as trade_kills,
  sum(time_to_trade_seconds_sum) as time_to_trade_seconds_sum,
  sum(traded_teammate_events) as traded_teammate_events,
  sum(distinct_traded_teammates) as distinct_traded_teammates,
  sum(instant_trade_kills) as instant_trade_kills,
  sum(fast_trade_kills) as fast_trade_kills,
  sum(late_trade_kills) as late_trade_kills,
  sum(unbucketed_trade_kills) as unbucketed_trade_kills
from normalized_player_rounds
group by
  match_date,
  event_name,
  map_name,
  team_hltv_id,
  player_hltv_id,
  player_side,
  half_number,
  buy_type,
  team_identity_source
