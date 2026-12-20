create schema if not exists evidence_views;

create or replace view evidence_views.v_player_entrying_metrics as
with filter_dims as (
  select distinct
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    half_number,
    buy_type
  from evidence_views.v_player_round_combat
  where player_steam_id is not null
    and half_number is not null
    and buy_type is not null
),
trade_deaths as (
  select
    match_key,
    map_partition,
    round_num,
    traded_player_steam_id,
    count(distinct death_event_key) as trade_death_events
  from gold.gold_trades
  where traded_player_steam_id is not null
  group by
    match_key,
    map_partition,
    round_num,
    traded_player_steam_id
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
    prs.deaths,
    prs.got_traded,
    prs.opening_death,
    prs.assists,
    prs.has_assist,
    coalesce(td.trade_death_events, 0) as trade_death_events
  from gold.gold_player_round_stats prs
  join filter_dims fd
    on fd.match_key = prs.match_key
   and fd.map_partition = prs.map_partition
   and fd.round_num = prs.round_num
   and fd.player_steam_id = prs.player_steam_id
  left join trade_deaths td
    on td.match_key = prs.match_key
   and td.map_partition = prs.map_partition
   and td.round_num = prs.round_num
   and td.traded_player_steam_id = prs.player_steam_id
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
  max_by(source_team_hltv_id, match_datetime) as source_team_hltv_id,
  max_by(source_team_id, match_datetime) as source_team_id,
  min(match_datetime) as first_match_datetime,
  max(match_datetime) as latest_match_datetime,
  count(*) as player_rounds,
  sum(coalesce(deaths, 0)) as deaths,
  sum(coalesce(got_traded, 0)) as got_traded_rounds,
  sum(case when trade_death_events > 0 then 1 else 0 end) as gold_trade_confirmed_death_rounds,
  sum(coalesce(opening_death, 0)) as opening_death_rounds,
  sum(case when coalesce(opening_death, 0) = 1 and coalesce(got_traded, 0) = 1 then 1 else 0 end) as opening_deaths_traded_rounds,
  sum(case when coalesce(opening_death, 0) = 1 and trade_death_events > 0 then 1 else 0 end) as opening_deaths_trade_confirmed_rounds,
  sum(coalesce(assists, 0)) as assists,
  sum(coalesce(has_assist, 0)) as support_rounds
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
