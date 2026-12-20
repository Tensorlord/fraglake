create schema if not exists evidence_views;

create or replace view evidence_views.v_player_clutching_metrics as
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
clutch_events_by_bucket as (
  select
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    opponents_alive,
    max(coalesce(clutch_win, 0)) as clutch_win
  from gold.gold_clutch_events
  where player_steam_id is not null
    and opponents_alive between 1 and 5
  group by
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    opponents_alive
),
clutch_events_by_round as (
  select
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    count(*) as clutch_opportunities,
    sum(clutch_win) as clutch_wins,
    sum(case when opponents_alive = 1 then 1 else 0 end) as clutch_1v1_attempts,
    sum(case when opponents_alive = 1 then clutch_win else 0 end) as clutch_1v1_wins,
    sum(case when opponents_alive = 2 then 1 else 0 end) as clutch_1v2_attempts,
    sum(case when opponents_alive = 2 then clutch_win else 0 end) as clutch_1v2_wins,
    sum(case when opponents_alive = 3 then 1 else 0 end) as clutch_1v3_attempts,
    sum(case when opponents_alive = 3 then clutch_win else 0 end) as clutch_1v3_wins,
    sum(case when opponents_alive = 4 then 1 else 0 end) as clutch_1v4_attempts,
    sum(case when opponents_alive = 4 then clutch_win else 0 end) as clutch_1v4_wins,
    sum(case when opponents_alive = 5 then 1 else 0 end) as clutch_1v5_attempts,
    sum(case when opponents_alive = 5 then clutch_win else 0 end) as clutch_1v5_wins,
    sum(case when clutch_win = 1 then opponents_alive else 0 end) as weighted_clutch_points
  from clutch_events_by_bucket
  group by
    match_key,
    map_partition,
    round_num,
    player_steam_id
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
    coalesce(cer.clutch_opportunities, 0) as clutch_opportunities,
    coalesce(cer.clutch_wins, 0) as clutch_wins,
    coalesce(cer.clutch_1v1_attempts, 0) as clutch_1v1_attempts,
    coalesce(cer.clutch_1v1_wins, 0) as clutch_1v1_wins,
    coalesce(cer.clutch_1v2_attempts, 0) as clutch_1v2_attempts,
    coalesce(cer.clutch_1v2_wins, 0) as clutch_1v2_wins,
    coalesce(cer.clutch_1v3_attempts, 0) as clutch_1v3_attempts,
    coalesce(cer.clutch_1v3_wins, 0) as clutch_1v3_wins,
    coalesce(cer.clutch_1v4_attempts, 0) as clutch_1v4_attempts,
    coalesce(cer.clutch_1v4_wins, 0) as clutch_1v4_wins,
    coalesce(cer.clutch_1v5_attempts, 0) as clutch_1v5_attempts,
    coalesce(cer.clutch_1v5_wins, 0) as clutch_1v5_wins,
    coalesce(cer.weighted_clutch_points, 0) as weighted_clutch_points
  from gold.gold_player_round_stats prs
  join filter_dims fd
    on fd.match_key = prs.match_key
   and fd.map_partition = prs.map_partition
   and fd.round_num = prs.round_num
   and fd.player_steam_id = prs.player_steam_id
  left join clutch_events_by_round cer
    on cer.match_key = prs.match_key
   and cer.map_partition = prs.map_partition
   and cer.round_num = prs.round_num
   and cer.player_steam_id = prs.player_steam_id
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
  sum(clutch_opportunities) as clutch_opportunities,
  sum(clutch_wins) as clutch_wins,
  sum(clutch_1v1_attempts) as clutch_1v1_attempts,
  sum(clutch_1v1_wins) as clutch_1v1_wins,
  sum(clutch_1v2_attempts) as clutch_1v2_attempts,
  sum(clutch_1v2_wins) as clutch_1v2_wins,
  sum(clutch_1v3_attempts) as clutch_1v3_attempts,
  sum(clutch_1v3_wins) as clutch_1v3_wins,
  sum(clutch_1v4_attempts) as clutch_1v4_attempts,
  sum(clutch_1v4_wins) as clutch_1v4_wins,
  sum(clutch_1v5_attempts) as clutch_1v5_attempts,
  sum(clutch_1v5_wins) as clutch_1v5_wins,
  sum(weighted_clutch_points) as weighted_clutch_points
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
