create schema if not exists evidence_views;

create or replace view evidence_views.v_player_sniping_metrics as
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
sniper_weapon_usage_by_round as (
  select
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    sum(coalesce(kills, 0)) as sniper_kills,
    sum(coalesce(shots_fired, 0)) as sniper_shots_fired,
    sum(coalesce(headshot_kills, 0)) as sniper_headshot_kills,
    sum(case when weapon = 'AWP' then coalesce(kills, 0) else 0 end) as awp_kills,
    sum(case when weapon = 'AWP' then coalesce(shots_fired, 0) else 0 end) as awp_shots_fired,
    sum(case when weapon = 'AWP' then coalesce(headshot_kills, 0) else 0 end) as awp_headshot_kills,
    sum(case when weapon = 'SSG 08' then coalesce(kills, 0) else 0 end) as ssg08_kills,
    sum(case when weapon = 'SSG 08' then coalesce(shots_fired, 0) else 0 end) as ssg08_shots_fired,
    sum(case when weapon = 'SSG 08' then coalesce(headshot_kills, 0) else 0 end) as ssg08_headshot_kills
  from gold.gold_weapon_usage
  where weapon in ('AWP', 'SSG 08')
    and player_steam_id is not null
  group by
    match_key,
    map_partition,
    round_num,
    player_steam_id
),
sniper_opening_kills_by_round as (
  select
    match_key,
    map_partition,
    round_num,
    opening_killer_steam_id as player_steam_id,
    count(*) as sniper_opening_kills,
    sum(case when opening_weapon = 'AWP' then 1 else 0 end) as awp_opening_kills,
    sum(case when opening_weapon = 'SSG 08' then 1 else 0 end) as ssg08_opening_kills
  from gold.gold_opening_duels
  where opening_killer_steam_id is not null
    and opening_weapon in ('AWP', 'SSG 08')
  group by
    match_key,
    map_partition,
    round_num,
    opening_killer_steam_id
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
    coalesce(prs.kills, 0) as total_kills,
    coalesce(swu.sniper_kills, 0) as sniper_kills,
    coalesce(swu.sniper_shots_fired, 0) as sniper_shots_fired,
    coalesce(swu.sniper_headshot_kills, 0) as sniper_headshot_kills,
    case when coalesce(swu.sniper_kills, 0) > 0 then 1 else 0 end as sniper_kill_round,
    case when coalesce(swu.sniper_kills, 0) >= 2 then 1 else 0 end as sniper_multikill_round,
    coalesce(sok.sniper_opening_kills, 0) as sniper_opening_kills,
    coalesce(swu.awp_kills, 0) as awp_kills,
    coalesce(swu.awp_shots_fired, 0) as awp_shots_fired,
    coalesce(swu.awp_headshot_kills, 0) as awp_headshot_kills,
    coalesce(sok.awp_opening_kills, 0) as awp_opening_kills,
    coalesce(swu.ssg08_kills, 0) as ssg08_kills,
    coalesce(swu.ssg08_shots_fired, 0) as ssg08_shots_fired,
    coalesce(swu.ssg08_headshot_kills, 0) as ssg08_headshot_kills,
    coalesce(sok.ssg08_opening_kills, 0) as ssg08_opening_kills
  from gold.gold_player_round_stats prs
  join filter_dims fd
    on fd.match_key = prs.match_key
   and fd.map_partition = prs.map_partition
   and fd.round_num = prs.round_num
   and fd.player_steam_id = prs.player_steam_id
  left join sniper_weapon_usage_by_round swu
    on swu.match_key = prs.match_key
   and swu.map_partition = prs.map_partition
   and swu.round_num = prs.round_num
   and swu.player_steam_id = prs.player_steam_id
  left join sniper_opening_kills_by_round sok
    on sok.match_key = prs.match_key
   and sok.map_partition = prs.map_partition
   and sok.round_num = prs.round_num
   and sok.player_steam_id = prs.player_steam_id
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
  sum(total_kills) as total_kills,
  sum(sniper_kills) as sniper_kills,
  sum(sniper_kill_round) as sniper_kill_rounds,
  sum(sniper_multikill_round) as sniper_multikill_rounds,
  sum(sniper_opening_kills) as sniper_opening_kills,
  sum(sniper_shots_fired) as sniper_shots_fired,
  sum(sniper_headshot_kills) as sniper_headshot_kills,
  sum(awp_kills) as awp_kills,
  sum(awp_shots_fired) as awp_shots_fired,
  sum(awp_headshot_kills) as awp_headshot_kills,
  sum(awp_opening_kills) as awp_opening_kills,
  sum(ssg08_kills) as ssg08_kills,
  sum(ssg08_shots_fired) as ssg08_shots_fired,
  sum(ssg08_headshot_kills) as ssg08_headshot_kills,
  sum(ssg08_opening_kills) as ssg08_opening_kills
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
