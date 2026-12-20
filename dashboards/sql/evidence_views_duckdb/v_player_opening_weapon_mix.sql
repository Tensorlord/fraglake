create schema if not exists evidence_views;

create or replace view evidence_views.v_player_opening_weapon_mix as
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
opening_duel_players as (
  select
    match_key,
    map_partition,
    round_num,
    opening_killer_steam_id as player_steam_id,
    'opening_kill' as opening_duel_role,
    opening_weapon,
    opening_weapon_class,
    opening_weapon_class_id,
    opening_is_headshot,
    opening_is_wallbang,
    opening_is_knife_kill,
    opening_kill_round_time_from_freeze_end as opening_timing_seconds
  from gold.gold_opening_duels
  where opening_killer_steam_id is not null

  union all

  select
    match_key,
    map_partition,
    round_num,
    opening_victim_steam_id as player_steam_id,
    'opening_death' as opening_duel_role,
    opening_weapon,
    opening_weapon_class,
    opening_weapon_class_id,
    opening_is_headshot,
    opening_is_wallbang,
    opening_is_knife_kill,
    opening_kill_round_time_from_freeze_end as opening_timing_seconds
  from gold.gold_opening_duels
  where opening_victim_steam_id is not null
),
normalized_opening_duels as (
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
    odp.opening_duel_role,
    coalesce(nullif(odp.opening_weapon, ''), 'unknown') as opening_weapon,
    coalesce(nullif(odp.opening_weapon_class, ''), 'unknown') as opening_weapon_class,
    odp.opening_weapon_class_id,
    case when odp.opening_is_headshot then 1 else 0 end as opening_is_headshot,
    case when odp.opening_is_wallbang then 1 else 0 end as opening_is_wallbang,
    case when odp.opening_is_knife_kill then 1 else 0 end as opening_is_knife_kill,
    odp.opening_timing_seconds,
    case
      when odp.opening_timing_seconds is null then 'unknown'
      when odp.opening_timing_seconds < 5 then '0-5s'
      when odp.opening_timing_seconds < 10 then '5-10s'
      when odp.opening_timing_seconds < 15 then '10-15s'
      when odp.opening_timing_seconds < 20 then '15-20s'
      when odp.opening_timing_seconds < 30 then '20-30s'
      else '30s+'
    end as opening_timing_bucket,
    case
      when odp.opening_timing_seconds is null then 99
      when odp.opening_timing_seconds < 5 then 1
      when odp.opening_timing_seconds < 10 then 2
      when odp.opening_timing_seconds < 15 then 3
      when odp.opening_timing_seconds < 20 then 4
      when odp.opening_timing_seconds < 30 then 5
      else 6
    end as opening_timing_bucket_sort
  from opening_duel_players odp
  join gold.gold_player_round_stats prs
    on prs.match_key = odp.match_key
   and prs.map_partition = odp.map_partition
   and prs.round_num = odp.round_num
   and prs.player_steam_id = odp.player_steam_id
  join filter_dims fd
    on fd.match_key = prs.match_key
   and fd.map_partition = prs.map_partition
   and fd.round_num = prs.round_num
   and fd.player_steam_id = prs.player_steam_id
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
  opening_duel_role,
  opening_weapon,
  opening_weapon_class,
  opening_weapon_class_id,
  opening_timing_bucket,
  opening_timing_bucket_sort,
  count(*) as opening_duels,
  sum(case when opening_timing_seconds is not null then opening_timing_seconds else 0e0 end) as opening_timing_seconds_sum,
  sum(case when opening_timing_seconds is not null then 1 else 0 end) as opening_timing_samples,
  sum(opening_is_headshot) as opening_headshots,
  sum(opening_is_wallbang) as opening_wallbangs,
  sum(opening_is_knife_kill) as opening_knife_kills
from normalized_opening_duels
group by
  match_date,
  event_name,
  map_name,
  team_hltv_id,
  player_hltv_id,
  player_side,
  half_number,
  buy_type,
  team_identity_source,
  opening_duel_role,
  opening_weapon,
  opening_weapon_class,
  opening_weapon_class_id,
  opening_timing_bucket,
  opening_timing_bucket_sort
