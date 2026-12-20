create schema if not exists evidence_views;

create or replace view evidence_views.v_player_utility_metrics as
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
utility_impact_by_round as (
  select
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    sum(coalesce(flashes_thrown, 0)) as flashes_thrown,
    sum(coalesce(enemy_flashes, 0)) as enemy_flashes,
    sum(coalesce(enemy_flash_duration_seconds, 0e0)) as enemy_flash_duration_seconds,
    sum(coalesce(flash_assists, 0)) as flash_assists,
    sum(coalesce(grenades_thrown, 0)) as grenades_thrown,
    sum(coalesce(flash_grenades_thrown, 0)) as flash_grenades_thrown,
    sum(coalesce(decoys_thrown, 0)) as decoys_thrown,
    sum(coalesce(he_grenades_thrown, 0)) as he_grenades_thrown,
    sum(coalesce(molotovs_thrown, 0)) as molotovs_thrown,
    sum(coalesce(incendiary_grenades_thrown, 0)) as incendiary_grenades_thrown,
    sum(coalesce(smokes_thrown, 0)) as smokes_thrown,
    sum(coalesce(grenade_damage, 0)) as grenade_damage,
    sum(coalesce(total_utility_actions, 0)) as total_utility_actions
  from gold.gold_utility_impact
  where player_steam_id is not null
  group by
    match_key,
    map_partition,
    round_num,
    player_steam_id
),
grenade_weapon_usage_by_round as (
  select
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    sum(coalesce(kills, 0)) as grenade_kills,
    sum(case when weapon = 'FLASHBANG' then coalesce(kills, 0) else 0 end) as flashbang_kills,
    sum(case when weapon = 'HE GRENADE' then coalesce(kills, 0) else 0 end) as he_grenade_kills,
    sum(case when weapon = 'MOLOTOV' then coalesce(kills, 0) else 0 end) as molotov_kills,
    sum(case when weapon = 'INCENDIARY GRENADE' then coalesce(kills, 0) else 0 end) as incendiary_grenade_kills,
    sum(case when weapon = 'SMOKE GRENADE' then coalesce(kills, 0) else 0 end) as smoke_grenade_kills
  from gold.gold_weapon_usage
  where weapon_class_name = 'Grenade'
    and player_steam_id is not null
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
    coalesce(uir.flashes_thrown, 0) as flashes_thrown,
    coalesce(uir.enemy_flashes, 0) as enemy_flashes,
    coalesce(uir.enemy_flash_duration_seconds, 0e0) as enemy_flash_duration_seconds,
    coalesce(uir.flash_assists, 0) as flash_assists,
    coalesce(uir.grenades_thrown, 0) as grenades_thrown,
    coalesce(uir.flash_grenades_thrown, 0) as flash_grenades_thrown,
    coalesce(uir.decoys_thrown, 0) as decoys_thrown,
    coalesce(uir.he_grenades_thrown, 0) as he_grenades_thrown,
    coalesce(uir.molotovs_thrown, 0) as molotovs_thrown,
    coalesce(uir.incendiary_grenades_thrown, 0) as incendiary_grenades_thrown,
    coalesce(uir.smokes_thrown, 0) as smokes_thrown,
    coalesce(uir.grenade_damage, 0) as grenade_damage,
    coalesce(uir.total_utility_actions, 0) as total_utility_actions,
    coalesce(gwu.grenade_kills, 0) as grenade_kills,
    case when coalesce(gwu.grenade_kills, 0) > 0 then 1 else 0 end as grenade_kill_round,
    coalesce(gwu.flashbang_kills, 0) as flashbang_kills,
    coalesce(gwu.he_grenade_kills, 0) as he_grenade_kills,
    coalesce(gwu.molotov_kills, 0) as molotov_kills,
    coalesce(gwu.incendiary_grenade_kills, 0) as incendiary_grenade_kills,
    coalesce(gwu.smoke_grenade_kills, 0) as smoke_grenade_kills
  from gold.gold_player_round_stats prs
  join filter_dims fd
    on fd.match_key = prs.match_key
   and fd.map_partition = prs.map_partition
   and fd.round_num = prs.round_num
   and fd.player_steam_id = prs.player_steam_id
  left join utility_impact_by_round uir
    on uir.match_key = prs.match_key
   and uir.map_partition = prs.map_partition
   and uir.round_num = prs.round_num
   and uir.player_steam_id = prs.player_steam_id
  left join grenade_weapon_usage_by_round gwu
    on gwu.match_key = prs.match_key
   and gwu.map_partition = prs.map_partition
   and gwu.round_num = prs.round_num
   and gwu.player_steam_id = prs.player_steam_id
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
  sum(flashes_thrown) as flashes_thrown,
  sum(enemy_flashes) as enemy_flashes,
  sum(enemy_flash_duration_seconds) as enemy_flash_duration_seconds,
  sum(flash_assists) as flash_assists,
  sum(grenades_thrown) as grenades_thrown,
  sum(flash_grenades_thrown) as flash_grenades_thrown,
  sum(decoys_thrown) as decoys_thrown,
  sum(he_grenades_thrown) as he_grenades_thrown,
  sum(molotovs_thrown) as molotovs_thrown,
  sum(incendiary_grenades_thrown) as incendiary_grenades_thrown,
  sum(smokes_thrown) as smokes_thrown,
  sum(grenade_damage) as grenade_damage,
  sum(total_utility_actions) as total_utility_actions,
  sum(grenade_kills) as grenade_kills,
  sum(grenade_kill_round) as grenade_kill_rounds,
  sum(flashbang_kills) as flashbang_kills,
  sum(he_grenade_kills) as he_grenade_kills,
  sum(molotov_kills) as molotov_kills,
  sum(incendiary_grenade_kills) as incendiary_grenade_kills,
  sum(smoke_grenade_kills) as smoke_grenade_kills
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
