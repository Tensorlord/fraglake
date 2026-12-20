create schema if not exists evidence_views;

create or replace view evidence_views.v_player_opening_metrics as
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
opening_team_results as (
  select
    match_id,
    map_partition,
    round_num,
    team_id,
    max(round_won) as round_won
  from gold.gold_team_round_stats
  where team_id is not null
    and opening_kill_for_team = 1
  group by
    match_id,
    map_partition,
    round_num,
    team_id
),
opening_duel_players as (
  select
    match_key,
    map_partition,
    round_num,
    opening_killer_steam_id as player_steam_id,
    'opening_kill' as opening_duel_role,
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
    opening_kill_round_time_from_freeze_end as opening_timing_seconds
  from gold.gold_opening_duels
  where opening_victim_steam_id is not null
),
opening_timing_by_player_round as (
  select
    match_key,
    map_partition,
    round_num,
    player_steam_id,
    sum(case when opening_duel_role = 'opening_kill' and opening_timing_seconds is not null then opening_timing_seconds else 0e0 end) as opening_kill_timing_seconds_sum,
    sum(case when opening_duel_role = 'opening_kill' and opening_timing_seconds is not null then 1 else 0 end) as opening_kill_timing_samples,
    sum(case when opening_duel_role = 'opening_death' and opening_timing_seconds is not null then opening_timing_seconds else 0e0 end) as opening_death_timing_seconds_sum,
    sum(case when opening_duel_role = 'opening_death' and opening_timing_seconds is not null then 1 else 0 end) as opening_death_timing_samples,
    sum(case when opening_timing_seconds is not null then opening_timing_seconds else 0e0 end) as opening_attempt_timing_seconds_sum,
    sum(case when opening_timing_seconds is not null then 1 else 0 end) as opening_attempt_timing_samples
  from opening_duel_players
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
    coalesce(prs.opening_kill, 0) as opening_kill,
    coalesce(prs.opening_death, 0) as opening_death,
    case
      when coalesce(prs.opening_kill, 0) = 1 and otr.round_won is not null then 1
      else 0
    end as opening_kill_outcome_round,
    case
      when coalesce(prs.opening_kill, 0) = 1 and coalesce(otr.round_won, 0) = 1 then 1
      else 0
    end as opening_kill_round_win,
    coalesce(ot.opening_kill_timing_seconds_sum, 0e0) as opening_kill_timing_seconds_sum,
    coalesce(ot.opening_kill_timing_samples, 0) as opening_kill_timing_samples,
    coalesce(ot.opening_death_timing_seconds_sum, 0e0) as opening_death_timing_seconds_sum,
    coalesce(ot.opening_death_timing_samples, 0) as opening_death_timing_samples,
    coalesce(ot.opening_attempt_timing_seconds_sum, 0e0) as opening_attempt_timing_seconds_sum,
    coalesce(ot.opening_attempt_timing_samples, 0) as opening_attempt_timing_samples
  from gold.gold_player_round_stats prs
  join filter_dims fd
    on fd.match_key = prs.match_key
   and fd.map_partition = prs.map_partition
   and fd.round_num = prs.round_num
   and fd.player_steam_id = prs.player_steam_id
  left join opening_team_results otr
    on otr.match_id = prs.match_id
   and otr.map_partition = prs.map_partition
   and otr.round_num = prs.round_num
   and otr.team_id = prs.player_team_id
  left join opening_timing_by_player_round ot
    on ot.match_key = prs.match_key
   and ot.map_partition = prs.map_partition
   and ot.round_num = prs.round_num
   and ot.player_steam_id = prs.player_steam_id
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
  sum(opening_kill) as opening_kills,
  sum(opening_death) as opening_deaths,
  sum(opening_kill + opening_death) as opening_attempts,
  sum(opening_kill_outcome_round) as opening_kill_outcome_rounds,
  sum(opening_kill_round_win) as opening_kill_round_wins,
  sum(opening_kill_timing_seconds_sum) as opening_kill_timing_seconds_sum,
  sum(opening_kill_timing_samples) as opening_kill_timing_samples,
  sum(opening_death_timing_seconds_sum) as opening_death_timing_seconds_sum,
  sum(opening_death_timing_samples) as opening_death_timing_samples,
  sum(opening_attempt_timing_seconds_sum) as opening_attempt_timing_seconds_sum,
  sum(opening_attempt_timing_samples) as opening_attempt_timing_samples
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
