create schema if not exists evidence_views;

create or replace view evidence_views.v_role_player_filter_contract as
with normalized_player_rounds as (
  select
    match_date,
    match_datetime,
    event_name,
    map_name,
    case
      when team_hltv_id is not null then team_hltv_id
      when team_id is not null then -abs(team_id)
    end as team_hltv_id,
    case
      when team_hltv_id is not null then 'hltv'
      when team_id is not null then 'transient_team_id'
    end as team_identity_source,
    team_hltv_id as source_team_hltv_id,
    team_id as source_team_id,
    team_canonical_name,
    coalesce(team_canonical_name, team_name, concat('team_', team_id)) as team_name,
    player_hltv_id,
    player_name,
    player_side,
    half_number,
    buy_type
  from evidence_views.v_player_round_combat
  where match_date is not null
    and event_name is not null
    and map_name is not null
    and player_hltv_id is not null
    and (team_hltv_id is not null or team_id is not null)
    and player_side is not null
    and half_number is not null
    and buy_type is not null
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
  max_by(team_canonical_name, match_datetime) as team_canonical_name,
  team_identity_source,
  max_by(source_team_hltv_id, match_datetime) as source_team_hltv_id,
  max_by(source_team_id, match_datetime) as source_team_id,
  min(match_datetime) as first_match_datetime,
  max(match_datetime) as latest_match_datetime,
  count(*) as player_rounds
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
