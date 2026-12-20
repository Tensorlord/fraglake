select
  match_id,
  map_partition,
  cast(match_date as varchar) as match_date,
  event_name,
  map_name,
  team_hltv_id,
  player_hltv_id,
  player_side,
  half_number,
  buy_type,
  count(*) as player_rounds,
  sum(kills) as kills,
  sum(has_kill) as rounds_with_kill,
  sum(case when round_won = 1 then 1 else 0 end) as team_round_wins,
  sum(case when round_won = 1 then kills else 0 end) as kills_on_team_round_wins,
  sum(damage_dealt) as damage_dealt,
  sum(case when round_won = 1 then damage_dealt else 0 end) as damage_on_team_round_wins,
  sum(has_multikill) as multikill_rounds,
  sum(kast_round) as kast_rounds,
  sum(survived) as survived_rounds,
  sum(opening_kill) as opening_kill_rounds,
  sum(opening_death) as opening_death_rounds
from evidence_views.v_player_round_combat
where player_hltv_id is not null
  and team_hltv_id is not null
  and buy_type is not null
group by
  match_id,
  map_partition,
  cast(match_date as varchar),
  event_name,
  map_name,
  team_hltv_id,
  player_hltv_id,
  player_side,
  half_number,
  buy_type
