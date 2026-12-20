select
  cast(match_date as varchar) as match_date,
  event_name,
  map_name,
  team_hltv_id,
  team_name,
  player_hltv_id,
  player_name,
  pistol_half_number,
  pistol_side,
  pistol_buy_type,
  count(*) as player_pistol_wins,
  sum(player_kills_next_3_total) as player_kills_next_3_total,
  sum(followup_rounds_available) as followup_rounds_available,
  sum(team_wins_next_3_total) as team_wins_next_3_total,
  sum(has_full_next_3_window) as full_next_3_windows
from evidence_views.v_player_pistol_followup
where player_hltv_id is not null
  and team_hltv_id is not null
group by
  cast(match_date as varchar),
  event_name,
  map_name,
  team_hltv_id,
  team_name,
  player_hltv_id,
  player_name,
  pistol_half_number,
  pistol_side,
  pistol_buy_type
