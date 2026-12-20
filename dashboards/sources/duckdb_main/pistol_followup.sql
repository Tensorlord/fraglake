select
  match_id,
  map_partition,
  pistol_round_num,
  pistol_half_number,
  cast(match_date as varchar) as match_date,
  map_name,
  event_name,
  team_hltv_id,
  team_name,
  pistol_side,
  pistol_round_kills,
  followup_rounds_available,
  kills_next_3_total,
  kills_next_3_avg_per_round,
  wins_next_3_total,
  win_rate_next_3,
  has_full_next_3_window
from evidence_views.v_pistol_followup
