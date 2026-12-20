select
  player_hltv_id,
  max_by(player_name, latest_match_datetime) as player_name,
  max_by(team_name, latest_match_datetime) as latest_team_name,
  cast(min(match_date) as varchar) as first_match_date,
  cast(max(match_date) as varchar) as latest_match_date,
  sum(player_rounds) as player_rounds
from evidence_views.v_role_player_filter_contract
group by player_hltv_id
