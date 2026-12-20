select
  player_hltv_id,
  max_by(player_name, match_datetime) as player_name,
  max_by(team_name, match_datetime) as latest_team_name,
  count(*) as raw_player_rounds
from evidence_views.v_player_round_combat
where player_hltv_id is not null
  and player_name is not null
group by player_hltv_id
