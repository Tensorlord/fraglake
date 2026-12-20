select
  team_hltv_id,
  max_by(team_name, match_datetime) as team_name,
  count(*) as raw_player_rounds
from evidence_views.v_player_round_combat
where team_hltv_id is not null
  and team_name is not null
group by team_hltv_id
