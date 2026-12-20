select
  team_hltv_id,
  max_by(team_name, latest_match_datetime) as team_name,
  cast(team_identity_source as varchar) as team_identity_source,
  cast(min(match_date) as varchar) as first_match_date,
  cast(max(match_date) as varchar) as latest_match_date,
  sum(player_rounds) as player_rounds
from evidence_views.v_role_player_filter_contract
where team_hltv_id > 0
group by team_hltv_id, team_identity_source
