select
  cast(match_date as varchar) as match_date,
  event_name,
  map_name,
  team_hltv_id,
  player_hltv_id,
  player_side,
  half_number,
  buy_type,
  player_name,
  team_name,
  cast(team_identity_source as varchar) as team_identity_source,
  source_team_hltv_id,
  source_team_id,
  cast(first_match_datetime as varchar) as first_match_datetime,
  cast(latest_match_datetime as varchar) as latest_match_datetime,
  player_rounds
from evidence_views.v_role_player_filter_contract
