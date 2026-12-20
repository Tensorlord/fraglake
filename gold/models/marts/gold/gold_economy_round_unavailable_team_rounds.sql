{{ config(materialized='table') }}

{#
  Intermediate TABLE for gold_economy_round.
  unavailable_team_rounds was referenced 2 times inside gold_economy_round
  (sampled_start_candidates, sampled_end_candidates). It is a filtered projection of
  team_round_keys; materializing it as a 'table' avoids re-deriving it on each inline.
  Carries match_date from the windowed team_round_keys intermediate for window scope.
#}

SELECT
    trk.match_id,
    trk.map_partition,
    trk.round_num,
    trk.round_start_tick,
    trk.match_key,
    trk.match_date,
    trk.match_datetime,
    trk.map_name,
    trk.event_key,
    trk.event_name,
    trk.team1_key,
    trk.team2_key,
    trk.team1_name,
    trk.team2_name,
    trk.team1_hltv_id,
    trk.team2_hltv_id,
    trk.freeze_start_tick,
    trk.freeze_end_tick,
    trk.event_state_capture_status,
    trk.team_id
FROM {{ ref('gold_economy_round_team_round_keys') }} AS trk
WHERE trk.has_team_event_states = false
