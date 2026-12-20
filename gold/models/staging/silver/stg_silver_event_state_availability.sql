select
    src.match_id,
    src.map_partition,
    src.match_date,
    src.has_event_index,
    src.has_player_event_states,
    src.has_team_event_states,
    src.event_index_event_ids,
    src.player_event_state_event_ids,
    src.team_event_state_event_ids,
    src.observed_event_ids,
    src.event_index_coverage_pct,
    src.player_event_id_coverage_pct,
    src.team_event_id_coverage_pct,
    src.event_state_missing_sources,
    src.event_state_capture_status,
    src.event_state_capture_allowed_missing_sources,
    src.event_state_capture_exception_reason,
    src.event_state_capture_exception_allowed
from {{ source('silver', 'event_state_availability') }} as src
where
    {% if var('window_start_date', none) is not none and var('window_end_date', none) is not none -%}
    {{ gold_scope_predicate('src') }}
    {%- else -%}
    true
    {%- endif %}
