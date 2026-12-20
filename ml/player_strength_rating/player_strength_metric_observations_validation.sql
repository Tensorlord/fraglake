WITH duplicate_grain AS (
    SELECT
        'duplicate_grain' AS check_name,
        COUNT(*) AS violation_count
    FROM (
        SELECT
            match_id,
            map_partition,
            player_steam_id,
            rating_version,
            config_hash,
            component,
            metric_id,
            observation_context,
            side_context,
            player_team_hltv_id,
            opponent_team_hltv_id
        FROM hltv_ml.v_player_strength_metric_observations
        GROUP BY
            match_id,
            map_partition,
            player_steam_id,
            rating_version,
            config_hash,
            component,
            metric_id,
            observation_context,
            side_context,
            player_team_hltv_id,
            opponent_team_hltv_id
        HAVING COUNT(*) > 1
    ) AS duplicate_rows
),
missing_identity_context AS (
    SELECT
        'missing_identity_context' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_metric_observations
    WHERE match_id IS NULL
        OR map_partition IS NULL
        OR player_steam_id IS NULL
        OR rating_version IS NULL
        OR config_hash IS NULL
        OR component IS NULL
        OR metric_id IS NULL
        OR observation_context IS NULL
        OR side_context IS NULL
        OR map_name IS NULL
        OR match_datetime IS NULL
),
rejected_map_leakage AS (
    SELECT
        'rejected_map_leakage' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_metric_observations AS obs
    INNER JOIN main.logs.gold_rejected_maps AS rm
        ON obs.match_id = rm.match_id
        AND obs.map_partition = rm.map_partition
),
unavailable_semantics AS (
    SELECT
        'unavailable_semantics' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_metric_observations
    WHERE is_observed = false
        AND (actual_value IS NOT NULL OR availability_reason IS NULL)
),
utility_missing_state_semantics AS (
    SELECT
        'utility_missing_state_semantics' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_metric_observations
    WHERE metric_id IN ('flash_assists_per_round', 'utility_damage_per_round')
        AND availability_reason = 'missing_utility_event_state'
        AND is_observed = true
),
observed_value_contract AS (
    SELECT
        'observed_value_contract' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_metric_observations
    WHERE is_observed = true
        AND (actual_value IS NULL OR opportunities IS NULL OR effective_n IS NULL)
)
SELECT check_name, violation_count
FROM duplicate_grain
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM missing_identity_context
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM rejected_map_leakage
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM unavailable_semantics
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM utility_missing_state_semantics
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM observed_value_contract
WHERE violation_count > 0
