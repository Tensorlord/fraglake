WITH current_duplicate_players AS (
    SELECT
        'current_duplicate_players' AS check_name,
        COUNT(*) AS violation_count
    FROM (
        SELECT
            player_steam_id,
            rating_version,
            config_hash
        FROM hltv_ml.v_player_strength_ratings_current
        GROUP BY
            player_steam_id,
            rating_version,
            config_hash
        HAVING COUNT(*) > 1
    ) AS duplicate_rows
),
current_missing_overall_contract AS (
    SELECT
        'current_missing_overall_contract' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_ratings_current
    WHERE overall_rating IS NULL
        OR overall_uncertainty IS NULL
        OR overall_conservative_rating IS NULL
        OR overall_history_depth IS NULL
),
history_duplicate_grain AS (
    SELECT
        'history_duplicate_grain' AS check_name,
        COUNT(*) AS violation_count
    FROM (
        SELECT
            player_steam_id,
            match_id,
            match_datetime,
            rating_version,
            config_hash,
            component
        FROM hltv_ml.v_player_strength_ratings_history
        GROUP BY
            player_steam_id,
            match_id,
            match_datetime,
            rating_version,
            config_hash,
            component
        HAVING COUNT(*) > 1
    ) AS duplicate_rows
),
history_missing_overall_row AS (
    SELECT
        'history_missing_overall_row' AS check_name,
        COUNT(*) AS violation_count
    FROM (
        SELECT
            player_steam_id,
            match_id,
            match_datetime
        FROM hltv_ml.v_player_strength_ratings_history
        GROUP BY
            player_steam_id,
            match_id,
            match_datetime
        HAVING SUM(CASE WHEN component = 'overall' THEN 1 ELSE 0 END) = 0
    ) AS missing_rows
),
ml_duplicate_grain AS (
    -- The ml_asof view is per-match (not per-map): each row represents one
    -- (player, match) pair with all component priors pivoted into wide columns.
    -- There is no map_partition column in v_player_strength_ratings_ml_asof.
    -- Uniqueness key: match_id + player_steam_id + rating_version + config_hash.
    -- rating_version and config_hash are both single-valued in this per-match
    -- view (the ml_asof view pins one rating_version/config_hash), so they add
    -- no extra discrimination here; they are kept in the grain only for
    -- cross-check grain consistency with the sibling checks
    -- (current_duplicate_players, history_duplicate_grain).
    SELECT
        'ml_duplicate_grain' AS check_name,
        COUNT(*) AS violation_count
    FROM (
        SELECT
            match_id,
            player_steam_id,
            rating_version,
            config_hash
        FROM hltv_ml.v_player_strength_ratings_ml_asof
        GROUP BY
            match_id,
            player_steam_id,
            rating_version,
            config_hash
        HAVING COUNT(*) > 1
    ) AS duplicate_rows
),
ml_same_match_leakage AS (
    SELECT
        'ml_same_match_leakage' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_ratings_ml_asof
    WHERE prior_rating_match_id = match_id
),
ml_non_prior_timestamp_leakage AS (
    SELECT
        'ml_non_prior_timestamp_leakage' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_ratings_ml_asof
    WHERE prior_rating_match_datetime IS NOT NULL
        AND prior_rating_match_datetime >= match_datetime
),
ml_initial_state_defaults AS (
    SELECT
        'ml_initial_state_defaults' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_ratings_ml_asof
    WHERE prior_rating_match_id IS NULL
        AND (
            overall_prior_mu IS NULL
            OR overall_prior_sigma IS NULL
            OR overall_history_depth <> 0
            OR overall_rating_missing = false
        )
),
ranked_contains_provisional AS (
    -- The ranked leaderboard view must surface established players only.
    SELECT
        'ranked_contains_provisional' AS check_name,
        COUNT(*) AS violation_count
    FROM hltv_ml.v_player_strength_ratings_current_ranked
    WHERE overall_is_provisional = true
),
ranked_empty AS (
    -- The ranked leaderboard view must be non-empty (1 violation if empty).
    SELECT
        'ranked_empty' AS check_name,
        CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END AS violation_count
    FROM hltv_ml.v_player_strength_ratings_current_ranked
)
SELECT check_name, violation_count
FROM current_duplicate_players
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM current_missing_overall_contract
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM history_duplicate_grain
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM history_missing_overall_row
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM ml_duplicate_grain
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM ml_same_match_leakage
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM ml_non_prior_timestamp_leakage
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM ml_initial_state_defaults
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM ranked_contains_provisional
WHERE violation_count > 0
UNION ALL
SELECT check_name, violation_count
FROM ranked_empty
WHERE violation_count > 0;
