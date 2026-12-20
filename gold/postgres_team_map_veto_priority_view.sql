-- =============================================================================
-- Postgres View: Team Map Veto Priority Matrix
-- Schema: hltv_metadata_bronze
--
-- Skill proxy used:
--   our_skill = map_winrate * (100 / avg_opponent_rank)
--   enemy_skill = average(our_skill) of other teams on the same map
--   skill_ratio = our_skill / enemy_skill
--
-- Interpretation:
--   - Lower skill_ratio => team is weaker than map peers on that map.
--   - Ban priority prefers low skill_ratio (especially first-ban behavior).
--   - Pick priority prefers high skill_ratio.
--   - Leftover priority prefers skill_ratio close to 1.0 (balanced map).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS hltv_metadata_bronze;
SET search_path TO hltv_metadata_bronze;

CREATE OR REPLACE VIEW hltv_metadata_bronze.v_team_map_veto_priority_matrix AS
WITH map_universe AS (
    SELECT DISTINCT LOWER(TRIM(v.map_name)) AS map_name
    FROM hltv_metadata_bronze.fact_match_veto_process v
    WHERE v.map_name IS NOT NULL

    UNION

    SELECT DISTINCT LOWER(TRIM(mp.map_name)) AS map_name
    FROM hltv_metadata_bronze.dim_matches m
    CROSS JOIN LATERAL UNNEST(m.maps_played) AS mp(map_name)
    WHERE mp.map_name IS NOT NULL
),

match_map_rows AS (
    SELECT
        m.match_key,
        m.match_datetime::date AS match_date,
        LOWER(TRIM(mp.map_name)) AS map_name,
        m.team1_hltv_id,
        m.team2_hltv_id,
        m.team1_name,
        m.team2_name,
        m.winner_team_hltv_id
    FROM hltv_metadata_bronze.dim_matches m
    CROSS JOIN LATERAL UNNEST(m.maps_played) AS mp(map_name)
    WHERE mp.map_name IS NOT NULL
      AND m.team1_hltv_id IS NOT NULL
      AND m.team2_hltv_id IS NOT NULL
),

team_map_match_rows AS (
    SELECT
        r.match_key,
        r.match_date,
        r.map_name,
        r.team1_hltv_id AS team_hltv_id,
        r.team1_name AS team_name,
        r.team2_hltv_id AS opponent_hltv_id,
        CASE WHEN r.winner_team_hltv_id = r.team1_hltv_id THEN 1
             WHEN r.winner_team_hltv_id IS NULL THEN NULL
             ELSE 0 END AS match_win_flag
    FROM match_map_rows r

    UNION ALL

    SELECT
        r.match_key,
        r.match_date,
        r.map_name,
        r.team2_hltv_id AS team_hltv_id,
        r.team2_name AS team_name,
        r.team1_hltv_id AS opponent_hltv_id,
        CASE WHEN r.winner_team_hltv_id = r.team2_hltv_id THEN 1
             WHEN r.winner_team_hltv_id IS NULL THEN NULL
             ELSE 0 END AS match_win_flag
    FROM match_map_rows r
),

team_map_match_ranked AS (
    SELECT
        tmmr.*,
        rk.hltv_world_rank AS opponent_rank_asof
    FROM team_map_match_rows tmmr
    LEFT JOIN LATERAL (
        SELECT r.hltv_world_rank
        FROM hltv_metadata_bronze.fact_team_rankings r
        WHERE r.hltv_team_id = tmmr.opponent_hltv_id
          AND r.snapshot_date <= tmmr.match_date
        ORDER BY r.snapshot_date DESC
        LIMIT 1
    ) rk ON TRUE
),

team_map_skill_base AS (
    SELECT
        x.team_hltv_id,
        MIN(x.team_name) AS team_name,
        x.map_name,
        COUNT(*) AS matches_on_map,
        AVG(x.match_win_flag::numeric) FILTER (WHERE x.match_win_flag IS NOT NULL) AS map_winrate,
        AVG(x.opponent_rank_asof::numeric) FILTER (WHERE x.opponent_rank_asof IS NOT NULL) AS avg_opponent_rank,
        (
            AVG(x.match_win_flag::numeric) FILTER (WHERE x.match_win_flag IS NOT NULL)
            *
            (100.0 / NULLIF(AVG(x.opponent_rank_asof::numeric) FILTER (WHERE x.opponent_rank_asof IS NOT NULL), 0))
        ) AS our_skill
    FROM team_map_match_ranked x
    GROUP BY x.team_hltv_id, x.map_name
),

team_map_skill AS (
    SELECT
        b.team_hltv_id,
        b.team_name,
        b.map_name,
        b.matches_on_map,
        b.map_winrate,
        b.avg_opponent_rank,
        b.our_skill,
        (
            CASE
                WHEN peers.peer_count > 1
                    THEN (peers.peer_skill_sum - COALESCE(b.our_skill, 0)) / NULLIF(peers.peer_count - 1, 0)
                ELSE NULL
            END
        ) AS enemy_skill,
        (
            b.our_skill / NULLIF(
                CASE
                    WHEN peers.peer_count > 1
                        THEN (peers.peer_skill_sum - COALESCE(b.our_skill, 0)) / NULLIF(peers.peer_count - 1, 0)
                    ELSE NULL
                END,
                0
            )
        ) AS skill_ratio
    FROM team_map_skill_base b
    JOIN (
        SELECT
            map_name,
            COUNT(*) AS peer_count,
            SUM(COALESCE(our_skill, 0)) AS peer_skill_sum
        FROM team_map_skill_base
        GROUP BY map_name
    ) peers
      ON b.map_name = peers.map_name
),

veto_events AS (
    SELECT
        v.match_key,
        v.hltv_team_id AS team_hltv_id,
        v.team_name,
        LOWER(TRIM(v.map_name)) AS map_name,
        v.veto_sequence_number,
        LOWER(COALESCE(v.action_type, '')) AS action_type_l,
        LOWER(COALESCE(v.veto_step_full, '')) AS veto_step_l
    FROM hltv_metadata_bronze.fact_match_veto_process v
    WHERE v.hltv_team_id IS NOT NULL
      AND v.map_name IS NOT NULL
),

veto_classified AS (
    SELECT
        ve.*,
        CASE
            WHEN ve.action_type_l IN ('ban', 'banned', 'remove', 'removed')
                 OR ve.veto_step_l LIKE '% ban %'
                 OR ve.veto_step_l LIKE 'ban %'
                 OR ve.veto_step_l LIKE '% banned %'
                 OR ve.veto_step_l LIKE '% removed %'
                THEN 'ban'
            WHEN ve.action_type_l IN ('pick', 'picked')
                 OR ve.veto_step_l LIKE '% pick %'
                 OR ve.veto_step_l LIKE 'pick %'
                 OR ve.veto_step_l LIKE '% picked %'
                THEN 'pick'
            WHEN ve.action_type_l IN ('leftover', 'decider', 'remain', 'remaining')
                 OR ve.veto_step_l LIKE '% decider %'
                 OR ve.veto_step_l LIKE '% remaining %'
                 OR ve.veto_step_l LIKE '% left %'
                THEN 'leftover'
            ELSE NULL
        END AS veto_action
    FROM veto_events ve
),

first_bans AS (
    SELECT
        vc.match_key,
        vc.team_hltv_id,
        MIN(vc.veto_sequence_number) AS first_ban_sequence
    FROM veto_classified vc
    WHERE vc.veto_action = 'ban'
    GROUP BY vc.match_key, vc.team_hltv_id
),

veto_agg AS (
    SELECT
        vc.team_hltv_id,
        MIN(vc.team_name) AS team_name,
        vc.map_name,
        COUNT(DISTINCT vc.match_key) AS veto_matches,
        COUNT(*) FILTER (WHERE vc.veto_action = 'ban') AS ban_count,
        COUNT(*) FILTER (WHERE vc.veto_action = 'pick') AS pick_count,
        COUNT(*) FILTER (WHERE vc.veto_action = 'leftover') AS leftover_count,
        COUNT(*) FILTER (
            WHERE vc.veto_action = 'ban'
              AND vc.veto_sequence_number = fb.first_ban_sequence
        ) AS first_ban_count
    FROM veto_classified vc
    LEFT JOIN first_bans fb
      ON vc.match_key = fb.match_key
     AND vc.team_hltv_id = fb.team_hltv_id
    WHERE vc.veto_action IS NOT NULL
    GROUP BY vc.team_hltv_id, vc.map_name
),

scaffold AS (
    SELECT
        t.hltv_team_id AS team_hltv_id,
        t.team_name,
        mu.map_name
    FROM hltv_metadata_bronze.dim_teams t
    CROSS JOIN map_universe mu
)

SELECT
    s.team_hltv_id,
    s.team_name,
    s.map_name,

    COALESCE(ts.matches_on_map, 0) AS matches_played_on_map,

    COALESCE(va.veto_matches, 0) AS veto_matches,
    COALESCE(va.ban_count, 0) AS ban_count,
    COALESCE(va.pick_count, 0) AS pick_count,
    COALESCE(va.leftover_count, 0) AS leftover_count,
    COALESCE(va.first_ban_count, 0) AS first_ban_count,

    (COALESCE(va.ban_count, 0)::numeric / NULLIF(COALESCE(va.veto_matches, 0), 0)) AS ban_rate,
    (COALESCE(va.pick_count, 0)::numeric / NULLIF(COALESCE(va.veto_matches, 0), 0)) AS pick_rate,
    (COALESCE(va.leftover_count, 0)::numeric / NULLIF(COALESCE(va.veto_matches, 0), 0)) AS leftover_rate,
    (COALESCE(va.first_ban_count, 0)::numeric / NULLIF(COALESCE(va.veto_matches, 0), 0)) AS first_ban_rate,

    ts.map_winrate,
    ts.avg_opponent_rank,
    ts.our_skill,
    ts.enemy_skill,
    ts.skill_ratio,

    ((1.0 / NULLIF(ts.skill_ratio, 0)) * COALESCE(va.first_ban_count, 0)::numeric / NULLIF(COALESCE(va.veto_matches, 0), 0)) AS ban_priority_score,
    (COALESCE(ts.skill_ratio, 0) * COALESCE(va.pick_count, 0)::numeric / NULLIF(COALESCE(va.veto_matches, 0), 0)) AS pick_priority_score,
    (GREATEST(0, 1 - ABS(COALESCE(ts.skill_ratio, 1) - 1)) * COALESCE(va.leftover_count, 0)::numeric / NULLIF(COALESCE(va.veto_matches, 0), 0)) AS leftover_similarity_score,

    CASE
        WHEN ts.skill_ratio IS NULL THEN NULL
        ELSE ABS(ts.skill_ratio - 1)
    END AS map_evenness_distance_from_1
FROM scaffold s
LEFT JOIN veto_agg va
  ON s.team_hltv_id = va.team_hltv_id
 AND s.map_name = va.map_name
LEFT JOIN team_map_skill ts
  ON s.team_hltv_id = ts.team_hltv_id
 AND s.map_name = ts.map_name
;