CREATE OR REPLACE VIEW hltv_ml.v_player_strength_metric_observations AS
WITH rejected_maps AS (
    SELECT DISTINCT
        rm.match_id,
        rm.map_partition
    FROM main.logs.gold_rejected_maps AS rm
),
match_player_summary AS (
    SELECT
        mps.match_id,
        mps.map_partition,
        mps.match_key,
        mps.match_date,
        mps.match_datetime,
        mps.map_name,
        mps.event_key,
        mps.event_name,
        mps.team1_name,
        mps.team2_name,
        mps.team1_hltv_id,
        mps.team2_hltv_id,
        mps.player_steam_id,
        mps.player_hltv_id,
        mps.player_canonical_name,
        mps.player_team_hltv_id,
        mps.player_identity_status,
        mps.player_name,
        mps.kills,
        mps.deaths,
        mps.damage_dealt,
        mps.rounds_played,
        mps.survived_rounds,
        mps.opening_kills,
        mps.opening_deaths,
        mps.got_traded_rounds,
        mps.rounds_2k,
        mps.rounds_3k,
        mps.rounds_4k,
        mps.rounds_5k
    FROM main.gold.gold_match_player_summary AS mps
    WHERE NOT EXISTS (
        SELECT 1
        FROM rejected_maps AS rm
        WHERE mps.match_id = rm.match_id
            AND mps.map_partition = rm.map_partition
    )
),
player_round_context AS (
    SELECT
        prs.match_id,
        prs.map_partition,
        prs.player_steam_id,
        SUM(CASE WHEN prs.kills > 0 THEN 1 ELSE 0 END) AS multikill_opportunities,
        SUM(GREATEST(COALESCE(trs.deaths, 0) - COALESCE(prs.deaths, 0), 0)) AS trade_kill_opportunities
    FROM main.gold.gold_player_round_stats AS prs
    INNER JOIN main.gold.gold_team_round_stats AS trs
        ON prs.match_id = trs.match_id
        AND prs.map_partition = trs.map_partition
        AND prs.round_num = trs.round_num
        AND prs.player_team_id = trs.team_id
    WHERE NOT EXISTS (
        SELECT 1
        FROM rejected_maps AS rm
        WHERE prs.match_id = rm.match_id
            AND prs.map_partition = rm.map_partition
    )
    GROUP BY
        prs.match_id,
        prs.map_partition,
        prs.player_steam_id
),
trade_by_player AS (
    SELECT
        gt.match_id,
        gt.map_partition,
        gt.trade_killer_steam_id AS player_steam_id,
        COUNT(*) AS trade_kills
    FROM main.gold.gold_trades AS gt
    WHERE NOT EXISTS (
        SELECT 1
        FROM rejected_maps AS rm
        WHERE gt.match_id = rm.match_id
            AND gt.map_partition = rm.map_partition
    )
    GROUP BY
        gt.match_id,
        gt.map_partition,
        gt.trade_killer_steam_id
),
utility_by_player AS (
    SELECT
        ui.match_id,
        ui.map_partition,
        ui.player_steam_id,
        SUM(ui.flash_assists) AS flash_assists,
        SUM(ui.grenade_damage) AS grenade_damage
    FROM main.gold.gold_utility_impact AS ui
    WHERE NOT EXISTS (
        SELECT 1
        FROM rejected_maps AS rm
        WHERE ui.match_id = rm.match_id
            AND ui.map_partition = rm.map_partition
    )
    GROUP BY
        ui.match_id,
        ui.map_partition,
        ui.player_steam_id
),
utility_source_coverage AS (
    SELECT
        ui.match_id,
        ui.map_partition,
        COUNT(*) AS utility_source_rows
    FROM main.gold.gold_utility_impact AS ui
    WHERE NOT EXISTS (
        SELECT 1
        FROM rejected_maps AS rm
        WHERE ui.match_id = rm.match_id
            AND ui.map_partition = rm.map_partition
    )
    GROUP BY
        ui.match_id,
        ui.map_partition
),
clutch_by_player AS (
    SELECT
        gce.match_id,
        gce.map_partition,
        gce.player_steam_id,
        COUNT(*) AS clutch_opportunities,
        SUM(gce.clutch_win) AS clutch_wins
    FROM main.gold.gold_clutch_events AS gce
    WHERE NOT EXISTS (
        SELECT 1
        FROM rejected_maps AS rm
        WHERE gce.match_id = rm.match_id
            AND gce.map_partition = rm.map_partition
    )
    GROUP BY
        gce.match_id,
        gce.map_partition,
        gce.player_steam_id
),
awp_by_player AS (
    SELECT
        gwu.match_id,
        gwu.map_partition,
        gwu.player_steam_id,
        SUM(gwu.kills) AS awp_kills
    FROM main.gold.gold_weapon_usage AS gwu
    WHERE LOWER(TRIM(gwu.weapon)) = 'awp'
        AND NOT EXISTS (
            SELECT 1
            FROM rejected_maps AS rm
            WHERE gwu.match_id = rm.match_id
                AND gwu.map_partition = rm.map_partition
        )
    GROUP BY
        gwu.match_id,
        gwu.map_partition,
        gwu.player_steam_id
),
-- As-of team ranking CTEs.
-- Strict snapshot_date < match_date — same-day snapshots excluded (leakage-safe per as-of boundary
-- policy in hltv_metadata_trino_access.md). Defensive idempotent cast applied once here: gold and
-- platform database HLTV team ids are both INTEGER today, so CAST(... AS INTEGER) is a no-op; it guards only
-- against a future schema widening of the gold side to BIGINT. LEFT JOIN preserves unranked teams
-- (NULL rank = no prior snapshot); teams with no row get NULL hltv_world_rank/hltv_points (neutral
-- prior downstream). Tiebreak: latest snapshot_date DESC, ranking_key DESC (stable, deterministic).
distinct_match_dates AS (
    -- Deduplicate to one row per (match_id, match_date, team_hltv_id) before the ranking join so
    -- we do the cross-catalog asof lookup once per team-match, not once per player row.
    SELECT DISTINCT
        mps.match_id,
        mps.match_date,
        CAST(mps.player_team_hltv_id AS INTEGER)  AS team_hltv_id_int,
        CAST(
            CASE
                WHEN mps.player_team_hltv_id = mps.team1_hltv_id THEN mps.team2_hltv_id
                WHEN mps.player_team_hltv_id = mps.team2_hltv_id THEN mps.team1_hltv_id
                ELSE CAST(NULL AS BIGINT)
            END AS INTEGER
        )  AS opponent_hltv_id_int
    FROM main.gold.gold_match_player_summary AS mps
    WHERE mps.player_team_hltv_id IS NOT NULL
),
player_team_rank_asof_raw AS (
    -- Latest fact_team_rankings snapshot strictly before match_date for the player's own team.
    SELECT
        dmd.match_id,
        dmd.team_hltv_id_int                     AS team_hltv_id_int,
        r.hltv_world_rank,
        r.hltv_points,
        r.snapshot_date,
        ROW_NUMBER() OVER (
            PARTITION BY dmd.match_id, dmd.team_hltv_id_int
            ORDER BY r.snapshot_date DESC, r.ranking_key DESC
        )  AS rn
    FROM distinct_match_dates AS dmd
    LEFT JOIN platform_pg.hltv_metadata_bronze.fact_team_rankings AS r
        ON r.hltv_team_id = dmd.team_hltv_id_int
       AND r.snapshot_date < dmd.match_date  -- strict <: no same-day leakage
),
player_team_rank_asof AS (
    SELECT match_id, team_hltv_id_int, hltv_world_rank, hltv_points
    FROM player_team_rank_asof_raw
    WHERE rn = 1
),
opponent_team_rank_asof_raw AS (
    -- Latest fact_team_rankings snapshot strictly before match_date for the opponent team.
    SELECT
        dmd.match_id,
        dmd.opponent_hltv_id_int                  AS opponent_hltv_id_int,
        r.hltv_world_rank,
        r.hltv_points,
        r.snapshot_date,
        ROW_NUMBER() OVER (
            PARTITION BY dmd.match_id, dmd.opponent_hltv_id_int
            ORDER BY r.snapshot_date DESC, r.ranking_key DESC
        )  AS rn
    FROM distinct_match_dates AS dmd
    LEFT JOIN platform_pg.hltv_metadata_bronze.fact_team_rankings AS r
        ON r.hltv_team_id = dmd.opponent_hltv_id_int
       AND r.snapshot_date < dmd.match_date  -- strict <: no same-day leakage
    WHERE dmd.opponent_hltv_id_int IS NOT NULL
),
opponent_team_rank_asof AS (
    SELECT match_id, opponent_hltv_id_int, hltv_world_rank, hltv_points
    FROM opponent_team_rank_asof_raw
    WHERE rn = 1
),
base_observations AS (
    SELECT
        'player_strength_v1' AS rating_version,
        '550312aab3a6a0000c5f6ea6eaaef4d3a3cb9d1349c7bed2e34b8dcdc3dc705e' AS config_hash,
        mps.match_id,
        mps.map_partition,
        mps.match_key,
        mps.match_date,
        mps.match_datetime,
        mps.map_name,
        mps.event_key,
        mps.event_name,
        mps.player_steam_id,
        mps.player_hltv_id,
        mps.player_canonical_name,
        mps.player_identity_status,
        mps.player_name,
        'match_map' AS observation_context,
        'all' AS side_context,
        mps.player_team_hltv_id,
        CASE
            WHEN mps.player_team_hltv_id = mps.team1_hltv_id THEN mps.team1_name
            WHEN mps.player_team_hltv_id = mps.team2_hltv_id THEN mps.team2_name
            ELSE CAST(NULL AS VARCHAR)
        END AS player_team_name,
        -- opponent_hltv_id_int derived once in distinct_match_dates; reused here via dmd join.
        -- Cast to BIGINT to preserve opponent_team_hltv_id's prior output type (gold hltv ids
        -- are INTEGER; this only keeps the column type stable, it is not a widening of real data).
        CAST(dmd.opponent_hltv_id_int AS BIGINT) AS opponent_team_hltv_id,
        CASE
            WHEN mps.player_team_hltv_id = mps.team1_hltv_id THEN mps.team2_name
            WHEN mps.player_team_hltv_id = mps.team2_hltv_id THEN mps.team1_name
            ELSE CAST(NULL AS VARCHAR)
        END AS opponent_team_name,
        mps.rounds_played,
        (mps.opening_kills + mps.opening_deaths) AS opening_duel_opportunities,
        COALESCE(prc.trade_kill_opportunities, 0) AS trade_kill_opportunities,
        mps.deaths AS trade_death_opportunities,
        mps.rounds_played AS utility_opportunities,
        COALESCE(usc.utility_source_rows, 0) AS utility_source_rows,
        COALESCE(cbp.clutch_opportunities, 0) AS clutch_opportunities,
        COALESCE(prc.multikill_opportunities, 0) AS multikill_opportunities,
        mps.kills AS awp_kill_opportunities,
        CASE
            WHEN mps.rounds_played > 0
                THEN CAST(mps.kills AS DOUBLE) / CAST(mps.rounds_played AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS kills_per_round,
        CASE
            WHEN mps.rounds_played > 0
                THEN CAST(mps.damage_dealt AS DOUBLE) / CAST(mps.rounds_played AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS damage_per_round,
        CASE
            WHEN mps.rounds_played > 0
                THEN CAST(mps.survived_rounds AS DOUBLE) / CAST(mps.rounds_played AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS survival_rate,
        CASE
            WHEN (mps.opening_kills + mps.opening_deaths) > 0
                THEN CAST(mps.opening_kills AS DOUBLE) / CAST((mps.opening_kills + mps.opening_deaths) AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS opening_kill_rate,
        CASE
            WHEN (mps.opening_kills + mps.opening_deaths) > 0
                THEN CAST(mps.opening_deaths AS DOUBLE) / CAST((mps.opening_kills + mps.opening_deaths) AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS opening_death_rate,
        CASE
            WHEN COALESCE(prc.trade_kill_opportunities, 0) > 0
                THEN CAST(COALESCE(tbp.trade_kills, 0) AS DOUBLE) / CAST(prc.trade_kill_opportunities AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS trade_kill_conversion_rate,
        CASE
            WHEN mps.deaths > 0
                THEN CAST(mps.got_traded_rounds AS DOUBLE) / CAST(mps.deaths AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS traded_death_rate,
        CASE
            WHEN COALESCE(usc.utility_source_rows, 0) > 0 AND mps.rounds_played > 0
                THEN CAST(COALESCE(ubp.flash_assists, 0) AS DOUBLE) / CAST(mps.rounds_played AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS flash_assists_per_round,
        CASE
            WHEN COALESCE(usc.utility_source_rows, 0) > 0 AND mps.rounds_played > 0
                THEN CAST(COALESCE(ubp.grenade_damage, 0) AS DOUBLE) / CAST(mps.rounds_played AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS utility_damage_per_round,
        CASE
            WHEN COALESCE(cbp.clutch_opportunities, 0) > 0
                THEN CAST(cbp.clutch_wins AS DOUBLE) / CAST(cbp.clutch_opportunities AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS clutch_win_rate,
        CASE
            WHEN COALESCE(prc.multikill_opportunities, 0) > 0
                THEN CAST((mps.rounds_2k + mps.rounds_3k + mps.rounds_4k + mps.rounds_5k) AS DOUBLE)
                    / CAST(prc.multikill_opportunities AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS multikill_conversion_rate,
        CASE
            WHEN mps.kills > 0
                THEN CAST(COALESCE(abp.awp_kills, 0) AS DOUBLE) / CAST(mps.kills AS DOUBLE)
            ELSE CAST(NULL AS DOUBLE)
        END AS awp_kill_share,
        -- Team ranking context (as-of, strict < match_date). NULL = no prior snapshot for this team.
        -- is_observed = TRUE only when a prior snapshot exists; unranked teams get FALSE + reason.
        ptr.hltv_world_rank                        AS team_rank_asof,
        ptr.hltv_points                            AS team_points_asof,
        CASE WHEN ptr.hltv_world_rank IS NOT NULL THEN TRUE ELSE FALSE END
            AS team_rank_is_observed,
        CASE
            WHEN mps.player_team_hltv_id IS NULL THEN 'no_team_hltv_id'
            WHEN ptr.hltv_world_rank IS NULL      THEN 'no_prior_ranking_snapshot'
            ELSE CAST(NULL AS VARCHAR)
        END  AS team_rank_availability_reason,
        -- Opponent ranking context (as-of, strict < match_date). NULL = no prior snapshot.
        otr.hltv_world_rank                        AS opponent_rank_asof,
        otr.hltv_points                            AS opponent_points_asof,
        CASE WHEN otr.hltv_world_rank IS NOT NULL THEN TRUE ELSE FALSE END
            AS opponent_rank_is_observed,
        CASE
            WHEN dmd.opponent_hltv_id_int IS NULL  THEN 'no_opponent_hltv_id'
            WHEN otr.hltv_world_rank IS NULL       THEN 'no_prior_ranking_snapshot'
            ELSE CAST(NULL AS VARCHAR)
        END  AS opponent_rank_availability_reason
    FROM match_player_summary AS mps
    LEFT JOIN player_round_context AS prc
        ON mps.match_id = prc.match_id
        AND mps.map_partition = prc.map_partition
        AND mps.player_steam_id = prc.player_steam_id
    LEFT JOIN trade_by_player AS tbp
        ON mps.match_id = tbp.match_id
        AND mps.map_partition = tbp.map_partition
        AND mps.player_steam_id = tbp.player_steam_id
    LEFT JOIN utility_by_player AS ubp
        ON mps.match_id = ubp.match_id
        AND mps.map_partition = ubp.map_partition
        AND mps.player_steam_id = ubp.player_steam_id
    LEFT JOIN utility_source_coverage AS usc
        ON mps.match_id = usc.match_id
        AND mps.map_partition = usc.map_partition
    LEFT JOIN clutch_by_player AS cbp
        ON mps.match_id = cbp.match_id
        AND mps.map_partition = cbp.map_partition
        AND mps.player_steam_id = cbp.player_steam_id
    LEFT JOIN awp_by_player AS abp
        ON mps.match_id = abp.match_id
        AND mps.map_partition = abp.map_partition
        AND mps.player_steam_id = abp.player_steam_id
    -- Bring in pre-computed opponent_hltv_id_int (derived once in distinct_match_dates).
    -- LEFT JOIN so player rows with player_team_hltv_id IS NULL are preserved (dmd has no
    -- such rows due to its WHERE filter; those players get opponent_hltv_id_int = NULL).
    LEFT JOIN distinct_match_dates AS dmd
        ON mps.match_id = dmd.match_id
        AND CAST(mps.player_team_hltv_id AS INTEGER) = dmd.team_hltv_id_int
    -- As-of ranking joins: keyed on (match_id, team_hltv_id_int) which was deduplicated above.
    LEFT JOIN player_team_rank_asof AS ptr
        ON mps.match_id = ptr.match_id
        AND CAST(mps.player_team_hltv_id AS INTEGER) = ptr.team_hltv_id_int
    LEFT JOIN opponent_team_rank_asof AS otr
        ON mps.match_id = otr.match_id
        AND dmd.opponent_hltv_id_int = otr.opponent_hltv_id_int
),
metric_rows AS (
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'clutch' AS component,
        'clutch_win_rate' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.clutch_opportunities > 0 THEN base.clutch_win_rate ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.clutch_opportunities AS DOUBLE) AS opportunities,
        CAST(base.clutch_opportunities AS DOUBLE) AS effective_n,
        CASE WHEN base.clutch_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.clutch_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_clutch_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'clutch' AS component,
        'multikill_conversion_rate' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.multikill_opportunities > 0 THEN base.multikill_conversion_rate ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.multikill_opportunities AS DOUBLE) AS opportunities,
        CAST(base.multikill_opportunities AS DOUBLE) AS effective_n,
        CASE WHEN base.multikill_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.multikill_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_multikill_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'combat' AS component,
        'damage_per_round' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.rounds_played > 0 THEN base.damage_per_round ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.rounds_played AS DOUBLE) AS opportunities,
        CAST(base.rounds_played AS DOUBLE) AS effective_n,
        CASE WHEN base.rounds_played > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.rounds_played > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_rounds_played' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'combat' AS component,
        'kills_per_round' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.rounds_played > 0 THEN base.kills_per_round ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.rounds_played AS DOUBLE) AS opportunities,
        CAST(base.rounds_played AS DOUBLE) AS effective_n,
        CASE WHEN base.rounds_played > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.rounds_played > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_rounds_played' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'combat' AS component,
        'survival_rate' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.rounds_played > 0 THEN base.survival_rate ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.rounds_played AS DOUBLE) AS opportunities,
        CAST(base.rounds_played AS DOUBLE) AS effective_n,
        CASE WHEN base.rounds_played > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.rounds_played > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_rounds_played' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'opening' AS component,
        'opening_death_rate' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.opening_duel_opportunities > 0 THEN base.opening_death_rate ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.opening_duel_opportunities AS DOUBLE) AS opportunities,
        CAST(base.opening_duel_opportunities AS DOUBLE) AS effective_n,
        CASE WHEN base.opening_duel_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.opening_duel_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_opening_duel_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'opening' AS component,
        'opening_kill_rate' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.opening_duel_opportunities > 0 THEN base.opening_kill_rate ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.opening_duel_opportunities AS DOUBLE) AS opportunities,
        CAST(base.opening_duel_opportunities AS DOUBLE) AS effective_n,
        CASE WHEN base.opening_duel_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.opening_duel_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_opening_duel_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'sniping' AS component,
        'awp_kill_share' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.awp_kill_opportunities > 0 THEN base.awp_kill_share ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.awp_kill_opportunities AS DOUBLE) AS opportunities,
        CAST(base.awp_kill_opportunities AS DOUBLE) AS effective_n,
        CASE WHEN base.awp_kill_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.awp_kill_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_awp_kill_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'trading' AS component,
        'trade_kill_conversion_rate' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.trade_kill_opportunities > 0 THEN base.trade_kill_conversion_rate ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.trade_kill_opportunities AS DOUBLE) AS opportunities,
        CAST(base.trade_kill_opportunities AS DOUBLE) AS effective_n,
        CASE WHEN base.trade_kill_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.trade_kill_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_trade_kill_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'trading' AS component,
        'traded_death_rate' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.trade_death_opportunities > 0 THEN base.traded_death_rate ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CAST(base.trade_death_opportunities AS DOUBLE) AS opportunities,
        CAST(base.trade_death_opportunities AS DOUBLE) AS effective_n,
        CASE WHEN base.trade_death_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.trade_death_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_trade_death_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'utility' AS component,
        'flash_assists_per_round' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.utility_source_rows > 0 AND base.utility_opportunities > 0 THEN base.flash_assists_per_round ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CASE WHEN base.utility_source_rows > 0 THEN CAST(base.utility_opportunities AS DOUBLE) ELSE CAST(0 AS DOUBLE) END AS opportunities,
        CASE WHEN base.utility_source_rows > 0 THEN CAST(base.utility_opportunities AS DOUBLE) ELSE CAST(0 AS DOUBLE) END AS effective_n,
        CASE WHEN base.utility_source_rows > 0 AND base.utility_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.utility_source_rows = 0 THEN 'missing_utility_event_state' WHEN base.utility_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_utility_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
    UNION ALL
    SELECT
        base.rating_version,
        base.config_hash,
        base.match_id,
        base.map_partition,
        base.match_key,
        base.match_date,
        base.match_datetime,
        base.map_name,
        base.event_key,
        base.event_name,
        base.player_steam_id,
        base.player_hltv_id,
        base.player_canonical_name,
        base.player_identity_status,
        base.player_name,
        'utility' AS component,
        'utility_damage_per_round' AS metric_id,
        base.observation_context,
        base.side_context,
        base.player_team_hltv_id,
        base.player_team_name,
        base.opponent_team_hltv_id,
        base.opponent_team_name,
        CASE WHEN base.utility_source_rows > 0 AND base.utility_opportunities > 0 THEN base.utility_damage_per_round ELSE CAST(NULL AS DOUBLE) END AS actual_value,
        CASE WHEN base.utility_source_rows > 0 THEN CAST(base.utility_opportunities AS DOUBLE) ELSE CAST(0 AS DOUBLE) END AS opportunities,
        CASE WHEN base.utility_source_rows > 0 THEN CAST(base.utility_opportunities AS DOUBLE) ELSE CAST(0 AS DOUBLE) END AS effective_n,
        CASE WHEN base.utility_source_rows > 0 AND base.utility_opportunities > 0 THEN TRUE ELSE FALSE END AS is_observed,
        CASE WHEN base.utility_source_rows = 0 THEN 'missing_utility_event_state' WHEN base.utility_opportunities > 0 THEN CAST(NULL AS VARCHAR) ELSE 'no_utility_opportunities' END AS availability_reason,
        base.team_rank_asof,
        base.team_points_asof,
        base.team_rank_is_observed,
        base.team_rank_availability_reason,
        base.opponent_rank_asof,
        base.opponent_points_asof,
        base.opponent_rank_is_observed,
        base.opponent_rank_availability_reason
    FROM base_observations AS base
)
SELECT
    rating_version,
    config_hash,
    match_id,
    map_partition,
    match_key,
    match_date,
    match_datetime,
    map_name,
    event_key,
    event_name,
    player_steam_id,
    player_hltv_id,
    player_canonical_name,
    player_identity_status,
    player_name,
    component,
    metric_id,
    observation_context,
    side_context,
    player_team_hltv_id,
    player_team_name,
    opponent_team_hltv_id,
    opponent_team_name,
    actual_value,
    opportunities,
    effective_n,
    is_observed,
    availability_reason,
    team_rank_asof,
    team_points_asof,
    team_rank_is_observed,
    team_rank_availability_reason,
    opponent_rank_asof,
    opponent_points_asof,
    opponent_rank_is_observed,
    opponent_rank_availability_reason
FROM metric_rows
