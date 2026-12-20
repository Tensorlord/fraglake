"""
============================================================================
platform_pg_dim_team — gold_v2 mirror of the reused dim_team.
============================================================================
Same deviation rationale as platform_pg_dim_players (see its header): the cards'
"platform_pg ATTACH, reused dims" implemented literally so the FROZEN legacy
dim_team model/Delta is never rebuilt by the v2 driver.

Faithful subset of dim_team.py (steps 1-5, 8, 10): the DD17 canonical-name
chain COALESCE(authority_team_name, most_recent_match_team_name), identical
ranking and filters. Columns intentionally dropped (no v2 consumer):
canonical_name_source, official_name_aliases, alias_normalized_list.
Grain: one row per hltv_team_id.

Static (no match_date window) — plain not_null/unique tests only.
============================================================================
"""

from gold_pipeline.platform_pg_mirror import read_platform_pg

SQL = """
WITH match_team1_names AS (
    -- dim_team.py step 1: team-name observations from dim_matches (team1 side).
    SELECT
        m.team1_hltv_id   AS hltv_team_id,
        m.team1_name      AS team_name,
        m.match_datetime
    FROM platform_pg.hltv_metadata_bronze.dim_matches AS m
    WHERE m.team1_hltv_id IS NOT NULL
      AND m.team1_name    IS NOT NULL
      AND TRIM(m.team1_name) <> ''
),
match_team2_names AS (
    -- dim_team.py step 2: team2 side.
    SELECT
        m.team2_hltv_id   AS hltv_team_id,
        m.team2_name      AS team_name,
        m.match_datetime
    FROM platform_pg.hltv_metadata_bronze.dim_matches AS m
    WHERE m.team2_hltv_id IS NOT NULL
      AND m.team2_name    IS NOT NULL
      AND TRIM(m.team2_name) <> ''
),
match_team_names AS (
    -- dim_team.py step 3.
    SELECT hltv_team_id, team_name, match_datetime FROM match_team1_names
    UNION ALL
    SELECT hltv_team_id, team_name, match_datetime FROM match_team2_names
),
most_recent_match_name AS (
    -- dim_team.py step 4: most-recent name per id from match history.
    SELECT hltv_team_id, team_name AS most_recent_match_team_name
    FROM (
        SELECT hltv_team_id, team_name,
            ROW_NUMBER() OVER (
                PARTITION BY hltv_team_id
                ORDER BY match_datetime DESC NULLS LAST, team_name ASC
            ) AS rn
        FROM match_team_names
    ) AS ranked
    WHERE rn = 1
),
dim_teams_authority AS (
    -- dim_team.py step 5: authoritative snapshot.
    SELECT dt.hltv_team_id, dt.team_name AS authority_team_name
    FROM platform_pg.hltv_metadata_bronze.dim_teams AS dt
    WHERE dt.hltv_team_id IS NOT NULL
      AND dt.team_name    IS NOT NULL
      AND TRIM(dt.team_name) <> ''
),
all_team_ids AS (
    -- dim_team.py step 8.
    SELECT DISTINCT hltv_team_id FROM dim_teams_authority
    UNION
    SELECT DISTINCT hltv_team_id FROM most_recent_match_name
)

SELECT
    tid.hltv_team_id,
    COALESCE(dta.authority_team_name, mrmn.most_recent_match_team_name) AS canonical_team_name
FROM all_team_ids AS tid
LEFT JOIN dim_teams_authority    AS dta  ON tid.hltv_team_id = dta.hltv_team_id
LEFT JOIN most_recent_match_name AS mrmn ON tid.hltv_team_id = mrmn.hltv_team_id
"""


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold_v2"])
    return read_platform_pg(con, SQL)
