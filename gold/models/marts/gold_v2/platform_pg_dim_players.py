"""
============================================================================
platform_pg_dim_players — gold_v2 mirror of the reused dim_players.
============================================================================
WHY THIS EXISTS (deviation from the spec cards' "v2 refs: ... dim_players",
documented per task-spec adjudication rule): dbt.ref('dim_players') would
make the LEGACY dim model an ancestor of every gold_v2 consumer; the v2
driver's `--select +tag:gold_v2` would then REBUILD dim_players, and that
python model writes a full overwrite to the FROZEN warehouse/gold/dim_players
Delta (legacy freeze violation). The cards' own qualifier — "platform_pg ATTACH,
reused dims" (DD1) — is therefore implemented literally: this model ATTACHes
the platform database READ_ONLY (gold_pipeline.platform_pg_mirror) and re-derives the dim
content from the same source tables, leaving the frozen dim untouched.

Faithful subset of dim_players.py (steps 1-3, 6, 8): the DD17 canonical-name
chain COALESCE(authority_nickname, most_recent_roster_nickname), identical
ranking and filters. Columns intentionally dropped (no v2 consumer):
canonical_name_source, nickname_aliases. Grain: one row per hltv_player_id.

Static (no match_date window) — plain not_null/unique tests only; the
windowed test macros render a match_date predicate this model does not have.
============================================================================
"""

from gold_pipeline.platform_pg_mirror import read_platform_pg

SQL = """
WITH dim_players_authority AS (
    -- Authoritative snapshot, ranked most-recent per id (dim_players.py step 1).
    SELECT hltv_player_id, nickname AS authority_nickname
    FROM (
        SELECT dp.hltv_player_id, dp.nickname,
            ROW_NUMBER() OVER (
                PARTITION BY dp.hltv_player_id
                ORDER BY dp.updated_at DESC NULLS LAST, dp.nickname ASC
            ) AS rn
        FROM platform_pg.hltv_metadata_bronze.dim_players AS dp
        WHERE dp.hltv_player_id IS NOT NULL
          AND dp.nickname        IS NOT NULL
          AND TRIM(dp.nickname)  <> ''
    ) AS ranked
    WHERE rn = 1
),
roster_nickname_obs AS (
    -- dim_players.py step 2: roster nickname observations.
    SELECT
        btp.hltv_player_id, btp.player_nickname AS nickname,
        btp.start_date, btp.updated_at
    FROM platform_pg.hltv_metadata_bronze.bridge_team_players AS btp
    WHERE btp.hltv_player_id   IS NOT NULL
      AND btp.player_nickname  IS NOT NULL
      AND TRIM(btp.player_nickname) <> ''
),
most_recent_roster_nickname AS (
    -- dim_players.py step 3: rename-safe fallback, most recent per id.
    SELECT hltv_player_id, nickname AS most_recent_roster_nickname
    FROM (
        SELECT hltv_player_id, nickname,
            ROW_NUMBER() OVER (
                PARTITION BY hltv_player_id
                ORDER BY start_date DESC NULLS LAST, updated_at DESC NULLS LAST, nickname ASC
            ) AS rn
        FROM roster_nickname_obs
    ) AS ranked
    WHERE rn = 1
),
all_player_ids AS (
    -- dim_players.py step 6: ids from any source.
    SELECT hltv_player_id FROM dim_players_authority
    UNION
    SELECT hltv_player_id FROM most_recent_roster_nickname
)

SELECT
    pid.hltv_player_id,
    COALESCE(dpa.authority_nickname, mrrn.most_recent_roster_nickname) AS canonical_nickname
FROM all_player_ids AS pid
LEFT JOIN dim_players_authority       AS dpa  ON pid.hltv_player_id = dpa.hltv_player_id
LEFT JOIN most_recent_roster_nickname AS mrrn ON pid.hltv_player_id = mrrn.hltv_player_id
"""


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold_v2"])
    return read_platform_pg(con, SQL)
