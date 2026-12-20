"""
============================================================================
platform_pg_team_rank_asof — gold_v2 mirror of the reused dim_team_rank_asof
(DD4 tier bake source).
============================================================================
Same deviation rationale as platform_pg_dim_players (see its header): the cards'
"platform_pg ATTACH, reused dims" implemented literally so the FROZEN legacy
agent_team_rank_asof model/Delta is never rebuilt by the v2 driver.

Verbatim derivation from agent_team_rank_asof.py steps 1-4 (same ranking,
same open [valid_from, valid_to) interval bridge, same graduated bands):
one row per (hltv_team_id, valid_from); most recent snapshot per team is
open-ended (valid_to = far-future sentinel). v2 consumers as-of join on
`hltv_team_id = <team id> AND valid_from <= match_date AND match_date <
valid_to` (policies.yaml graduated_bands.team_tier.as_of_join) — 1:1 because
intervals are contiguous and non-overlapping by construction (LEAD chain
over deduped snapshots).

Static (no match_date window) — plain tests only. The DATE '9999-12-31'
sentinel is interval-bridge logic, NOT event-state routing, so this model is
exempt from the no-date-literal int lint (guard test documents the split).
============================================================================
"""

from gold_pipeline.platform_pg_mirror import read_platform_pg

SQL = """
WITH ranking_snapshots AS (
    -- agent_team_rank_asof.py step 1: raw snapshots (hltv_world_rank NOT NULL upstream).
    SELECT
        r.hltv_team_id,
        r.snapshot_date  AS valid_from,
        r.hltv_world_rank AS world_rank,
        r.valve_ranking   AS valve_ranking
    FROM platform_pg.hltv_metadata_bronze.fact_team_rankings AS r
    WHERE r.hltv_team_id  IS NOT NULL
      AND r.snapshot_date IS NOT NULL
),
deduped_snapshots AS (
    -- agent_team_rank_asof.py step 2: one coherent row per (team, valid_from).
    SELECT
        hltv_team_id,
        valid_from,
        world_rank,
        valve_ranking
    FROM ranking_snapshots
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY hltv_team_id, valid_from
        ORDER BY world_rank ASC, valve_ranking ASC NULLS LAST
    ) = 1
),
intervals AS (
    -- agent_team_rank_asof.py step 3: open [valid_from, valid_to) intervals.
    SELECT
        hltv_team_id,
        valid_from,
        valid_to,
        world_rank,
        valve_ranking
    FROM (
        SELECT
            hltv_team_id,
            valid_from,
            world_rank,
            valve_ranking,
            COALESCE(
                LEAD(valid_from) OVER (PARTITION BY hltv_team_id ORDER BY valid_from),
                DATE '9999-12-31'
            ) AS valid_to
        FROM deduped_snapshots
    ) AS leaded
)

-- agent_team_rank_asof.py step 4: graduated rank_tier bands.
SELECT
    hltv_team_id,
    valid_from,
    valid_to,
    world_rank,
    valve_ranking,
    CASE
        WHEN world_rank IS NULL     THEN 'unranked'
        WHEN world_rank <= 10       THEN 'top10'
        WHEN world_rank <= 20       THEN 'top20'
        WHEN world_rank <= 30       THEN 'top30'
        WHEN world_rank <= 50       THEN 'top50'
        ELSE                             'ranked_other'
    END AS rank_tier
FROM intervals
ORDER BY hltv_team_id, valid_from
"""


def model(dbt, con):
    dbt.config(materialized="table", tags=["gold_v2"])
    return read_platform_pg(con, SQL)
