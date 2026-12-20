"""fact_match_team — gold_v2 L4 fact: one row per real-team side stint
(match_id, map_partition, team_identity_key, team_side, side_stint_number).

Spec card: gold/models/marts/gold_v2/specs/fact_match_team.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_match_team.yaml + policies.yaml.

Build recipe (plan v3 §5, the pattern proven on fact_player_round):

    require_window_dates()
    -> dbt.ref() to v2 facts/dims PLUS the mart-local scoped plant int
       (the one sanctioned exception to "v2 refs only" for this mart).
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs (card §8): gold_match_team_summary.py + the silver bomb-table
derivations of gold_objective_events.py + the staging derivations of
stg_silver_bomb_plant_events.sql / stg_silver_bomb_defuses.sql.

Definitional reconciliations (documented in the card, NOT silent):
  * Driving source is fact_team_round (L2) ⋈ dim_team_identity on
    (match_id, map_partition, team_identity_key). Joining on team_id would be
    wrong: side slots flip at half-time while the dim carries one row per
    identity (card §3).
  * Identity columns (team_identity_key, team_hltv_id, team_canonical_name,
    team_identity_status) are owned by dim_team_identity (DD7 SSOT) and are
    passthrough from the dim; this mart never recomputes them.
  * All seven legacy rate columns are DROPPED (DD2); rates live in the catalog.
  * The old objective-events GATING is REMOVED — plant/defuse atoms derive
    DIRECTLY from silver bomb tables via mart-local scoped ints (08-18
    resolution); v2 numbers can exceed old-gold on previously-zeroed rounds
    (M4.3 classification: definition change).
  * plants_attempted is NEW at this grain (old summary had no attempts column);
    it uses the legacy concat-key dedup from gold_objective_events.py:74-81.
  * traded_deaths is NEW at this grain (DD11 separate-measures convention);
    old summary carried only trade_kills.
  * The dual-source opening pair is preserved: opening_kills (round-flag sum
    from fact_team_round) and opening_kills_from_events (event-side recount
    from fact_opening_duel); consumers pick per catalog (C2/C6).
  * team_tier / team_world_rank are baked via the DD4 as-of join on
    platform_pg_team_rank_asof (open interval [valid_from, valid_to)).

Physical target: warehouse/gold_v2/fact_match_team on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates


def model(dbt, con):
    # 'gold_v2_terminal' is the phase-split marker: the v2 driver
    # builds int-phase with --exclude tag:gold_v2_terminal and terminal-phase
    # with --select tag:gold_v2_terminal in a SEPARATE dbt process (a python
    # terminal sharing a process with the full int set deterministically
    # SIGSEGVs post-write on Windows). EVERY gold_v2 python model must carry
    # it (pinned by gold/tests/test_gold_v2_build_chain.py).
    dbt.config(materialized="table", tags=["gold_v2", "gold_v2_terminal"])

    window_start, window_end = require_window_dates()

    delta_path = os.environ.get(
        "FACT_MATCH_TEAM_DELTA_PATH",
        gold_v2_delta_path("fact_match_team"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # L2 driving fact: round-grain team rows with team_identity_key stamped.
        "fact_team_round": dbt.ref("fact_team_round"),
        # Identity SSOT (DD7): joined on identity key, NOT team_id.
        "dim_team_identity": dbt.ref("dim_team_identity"),
        # Event-side opening-kill recount (C2 dual source).
        "opening_duel": dbt.ref("fact_opening_duel"),
        # Mart-local scoped int for plants_attempted (fact_team_round does not
        # carry attempts; card §2 / §4).
        "plant_scoped": dbt.ref("int_match_team_bomb_plant_events_scoped"),
        # DD4 as-of rank dim (platform_pg ATTACH mirror).
        "team_rank_asof": dbt.ref("platform_pg_team_rank_asof"),
    }
    sql = """
    WITH fact_team_round AS (
        SELECT * FROM _fmt_fact_team_round
    ),
    dim_team_identity AS (
        SELECT * FROM _fmt_dim_team_identity
    ),
    plant_scoped AS (
        SELECT * FROM _fmt_plant_scoped
    ),
    opening_duel AS (
        SELECT * FROM _fmt_opening_duel
    ),
    plants_attempted AS (
        -- Team attribution by actor side-slot (actor_team_id = team_id).
        -- Concat-key dedup mirrors gold_objective_events.py:74-81.
        SELECT
            match_id, map_partition, round_num, team_id,
            CAST(COUNT(DISTINCT plant_dedupe_key) AS BIGINT) AS plants_attempted
        FROM (
            SELECT
                bp.match_id, bp.map_partition, bp.round_num,
                COALESCE(
                    bp.actor_team_id,
                    CASE bp.actor_team
                        WHEN 'CT' THEN 3
                        WHEN 'T' THEN 2
                    END
                ) AS team_id,
                CONCAT_WS('|',
                    CAST(bp.match_id AS varchar), CAST(bp.map_partition AS varchar),
                    CAST(bp.round_num AS varchar), CAST(bp.plant_start_tick AS varchar),
                    COALESCE(CAST(bp.actor_steam_id AS varchar), 'unknown_actor'),
                    COALESCE(CAST(bp.actor_team_id AS varchar), 'unknown_team_id'),
                    COALESCE(CAST(bp.actor_team AS varchar), 'unknown_team')
                ) AS plant_dedupe_key
            FROM plant_scoped AS bp
        ) AS keyed
        GROUP BY match_id, map_partition, round_num, team_id
    ),
    opening_kills_from_events AS (
        -- Event-side recount from fact_opening_duel (card §3 / §4).
        SELECT
            match_id, map_partition, round_num,
            opening_killer_team_id AS team_id,
            CAST(COUNT(*) AS BIGINT) AS opening_kills_from_events
        FROM opening_duel
        WHERE opening_killer_team_id IS NOT NULL
        GROUP BY match_id, map_partition, round_num, opening_killer_team_id
    ),
    team_round_atoms AS (
        -- 1:1 join of the round-grain driving set to its pre-aggregated atoms.
        SELECT
            ftr.match_id, ftr.map_partition, ftr.round_num,
            ftr.team_id,
            ftr.match_date,
            -- Shared match-context block (carried from fact_team_round).
            ftr.match_key,
            ftr.match_datetime,
            ftr.map_name, ftr.event_key, ftr.event_name,
            ftr.team1_key, ftr.team2_key, ftr.team1_name, ftr.team2_name,
            ftr.team1_hltv_id, ftr.team2_hltv_id,
            -- Side/identity attributes.
            ftr.team_side,
            -- DD7: identity columns are owned by dim_team_identity; join on the
            -- canonical identity key, not the side-slot team_id.
            dti.team_identity_key,
            dti.team_hltv_id,
            dti.team_canonical_name,
            dti.team_identity_status,
            dti.team_clan_name,
            -- Freeze-end equipment value used for the C3 own_buy_type axis.
            ftr.start_equipment_value,
            -- C3 own_buy_type: NULL equipment maps to 'unknown'.
            ftr.own_buy_type,
            -- Measures (BIGINT additive, COALESCE 0).
            ftr.kills,
            ftr.deaths,
            ftr.trade_kills,
            ftr.traded_deaths,
            ftr.damage_dealt,
            ftr.team_damage,
            ftr.plants,
            COALESCE(pa.plants_attempted, 0) AS plants_attempted,
            ftr.defuse_attempts,
            ftr.successful_defuses,
            ftr.multikill_players,
            -- Outcome & opening flags.
            ftr.winner_team_id,
            ftr.round_won,
            ftr.opening_kill_for_team,
            COALESCE(okf.opening_kills_from_events, 0) AS opening_kills_from_events
        FROM fact_team_round AS ftr
        LEFT JOIN dim_team_identity AS dti
            ON ftr.match_id = dti.match_id
            AND ftr.map_partition = dti.map_partition
            AND ftr.team_identity_key = dti.team_identity_key
        LEFT JOIN plants_attempted AS pa
            ON ftr.match_id = pa.match_id
            AND ftr.map_partition = pa.map_partition
            AND ftr.round_num = pa.round_num
            AND ftr.team_id = pa.team_id
        LEFT JOIN opening_kills_from_events AS okf
            ON ftr.match_id = okf.match_id
            AND ftr.map_partition = okf.map_partition
            AND ftr.round_num = okf.round_num
            AND ftr.team_id = okf.team_id
    ),
    side_ordered_rounds AS (
        -- Stint construction absorbed from gold_match_team_summary.py:58-86.
        -- Both window ORDER BYs (here and in stinted_rounds) MUST be total:
        -- two team rows of one round can share a team_identity_key (unresolved
        -- 'hltv:' key, or both sides resolving to one HLTV id), and
        -- (match_id, map_partition, round_num, team_id) is the unique grain of
        -- fact_team_round. Ordering by round_num alone left the tie order, and
        -- hence side_stint_number, to physical row order / thread scheduling.
        SELECT
            tra.*,
            LAG(tra.team_side) OVER (
                PARTITION BY tra.match_id, tra.map_partition, tra.team_identity_key
                ORDER BY tra.round_num, tra.team_id
            ) AS previous_team_side
        FROM team_round_atoms AS tra
    ),
    side_change_rounds AS (
        SELECT
            sor.*,
            CASE
                WHEN sor.previous_team_side IS NULL THEN 1
                WHEN sor.team_side <> sor.previous_team_side THEN 1
                ELSE 0
            END AS side_change_flag
        FROM side_ordered_rounds AS sor
    ),
    stinted_rounds AS (
        SELECT
            scr.*,
            CAST(SUM(scr.side_change_flag) OVER (
                PARTITION BY scr.match_id, scr.map_partition, scr.team_identity_key
                ORDER BY scr.round_num, scr.team_id
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS BIGINT) AS side_stint_number
        FROM side_change_rounds AS scr
    ),
    team_rollup AS (
        SELECT
            sr.match_id, sr.map_partition, sr.team_identity_key,
            sr.team_side, sr.side_stint_number,
            -- Partition/replace key and match-context block: MAX per column
            -- (values are match-grain constants).
            MAX(sr.match_date) AS match_date,
            MAX(sr.match_key) AS match_key,
            MAX(sr.match_datetime) AS match_datetime,
            MAX(sr.map_name) AS map_name,
            MAX(sr.event_key) AS event_key,
            MAX(sr.event_name) AS event_name,
            MAX(sr.team1_key) AS team1_key,
            MAX(sr.team2_key) AS team2_key,
            MAX(sr.team1_name) AS team1_name,
            MAX(sr.team2_name) AS team2_name,
            MAX(sr.team1_hltv_id) AS team1_hltv_id,
            MAX(sr.team2_hltv_id) AS team2_hltv_id,
            -- Identity attributes (MAX per stint; dim_team_identity owns them).
            MAX(sr.team_hltv_id) AS team_hltv_id,
            MAX(sr.team_canonical_name) AS team_canonical_name,
            MAX(sr.team_identity_status) AS team_identity_status,
            MAX(sr.team_clan_name) AS team_clan_name,
            MAX(sr.team_id) AS team_id,
            -- Stint bounds.
            MIN(sr.round_num) AS start_round_num,
            MAX(sr.round_num) AS end_round_num,
            -- Measures (all BIGINT additive, SUM over round rows).
            CAST(COUNT(*) AS BIGINT) AS rounds_played,
            CAST(SUM(sr.round_won) AS BIGINT) AS rounds_won,
            CAST(SUM(CASE WHEN sr.round_won = 0 THEN 1 ELSE 0 END) AS BIGINT) AS rounds_lost,
            CAST(SUM(sr.kills) AS BIGINT) AS kills,
            CAST(SUM(sr.deaths) AS BIGINT) AS deaths,
            CAST(SUM(sr.trade_kills) AS BIGINT) AS trade_kills,
            CAST(SUM(sr.traded_deaths) AS BIGINT) AS traded_deaths,
            CAST(SUM(sr.damage_dealt) AS BIGINT) AS damage_dealt,
            CAST(SUM(sr.team_damage) AS BIGINT) AS team_damage,
            CAST(SUM(sr.opening_kill_for_team) AS BIGINT) AS opening_kills,
            CAST(SUM(sr.opening_kills_from_events) AS BIGINT) AS opening_kills_from_events,
            CAST(SUM(CASE WHEN sr.opening_kill_for_team = 1 AND sr.round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS rounds_won_after_opening_kill,
            CAST(SUM(CASE WHEN sr.own_buy_type = 'eco' THEN 1 ELSE 0 END) AS BIGINT) AS eco_rounds,
            CAST(SUM(CASE WHEN sr.own_buy_type = 'eco' AND sr.round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS eco_round_wins,
            CAST(SUM(CASE WHEN sr.own_buy_type = 'force' THEN 1 ELSE 0 END) AS BIGINT) AS force_rounds,
            CAST(SUM(CASE WHEN sr.own_buy_type = 'force' AND sr.round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS force_round_wins,
            CAST(SUM(CASE WHEN sr.own_buy_type = 'full' THEN 1 ELSE 0 END) AS BIGINT) AS full_rounds,
            CAST(SUM(CASE WHEN sr.own_buy_type = 'full' AND sr.round_won = 1 THEN 1 ELSE 0 END) AS BIGINT) AS full_round_wins,
            CAST(SUM(sr.multikill_players) AS BIGINT) AS multikill_players,
            CAST(SUM(sr.plants_attempted) AS BIGINT) AS plants_attempted,
            CAST(SUM(sr.plants) AS BIGINT) AS plants,
            CAST(SUM(sr.defuse_attempts) AS BIGINT) AS defuse_attempts,
            CAST(SUM(sr.successful_defuses) AS BIGINT) AS successful_defuses
        FROM stinted_rounds AS sr
        GROUP BY
            sr.match_id, sr.map_partition, sr.team_identity_key,
            sr.team_side, sr.side_stint_number
    )

    SELECT
        -- Grain keys + partition/replace key.
        trl.match_id,
        trl.map_partition,
        trl.team_identity_key,
        trl.team_side,
        trl.side_stint_number,
        trl.match_date,
        -- Shared match-context block.
        trl.match_key,
        trl.match_datetime,
        trl.map_name, trl.event_key, trl.event_name,
        trl.team1_key, trl.team2_key, trl.team1_name, trl.team2_name,
        trl.team1_hltv_id, trl.team2_hltv_id,
        -- Identity attributes (DD7 passthrough; DD17 canonical-name dominance).
        trl.team_hltv_id,
        trl.team_canonical_name,
        trl.team_identity_status,
        trl.team_clan_name,
        trl.team_id,
        -- DD4 tier bake: exclusive as-of bands; 'unranked' conflates
        -- no-snapshot/no-identity (N10, documented in policies.yaml).
        COALESCE(tra.rank_tier, 'unranked') AS team_tier,
        tra.world_rank AS team_world_rank,
        -- Stint bounds.
        trl.start_round_num,
        trl.end_round_num,
        -- Measures (all BIGINT additive atoms).
        trl.rounds_played,
        trl.rounds_won,
        trl.rounds_lost,
        trl.kills,
        trl.deaths,
        trl.trade_kills,
        trl.traded_deaths,
        trl.damage_dealt,
        trl.team_damage,
        trl.opening_kills,
        trl.opening_kills_from_events,
        trl.rounds_won_after_opening_kill,
        trl.eco_rounds, trl.eco_round_wins,
        trl.force_rounds, trl.force_round_wins,
        trl.full_rounds, trl.full_round_wins,
        trl.multikill_players,
        trl.plants_attempted,
        trl.plants,
        trl.defuse_attempts,
        trl.successful_defuses
    FROM team_rollup AS trl
    LEFT JOIN _fmt_team_rank_asof AS tra
        ON trl.team_hltv_id = tra.hltv_team_id
        AND tra.valid_from <= trl.match_date
        AND trl.match_date < tra.valid_to
    """

    with registered_refs(con, "_fmt_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_match_team] Window {window_start}..{window_end}: "
            f"{arrow_table.num_rows} rows",
            flush=True,
        )

        # Idempotent window re-runs: delete-window-then-append via replaceWhere.
        replace_predicate = (
            f"match_date >= DATE '{window_start}' "
            f"AND match_date <= DATE '{window_end}'"
        )
        write_gold_delta(
            arrow_table=arrow_table,
            delta_path=delta_path,
            replace_predicate=replace_predicate,
            storage_options=storage_options,
            model_name="fact_match_team",
        )

    return arrow_table
