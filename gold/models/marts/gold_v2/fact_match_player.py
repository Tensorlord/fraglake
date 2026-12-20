"""fact_match_player — gold_v2 L3 fact: one row per player per map.

Spec card: gold/models/marts/gold_v2/specs/fact_match_player.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_match_player.yaml + policies.yaml.

Build recipe (plan v3 §5, the pattern proven on fact_player_round):

    require_window_dates()
    -> dbt.ref() to v2 facts (fact_player_round, fact_team_round) and the
       platform_pg dim mirrors ONLY (never silver directly)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs (card §8): gold_match_player_summary.py — per-map SUM rollup over the
hub fact_player_round atoms, with rounds_won from fact_team_round and the DD4
tier/rank as-of bake.

Definitional reconciliations (documented in the card, NOT silent):
  * Utility merge is fully absorbed into fact_player_round: this mart sums
    flash_assists, grenades_thrown, total_utility_actions from fact_player_round
    directly; no second utility source.
  * DD2 drops: adr, kast_rate, opening_duel_success_rate, multikill_round_rate
    are NOT stored here; the catalog computes them via NULLIF-guarded sum÷sum.
  * The single sanctioned DD2 exception (C5): kdr_ratio is a per-map non-additive
    ratio = kills / deaths, NULL when deaths = 0. The legacy deaths=0 -> kdr=kills
    special case is removed (policy-neutral DD3).
  * Dropped-with-reason: the deprecated duplicate twin column ``clan_name`` is
    retired; player_clan_name carries the raw diagnostic.
  * Canonical-name dominance (DD17): display names come from dim_players /
    dim_team first, then the silver-resolved canonical carried by
    fact_player_round; raw per-round names are diagnostic-only.

Physical target: warehouse/gold_v2/fact_match_player on the explicit OVH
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
        "FACT_MATCH_PLAYER_DELTA_PATH",
        gold_v2_delta_path("fact_match_player"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # v2 facts — atoms + identity + match context.
        "player_round": dbt.ref("fact_player_round"),
        "team_round": dbt.ref("fact_team_round"),
        # Reused dims via the v2 platform_pg mirrors (DD1, DD4).
        "dim_players": dbt.ref("platform_pg_dim_players"),
        "dim_team": dbt.ref("platform_pg_dim_team"),
        "team_rank_asof": dbt.ref("platform_pg_team_rank_asof"),
    }
    sql = f"""
    WITH player_round AS (
        SELECT * FROM _fmp_player_round
    ),
    team_round AS (
        SELECT * FROM _fmp_team_round
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _fmp_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id (join-on-id only,
        -- never name-matching).
        SELECT hltv_team_id, canonical_team_name
        FROM _fmp_dim_team
    ),
    rank_asof_ref AS (
        SELECT hltv_team_id, valid_from, valid_to, rank_tier, world_rank
        FROM _fmp_team_rank_asof
    ),
    player_round_outcome AS (
        -- Round-grain join to fact_team_round for the rounds_won atom.
        -- fact_team_round is unique per (round, team_id); the LEFT JOIN is
        -- N:1 per player-round and cannot fan out. Missing team-round rows
        -- count as 0 (legacy semantics kept, card §3).
        SELECT
            pr.match_id,
            pr.map_partition,
            pr.round_num,
            pr.player_steam_id,
            pr.match_date,
            -- Match-context block (shared 11 columns, constant per map).
            pr.match_key,
            pr.match_datetime,
            pr.map_name,
            pr.event_key,
            pr.event_name,
            pr.team1_key,
            pr.team2_key,
            pr.team1_name,
            pr.team2_name,
            pr.team1_hltv_id,
            pr.team2_hltv_id,
            -- Identity attributes (MAX-rolled up next CTE unless noted).
            pr.player_hltv_id,
            pr.player_canonical_name,
            pr.player_team_hltv_id,
            pr.player_identity_status,
            pr.player_name,
            pr.player_raw_name,
            pr.player_team_id,
            pr.player_clan_name,
            -- Additive atoms from fact_player_round (the hub utility merge).
            pr.kills,
            pr.deaths,
            pr.assists,
            pr.damage_dealt,
            pr.damage_taken,
            pr.team_damage_dealt,
            pr.team_damage_taken,
            pr.flashes_thrown,
            pr.enemy_flashes,
            pr.enemy_flash_duration_seconds,
            pr.enemy_flash_duration_raw_seconds_sum,
            pr.grenade_damage,
            pr.flash_assists,
            pr.grenades_thrown,
            pr.total_utility_actions,
            pr.opening_kill,
            pr.opening_death,
            pr.kast_round,
            pr.survived,
            pr.got_traded,
            pr.multikill_class,
            ftr.round_won
        FROM player_round AS pr
        LEFT JOIN team_round AS ftr
            ON pr.match_id = ftr.match_id
            AND pr.map_partition = ftr.map_partition
            AND pr.round_num = ftr.round_num
            AND pr.player_team_id = ftr.team_id
    ),
    grouped AS (
        SELECT
            match_id,
            map_partition,
            player_steam_id,
            -- Partition/replace key and match-context block: MAX per column
            -- over the map's rounds (values are match-grain constants).
            MAX(match_date) AS match_date,
            MAX(match_key) AS match_key,
            MAX(match_datetime) AS match_datetime,
            MAX(map_name) AS map_name,
            MAX(event_key) AS event_key,
            MAX(event_name) AS event_name,
            MAX(team1_key) AS team1_key,
            MAX(team2_key) AS team2_key,
            MAX(team1_name) AS team1_name,
            MAX(team2_name) AS team2_name,
            MAX(team1_hltv_id) AS team1_hltv_id,
            MAX(team2_hltv_id) AS team2_hltv_id,
            -- Identity attributes (MAX per map unless noted).
            MAX(player_hltv_id) AS player_hltv_id,
            MAX(player_canonical_name) AS player_canonical_name_src,
            MAX(player_team_hltv_id) AS player_team_hltv_id,
            MAX(player_identity_status) AS player_identity_status,
            MAX(player_name) AS player_name,
            MAX(player_raw_name) AS player_raw_name,
            MAX(player_team_id) AS player_team_id,
            MAX(player_clan_name) AS player_clan_name,
            -- Measures (all additive atoms, SUM/COUNT per map).
            CAST(COUNT(*) AS BIGINT) AS rounds_played,
            CAST(SUM(COALESCE(round_won, 0)) AS BIGINT) AS rounds_won,
            CAST(SUM(kills) AS BIGINT) AS kills,
            CAST(SUM(deaths) AS BIGINT) AS deaths,
            CAST(SUM(assists) AS BIGINT) AS assists,
            CAST(SUM(damage_dealt) AS BIGINT) AS damage_dealt,
            CAST(SUM(damage_taken) AS BIGINT) AS damage_taken,
            CAST(SUM(team_damage_dealt) AS BIGINT) AS team_damage_dealt,
            CAST(SUM(team_damage_taken) AS BIGINT) AS team_damage_taken,
            CAST(SUM(flashes_thrown) AS BIGINT) AS flashes_thrown,
            CAST(SUM(enemy_flashes) AS BIGINT) AS enemy_flashes,
            SUM(enemy_flash_duration_seconds) AS enemy_flash_duration_seconds,
            SUM(enemy_flash_duration_raw_seconds_sum) AS enemy_flash_duration_raw_seconds_sum,
            CAST(SUM(grenade_damage) AS BIGINT) AS grenade_damage,
            CAST(SUM(flash_assists) AS BIGINT) AS flash_assists,
            CAST(SUM(grenades_thrown) AS BIGINT) AS grenades_thrown,
            CAST(SUM(total_utility_actions) AS BIGINT) AS total_utility_actions,
            CAST(SUM(opening_kill) AS BIGINT) AS opening_kills,
            CAST(SUM(opening_death) AS BIGINT) AS opening_deaths,
            CAST(SUM(kast_round) AS BIGINT) AS kast_rounds,
            CAST(SUM(survived) AS BIGINT) AS survived_rounds,
            CAST(SUM(got_traded) AS BIGINT) AS got_traded_rounds,
            CAST(SUM(CASE WHEN multikill_class = '2k' THEN 1 ELSE 0 END) AS BIGINT) AS rounds_2k,
            CAST(SUM(CASE WHEN multikill_class = '3k' THEN 1 ELSE 0 END) AS BIGINT) AS rounds_3k,
            CAST(SUM(CASE WHEN multikill_class = '4k' THEN 1 ELSE 0 END) AS BIGINT) AS rounds_4k,
            CAST(SUM(CASE WHEN multikill_class = '5k' THEN 1 ELSE 0 END) AS BIGINT) AS rounds_5k
        FROM player_round_outcome
        GROUP BY match_id, map_partition, player_steam_id
    )

    SELECT
        -- Grain keys + partition/replace key.
        g.match_id,
        g.map_partition,
        g.player_steam_id,
        g.match_date,
        -- Shared match-context block.
        g.match_key,
        g.match_datetime,
        g.map_name,
        g.event_key,
        g.event_name,
        g.team1_key,
        g.team2_key,
        g.team1_name,
        g.team2_name,
        g.team1_hltv_id,
        g.team2_hltv_id,
        -- Identity attributes (DD3 policy-neutral; DD17 canonical-name dominance).
        g.player_hltv_id,
        COALESCE(dpr.canonical_nickname, g.player_canonical_name_src, NULL) AS player_canonical_name,
        g.player_team_hltv_id,
        dtr.canonical_team_name AS team_canonical_name,
        g.player_identity_status,
        g.player_name,
        g.player_raw_name,
        g.player_team_id,
        g.player_clan_name,
        -- DD4 tier bake (new at mart level): exclusive as-of bands on the team
        -- rank interval bridge; 'unranked' conflates no-snapshot/no-identity
        -- (N10, documented in policies.yaml graduated_bands.team_tier).
        COALESCE(tra.rank_tier, 'unranked') AS team_tier,
        tra.world_rank AS team_world_rank,
        -- Measures (all BIGINT additive atoms, except the DD2 sum+count pair
        -- and the single sanctioned non-additive kdr_ratio exception).
        g.rounds_played,
        g.rounds_won,
        g.kills,
        g.deaths,
        g.assists,
        g.damage_dealt,
        g.damage_taken,
        g.team_damage_dealt,
        g.team_damage_taken,
        g.flashes_thrown,
        g.enemy_flashes,
        g.enemy_flash_duration_seconds,
        g.enemy_flash_duration_raw_seconds_sum,
        g.grenade_damage,
        g.flash_assists,
        g.grenades_thrown,
        g.total_utility_actions,
        g.opening_kills,
        g.opening_deaths,
        g.opening_kills + g.opening_deaths AS opening_duel_attempts,
        g.kast_rounds,
        g.survived_rounds,
        g.got_traded_rounds,
        g.rounds_2k,
        g.rounds_3k,
        g.rounds_4k,
        g.rounds_5k,
        -- C5: the single sanctioned DD2 exception — per-map kdr ratio.
        CASE
            WHEN g.deaths = 0 THEN NULL
            ELSE CAST(g.kills AS DOUBLE) / CAST(g.deaths AS DOUBLE)
        END AS kdr_ratio
    FROM grouped AS g
    LEFT JOIN dim_players_ref AS dpr
        ON g.player_hltv_id = dpr.hltv_player_id
    LEFT JOIN dim_team_ref AS dtr
        ON g.player_team_hltv_id = dtr.hltv_team_id
    LEFT JOIN rank_asof_ref AS tra
        ON g.player_team_hltv_id = tra.hltv_team_id
        AND tra.valid_from <= g.match_date
        AND g.match_date < tra.valid_to
    """

    with registered_refs(con, "_fmp_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_match_player] Window {window_start}..{window_end}: "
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
            model_name="fact_match_player",
        )

    return arrow_table
