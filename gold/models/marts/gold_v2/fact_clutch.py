"""fact_clutch — gold_v2 event fact: one row per 1vN clutch opportunity.

Spec card: gold/models/marts/gold_v2/specs/fact_clutch.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_clutch.yaml + policies.yaml.

Build recipe (plan v3 §5, pinned by gold/tests/test_gold_v2_build_chain.py):

    require_window_dates()
    -> dbt.ref() to v2 int intermediates / mart-local scoped ints / platform_pg dim
       mirrors ONLY (never silver directly — silver is read exclusively inside
       int_* SQL intermediates with gold_scope_predicate pushdown)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs (card §8): gold_clutch_events.py (362 ln) — the running-deaths state
machine (ordered_kills → running_deaths → deaths_with_prev → clutch_starts,
death count crossing to EXACTLY 4), team_deaths_by_event, alive_candidates
set difference + deterministic steam_id ranking, single-candidate resolution
+ team-default fallback COALESCE chain, clutch_stage_number sequencing,
opponent flip, clutch_win outcome join — plus gold_clutch_events_roster.sql
(7-branch named roster UNION over 4 silver tables, MAX per attribute per
(round, steam)) and gold_clutch_events_base_rounds.sql (→ int_round_base).

Documented changes vs old gold (card §8, NOT silent):
  * G2.2: the roster kill branches read int_kills_clean and therefore INHERIT
    its hygiene filter (suicides/team-kills/WORLD/r1-knife rows excluded) —
    the old roster read raw stg_silver_kill_events with only team/steam
    filters. A player whose ONLY round footprint was an excluded kill row
    drops from the roster (population delta classified under M4.3).
  * G2.3: player_hltv_id = COALESCE(int_player_round_identity.player_hltv_id,
    roster MAX) — the identity int is the v2-standard first source (the old
    model used the roster MAX only).
  * The two per-model player_states CTEs (player_team_identity /
    player_identity, gold_clutch_events.py:225-258) are replaced by the single
    scoped read int_player_round_identity.
  * The old duplicate twin column clan_name is DROPPED (deprecated in the old
    yml:395-396 in favor of player_clan_name).
  * clutch_team_id INTEGER (2=T, 3=CT) is ADDED as an output key — old gold
    computed it in clutch_starts but never projected it; v2 surfaces it as
    part of the grain and the uniqueness contract (card §1/§6).
  * The mart-side extra kill filters beyond int_kills_clean hygiene stay
    mart-side (card §8: tick NOT NULL, victim_steam_id NOT NULL,
    victim_team_id IN (2,3) — the state machine's driving stream only; the
    roster kill branches carry only their own team/steam filters).

Silver non-players: the roster keeps an id that silver flags
is_non_player = true on the map (int_map_non_players) only in a round where he
acts, by the fact_player_round rule (gold_pipeline/non_players.py). Clutch
starts and opponents_alive come from the kill stream alone, so the rule changes
neither the rows nor the 1vX count; it changes who the alive candidates and
the team default are.

Hard rules (card + G2): opponents_alive is a grouping attribute, never
summed; clutcher_player_resolved is carried as a column (the C9 leaderboard
resolved-identity gate is a catalog having_floor property, never a mart
filter); DD3 policy-neutral — unresolved rows are KEPT.

Dim access deviation (documented, same as fact_player_round): the card's
"dim_players / dim_team (platform_pg ATTACH, reused dims)" is implemented via the
gold_v2 platform_pg_dim_* mirror models — a direct ref to the legacy dim models
would pull them into the v2 driver's +tag:gold_v2 ancestor selection and
rebuild them into the FROZEN warehouse/gold/ prefix.

int_run_scope is NOT ref'd directly (same documented deviation as
fact_trade): int_kills_clean and the three mart-local scoped ints already
inner-join int_run_scope, and the final INNER JOIN to int_round_base enforces
the same key set — a ref would be a dead registered view.

Physical target: warehouse/gold_v2/fact_clutch on the explicit OVH bucket
(DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.buy_type import (
    own_buy_type_or_unknown_sql,
    own_side_id_sql,
    team_round_buy_type_join_sql,
    team_round_own_buy_type_cte,
)
from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.non_players import is_round_member_sql, non_player_round_acts_sql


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
        "FACT_CLUTCH_DELTA_PATH",
        gold_v2_delta_path("fact_clutch"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # Shared v2 ints.
        "round_base": dbt.ref("int_round_base"),
        "kills_clean": dbt.ref("int_kills_clean"),
        "identity": dbt.ref("int_player_round_identity"),
        # Silver non-players of the map: not in the clutch roster
        # of a round where they do not act (gold_pipeline/non_players.py).
        "map_non_players": dbt.ref("int_map_non_players"),
        # Team-round state: C3 buy type of the clutching team.
        "team_round_state": dbt.ref("int_team_round_state"),
        # Mart-local scoped ints (card §2 — the roster's economy/damage/flash
        # branches; silver scoped reads no shared int covers, every one
        # follows the int rules: window predicate in the first CTE +
        # int_run_scope round-key join).
        "damage_scoped": dbt.ref("int_clutch_damage_events_scoped"),
        "flash_scoped": dbt.ref("int_clutch_flash_events_scoped"),
        "economy_scoped": dbt.ref("int_clutch_economy_events_scoped"),
        # Reused dims via the v2 platform_pg mirrors (see module docstring).
        "dim_players": dbt.ref("platform_pg_dim_players"),
        "dim_team": dbt.ref("platform_pg_dim_team"),
    }
    sql = f"""
    WITH kills_int AS (
        SELECT * FROM _fc_kills_clean
    ),
    base_rounds AS (
        SELECT * FROM _fc_round_base
    ),
    identity AS (
        SELECT * FROM _fc_identity
    ),
    {team_round_own_buy_type_cte("team_round_buy_type", "_fc_team_round_state")},
    non_player_round_acts AS (
        -- Rounds in which a silver non-player (int_map_non_players) acts: the
        -- fact_player_round rule, one definition in gold_pipeline/non_players.py.
        {non_player_round_acts_sql(kills="_fc_kills_clean", damage="_fc_damage_scoped", map_non_players="_fc_map_non_players")}
    ),
    kills_clean AS (
        -- State-machine driving stream (card §8): mart-side extra filters on
        -- top of the int_kills_clean hygiene (which this ref already carries
        -- — is_suicide/is_team_kill/WORLD/r1-knife are NOT re-filtered here,
        -- gold_clutch_events.py:59-65 vs int_kills_clean.sql:123-129).
        SELECT
            ke.match_id,
            ke.map_partition,
            ke.round_num,
            ke.tick,
            ke.game_time,
            ke.round_time_from_freeze_end AS kill_round_time_from_freeze_end,
            ke.kill_event_key,
            ke.killer_steam_id,
            ke.victim_steam_id,
            ke.victim_team_id
        FROM kills_int AS ke
        WHERE ke.tick IS NOT NULL
            AND ke.victim_steam_id IS NOT NULL
            AND ke.victim_team_id IN (2, 3)
    ),
    round_player_roster AS (
        -- Named 7-branch roster UNION, rebuilt mart-side (card §8; absorbs
        -- gold_clutch_events_roster.sql:13-162 — 7 branches over 4 silver
        -- tables is authoritative, the plan's "6-source" note is stale).
        -- Kill branches read int_kills_clean and inherit its hygiene (G2.2);
        -- economy/damage/flash branches read the mart-local scoped ints.
        -- team_id IN (2,3) + steam-non-null filters and the MAX-per-
        -- (round, steam) aggregation are preserved verbatim.
        -- Silver non-players: an id flagged is_non_player = true
        -- on the map is in the roster only in a round where he acts (the
        -- fact_player_round rule), so he is neither an alive candidate nor
        -- the team default otherwise. Silver writes economy rows for a coach
        -- in every round, which made him a candidate of every clutch of his
        -- side.
        SELECT
            match_id,
            map_partition,
            round_num,
            player_steam_id,
            MAX(player_name) AS player_name,
            MAX(player_hltv_id) AS player_hltv_id,
            MAX(team_id) AS team_id,
            MAX(team) AS team,
            MAX(clan_name) AS clan_name
        FROM (
            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.killer_steam_id AS player_steam_id,
                ke.killer_name AS player_name,
                ke.killer_hltv_id AS player_hltv_id,
                ke.killer_team_id AS team_id,
                ke.killer_team AS team,
                ke.killer_clan_name AS clan_name
            FROM kills_int AS ke
            WHERE ke.killer_steam_id IS NOT NULL
                AND ke.killer_team_id IN (2, 3)

            UNION ALL

            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.victim_steam_id AS player_steam_id,
                ke.victim_name AS player_name,
                ke.victim_hltv_id AS player_hltv_id,
                ke.victim_team_id AS team_id,
                ke.victim_team AS team,
                ke.victim_clan_name AS clan_name
            FROM kills_int AS ke
            WHERE ke.victim_steam_id IS NOT NULL
                AND ke.victim_team_id IN (2, 3)

            UNION ALL

            SELECT
                ee.match_id, ee.map_partition, ee.round_num,
                ee.player_steam_id,
                ee.player_name,
                ee.player_hltv_id,
                ee.player_team_id AS team_id,
                ee.player_team AS team,
                ee.player_clan_name AS clan_name
            FROM _fc_economy_scoped AS ee
            WHERE ee.player_steam_id IS NOT NULL
                AND ee.player_team_id IN (2, 3)

            UNION ALL

            SELECT
                de.match_id, de.map_partition, de.round_num,
                de.attacker_steam_id AS player_steam_id,
                de.attacker_name AS player_name,
                de.attacker_hltv_id AS player_hltv_id,
                de.attacker_team_id AS team_id,
                de.attacker_team AS team,
                de.attacker_clan_name AS clan_name
            FROM _fc_damage_scoped AS de
            WHERE de.attacker_steam_id IS NOT NULL
                AND de.attacker_team_id IN (2, 3)

            UNION ALL

            SELECT
                de.match_id, de.map_partition, de.round_num,
                de.victim_steam_id AS player_steam_id,
                de.victim_name AS player_name,
                de.victim_hltv_id AS player_hltv_id,
                de.victim_team_id AS team_id,
                de.victim_team AS team,
                de.victim_clan_name AS clan_name
            FROM _fc_damage_scoped AS de
            WHERE de.victim_steam_id IS NOT NULL
                AND de.victim_team_id IN (2, 3)

            UNION ALL

            SELECT
                fe.match_id, fe.map_partition, fe.round_num,
                fe.flasher_steam_id AS player_steam_id,
                fe.flasher_name AS player_name,
                fe.flasher_hltv_id AS player_hltv_id,
                fe.flasher_team_id AS team_id,
                fe.flasher_team AS team,
                fe.flasher_clan_name AS clan_name
            FROM _fc_flash_scoped AS fe
            WHERE fe.flasher_steam_id IS NOT NULL
                AND fe.flasher_team_id IN (2, 3)

            UNION ALL

            SELECT
                fe.match_id, fe.map_partition, fe.round_num,
                fe.flashed_steam_id AS player_steam_id,
                fe.flashed_name AS player_name,
                fe.flashed_hltv_id AS player_hltv_id,
                fe.flashed_team_id AS team_id,
                fe.flashed_team AS team,
                fe.flashed_clan_name AS clan_name
            FROM _fc_flash_scoped AS fe
            WHERE fe.flashed_steam_id IS NOT NULL
                AND fe.flashed_team_id IN (2, 3)
        ) AS roster_rows
        WHERE {is_round_member_sql("roster_rows", acts="non_player_round_acts", map_non_players="_fc_map_non_players")}
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    ordered_kills AS (
        SELECT
            kc.*,
            ROW_NUMBER() OVER (
                PARTITION BY kc.match_id, kc.map_partition, kc.round_num
                ORDER BY
                    kc.tick,
                    kc.kill_event_key,
                    COALESCE(CAST(kc.killer_steam_id AS varchar), ''),
                    COALESCE(CAST(kc.victim_steam_id AS varchar), '')
            ) AS event_idx
        FROM kills_clean AS kc
    ),
    running_deaths AS (
        SELECT
            ok.*,
            SUM(CASE WHEN ok.victim_team_id = 2 THEN 1 ELSE 0 END) OVER (
                PARTITION BY ok.match_id, ok.map_partition, ok.round_num
                ORDER BY ok.event_idx
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS t_deaths,
            SUM(CASE WHEN ok.victim_team_id = 3 THEN 1 ELSE 0 END) OVER (
                PARTITION BY ok.match_id, ok.map_partition, ok.round_num
                ORDER BY ok.event_idx
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS ct_deaths
        FROM ordered_kills AS ok
    ),
    deaths_with_prev AS (
        SELECT
            rd.*,
            LAG(rd.t_deaths, 1, 0) OVER (
                PARTITION BY rd.match_id, rd.map_partition, rd.round_num
                ORDER BY rd.event_idx
            ) AS prev_t_deaths,
            LAG(rd.ct_deaths, 1, 0) OVER (
                PARTITION BY rd.match_id, rd.map_partition, rd.round_num
                ORDER BY rd.event_idx
            ) AS prev_ct_deaths
        FROM running_deaths AS rd
    ),
    clutch_starts AS (
        -- Clutch START = the kill event where a side's cumulative death count
        -- crosses to EXACTLY 4 (team_id 2=T, 3=CT; gold_clutch_events.py:108-140
        -- verbatim). Monotone counts ⇒ at most one crossing per side per round.
        SELECT
            d.match_id,
            d.map_partition,
            d.round_num,
            d.tick AS clutch_start_tick,
            d.game_time AS clutch_start_game_time,
            d.kill_round_time_from_freeze_end AS clutch_start_round_time_from_freeze_end,
            d.event_idx,
            2 AS clutch_team_id,
            'T' AS clutch_team_side,
            CAST(CASE WHEN (5 - d.ct_deaths) < 1 THEN 1 ELSE (5 - d.ct_deaths) END AS BIGINT) AS opp_alive_at_start
        FROM deaths_with_prev AS d
        WHERE d.t_deaths = 4
            AND d.prev_t_deaths < 4

        UNION ALL

        SELECT
            d.match_id,
            d.map_partition,
            d.round_num,
            d.tick AS clutch_start_tick,
            d.game_time AS clutch_start_game_time,
            d.kill_round_time_from_freeze_end AS clutch_start_round_time_from_freeze_end,
            d.event_idx,
            3 AS clutch_team_id,
            'CT' AS clutch_team_side,
            CAST(CASE WHEN (5 - d.t_deaths) < 1 THEN 1 ELSE (5 - d.t_deaths) END AS BIGINT) AS opp_alive_at_start
        FROM deaths_with_prev AS d
        WHERE d.ct_deaths = 4
            AND d.prev_ct_deaths < 4
    ),
    team_deaths_by_event AS (
        SELECT
            cs.match_id,
            cs.map_partition,
            cs.round_num,
            cs.clutch_team_id,
            cs.event_idx,
            ok.victim_steam_id AS player_steam_id
        FROM clutch_starts AS cs
        INNER JOIN ordered_kills AS ok
            ON cs.match_id = ok.match_id
            AND cs.map_partition = ok.map_partition
            AND cs.round_num = ok.round_num
            AND ok.victim_team_id = cs.clutch_team_id
            AND ok.event_idx <= cs.event_idx
        GROUP BY cs.match_id, cs.map_partition, cs.round_num, cs.clutch_team_id, cs.event_idx, ok.victim_steam_id
    ),
    alive_candidates AS (
        SELECT
            cs.match_id,
            cs.map_partition,
            cs.round_num,
            cs.clutch_team_id,
            cs.clutch_team_side,
            cs.clutch_start_tick,
            cs.clutch_start_game_time,
            cs.clutch_start_round_time_from_freeze_end,
            cs.event_idx,
            cs.opp_alive_at_start,
            rpr.player_steam_id,
            rpr.player_name,
            rpr.player_hltv_id,
            rpr.team_id AS player_team_id,
            rpr.team AS player_team,
            rpr.clan_name,
            ROW_NUMBER() OVER (
                PARTITION BY cs.match_id, cs.map_partition, cs.round_num, cs.clutch_team_id, cs.event_idx
                ORDER BY rpr.player_steam_id
            ) AS alive_candidate_rank,
            COUNT(*) OVER (
                PARTITION BY cs.match_id, cs.map_partition, cs.round_num, cs.clutch_team_id, cs.event_idx
            ) AS alive_candidate_count
        FROM clutch_starts AS cs
        INNER JOIN round_player_roster AS rpr
            ON cs.match_id = rpr.match_id
            AND cs.map_partition = rpr.map_partition
            AND cs.round_num = rpr.round_num
            AND rpr.team_id = cs.clutch_team_id
        WHERE NOT EXISTS (
            SELECT 1
            FROM team_deaths_by_event AS tde
            WHERE cs.match_id = tde.match_id
                AND cs.map_partition = tde.map_partition
                AND cs.round_num = tde.round_num
                AND cs.clutch_team_id = tde.clutch_team_id
                AND cs.event_idx = tde.event_idx
                AND rpr.player_steam_id = tde.player_steam_id
        )
    ),
    resolved_alive_candidate AS (
        SELECT
            match_id, map_partition, round_num, clutch_team_id, clutch_team_side,
            clutch_start_tick, clutch_start_game_time, clutch_start_round_time_from_freeze_end,
            event_idx, opp_alive_at_start, player_steam_id, player_name, player_hltv_id,
            player_team_id, player_team, clan_name, alive_candidate_count
        FROM alive_candidates
        WHERE alive_candidate_rank = 1
    ),
    team_default_candidates AS (
        SELECT
            rpr.match_id, rpr.map_partition, rpr.round_num, rpr.team_id, rpr.team,
            rpr.player_steam_id, rpr.player_name, rpr.player_hltv_id, rpr.clan_name,
            ROW_NUMBER() OVER (
                PARTITION BY rpr.match_id, rpr.map_partition, rpr.round_num, rpr.team_id
                ORDER BY rpr.player_steam_id
            ) AS team_default_rank
        FROM round_player_roster AS rpr
    ),
    team_defaults AS (
        SELECT match_id, map_partition, round_num, team_id, team,
               player_steam_id, player_name, player_hltv_id, clan_name
        FROM team_default_candidates
        WHERE team_default_rank = 1
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _fc_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id (join-on-id only,
        -- never name-matching). One row per id — the LEFT JOIN cannot multiply
        -- clutch rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _fc_dim_team
    ),
    clutch_events_resolved AS (
        SELECT
            cs.match_id, cs.map_partition, cs.round_num,
            cs.clutch_start_tick, cs.clutch_start_game_time,
            cs.clutch_start_round_time_from_freeze_end,
            cs.event_idx, cs.clutch_team_id, cs.clutch_team_side, cs.opp_alive_at_start,
            COALESCE(rac.player_steam_id, td.player_steam_id) AS player_steam_id,
            COALESCE(rac.player_name, td.player_name) AS player_name,
            COALESCE(rac.player_hltv_id, td.player_hltv_id) AS player_hltv_id,
            COALESCE(rac.player_team_id, td.team_id, cs.clutch_team_id) AS player_team_id,
            COALESCE(rac.player_team, td.team, cs.clutch_team_side) AS player_team,
            COALESCE(rac.clan_name, td.clan_name) AS clan_name,
            CASE WHEN COALESCE(rac.alive_candidate_count, 0) = 1 THEN 1 ELSE 0 END AS clutcher_player_resolved
        FROM clutch_starts AS cs
        LEFT JOIN resolved_alive_candidate AS rac
            ON cs.match_id = rac.match_id AND cs.map_partition = rac.map_partition
            AND cs.round_num = rac.round_num AND cs.clutch_team_id = rac.clutch_team_id
            AND cs.event_idx = rac.event_idx
        LEFT JOIN team_defaults AS td
            ON cs.match_id = td.match_id AND cs.map_partition = td.map_partition
            AND cs.round_num = td.round_num AND cs.clutch_team_id = td.team_id
    )

    SELECT
        -- Grain keys + partition/replace key. clutch_team_id is a v2-NEW
        -- output key (card §8 change (e)): old gold computed it in
        -- clutch_starts but never projected it.
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        CAST(br.match_datetime AS TIMESTAMP) AS match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        cer.player_steam_id,
        -- Identity block (DD3 policy-neutral; DD17 canonical-name dominance;
        -- player_name / player_clan_name are raw diagnostics only).
        cer.player_name,
        -- G2.3: the identity int is the first source; roster MAX is the
        -- fallback (old gold used the roster MAX only).
        COALESCE(pis.player_hltv_id, cer.player_hltv_id) AS player_hltv_id,
        COALESCE(dpr.canonical_nickname, pis.player_canonical_name, NULL) AS player_canonical_name,
        pis.player_identity_status,
        pis.player_team_hltv_id,
        COALESCE(dt.canonical_team_name, NULL) AS team_canonical_name,
        cer.player_team_id, cer.player_team AS player_side,
        cer.clutch_team_id,
        cer.clutch_team_side,
        -- C3 own_buy_type of the clutching team (axis B; never NULL).
        {own_buy_type_or_unknown_sql("obt.own_buy_type")} AS clutch_team_own_buy_type,
        cer.clan_name AS player_clan_name,
        -- Per-round opportunity sequence by start tick (card §1;
        -- gold_clutch_events.py:306-309 verbatim).
        ROW_NUMBER() OVER (
            PARTITION BY cer.match_id, cer.map_partition, cer.round_num
            ORDER BY cer.clutch_start_tick, cer.event_idx, cer.clutch_team_id
        ) AS clutch_stage_number,
        cer.clutch_start_tick, cer.clutch_start_game_time,
        cer.clutch_start_round_time_from_freeze_end,
        cer.opp_alive_at_start AS opponents_alive,
        CONCAT('1v', CAST(cer.opp_alive_at_start AS varchar)) AS clutch_state_label,
        CASE WHEN cer.clutch_team_id = 2 THEN 3 WHEN cer.clutch_team_id = 3 THEN 2 ELSE NULL END AS opponent_team_id,
        CASE WHEN cer.clutch_team_id = 2 THEN 'CT' WHEN cer.clutch_team_id = 3 THEN 'T' ELSE 'Unknown' END AS opponent_side,
        br.winner_team_id, br.round_end_reason_name,
        CASE
            WHEN br.winner_team_id = cer.clutch_team_id THEN 1
            WHEN br.winner_team_id IS NULL AND UPPER(COALESCE(br.winner_team, '')) = cer.clutch_team_side THEN 1
            ELSE 0
        END AS clutch_win,
        cer.clutcher_player_resolved
    FROM clutch_events_resolved AS cer
    INNER JOIN base_rounds AS br
        ON cer.match_id = br.match_id
        AND cer.map_partition = br.map_partition
        AND cer.round_num = br.round_num
    LEFT JOIN identity AS pis
        ON cer.match_id = pis.match_id
        AND cer.map_partition = pis.map_partition
        AND cer.round_num = pis.round_num
        AND cer.player_steam_id = pis.player_steam_id
    LEFT JOIN dim_players_ref AS dpr
        ON COALESCE(pis.player_hltv_id, cer.player_hltv_id) = dpr.hltv_player_id
    LEFT JOIN dim_team_ref AS dt
        ON pis.player_team_hltv_id = dt.hltv_team_id
    {team_round_buy_type_join_sql("team_round_buy_type", "obt", "cer", own_side_id_sql("cer.clutch_team_id"))}
    -- Old final filter kept (card §4; gold_clutch_events.py:342).
    WHERE cer.player_steam_id IS NOT NULL
    """

    with registered_refs(con, "_fc_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_clutch] Window {window_start}..{window_end}: "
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
            model_name="fact_clutch",
        )

    return arrow_table
