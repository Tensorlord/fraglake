"""fact_weapon_usage — gold_v2 player x round x weapon fact.

Spec card: gold/models/marts/gold_v2/specs/fact_weapon_usage.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_weapon_usage.yaml + policies.yaml (N6 weapon vocabulary).

Build recipe (plan v3 §5, pinned by gold/tests/test_gold_v2_build_chain.py):

    require_window_dates()
    -> dbt.ref() to v2 int intermediates / the mart-local scoped int / platform_pg
       dim mirrors ONLY (never silver directly — silver is read exclusively
       inside int_* SQL intermediates with gold_scope_predicate pushdown)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Grain (card §1): one row per (match_id, map_partition, round_num,
player_steam_id, weapon, weapon_class_name) — the DISTINCT key UNION of
fired-or-killed-with weapons: fired-only rows carry kills = 0, killed-only
rows carry shots_fired = 0; rows with both zero do not exist by construction
(DQ-enforced).

Absorbs (card §8): gold_weapon_usage.py (216 ln) whole — base_rounds +
rejected-maps anti-join -> int_round_base; weapon_fire_scoped ->
int_weapon_usage_weapon_fire_events_scoped (shooter-side projection,
`shooter_steam_id IS NOT NULL` retained, weapon normalization verbatim); the
kills_clean hygiene filter set (:73-93) -> int_kills_clean (inherited, NOT
re-applied — the int card's §4 hygiene list does not include
`killer_steam_id IS NOT NULL`, so that ONE filter is applied mart-side here:
a documented C4-style per-mart filter, not a silent divergence);
shots_by_weapon / kills_by_weapon rollups, player_weapon_activity DISTINCT
union, player_profile MAX union, player_identity ->
int_player_round_identity (the single scoped player_states read; this mart
does NOT scan player_states itself), dim joins.

Documented drops (card §4/§8, NOT silent):
  * kills_per_shot / headshot_rate DOUBLE columns are REMOVED (DD2 atoms-only;
    the catalog divides sum(kills)/NULLIF(sum(shots_fired),0) and
    sum(headshot_kills)/NULLIF(sum(kills),0) over identical populations (N2);
    the old zero-denominator special cases (shots=0 -> 0.0, kills=0 -> 0.0)
    are dropped with them — zero-denominator policy is a catalog decision).
  * the old duplicate twin column clan_name (`pp.clan_name AS clan_name`
    alongside player_clan_name, deprecated in the old yml) is DROPPED; only
    player_clan_name survives.

Sources-deviation (documented, same as fact_trade): card §2 lists
int_run_scope among the v2 refs, but this model does NOT ref it — it would be
a dead registered view. int_weapon_usage_weapon_fire_events_scoped and
int_kills_clean already inner-join int_run_scope, and the final INNER JOIN to
int_round_base enforces the same round key set.

Dim access deviation (documented, same as fact_player_round / fact_trade):
the card's "dim_players / dim_team (platform_pg ATTACH, reused dims)" is
implemented via the gold_v2 platform_pg_dim_* mirror models. A direct ref to the
legacy dim models would pull them into the v2 driver's +tag:gold_v2 ancestor
selection and rebuild them into the FROZEN warehouse/gold/ prefix. See
platform_pg_dim_players.py header.

Physical target: warehouse/gold_v2/fact_weapon_usage on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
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
        "FACT_WEAPON_USAGE_DELTA_PATH",
        gold_v2_delta_path("fact_weapon_usage"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # Shared v2 ints. int_kills_clean is already
        # hygiene-filtered AND scoped to non-rejected in-window rounds (inner
        # join to int_run_scope); int_round_base carries the match context.
        "round_base": dbt.ref("int_round_base"),
        "kills_clean": dbt.ref("int_kills_clean"),
        "identity": dbt.ref("int_player_round_identity"),
        # Team-round state: C3 buy type of the player's team.
        "team_round_state": dbt.ref("int_team_round_state"),
        # Mart-local scoped int (card §2 — silver.weapon_fire_events shooter
        # side; window predicate in its first CTE + int_run_scope round-key
        # join; weapon normalization verbatim).
        "weapon_fire_scoped": dbt.ref("int_weapon_usage_weapon_fire_events_scoped"),
        # Reused dims via the v2 platform_pg mirrors (see module docstring).
        "dim_players": dbt.ref("platform_pg_dim_players"),
        "dim_team": dbt.ref("platform_pg_dim_team"),
    }
    sql = f"""
    WITH base_rounds AS (
        SELECT * FROM _fwu_round_base
    ),
    weapon_fire_scoped AS (
        SELECT * FROM _fwu_weapon_fire_scoped
    ),
    shots_by_weapon AS (
        -- 1:1 against the grain key by GROUP BY collapse (card §3).
        SELECT
            shooter_steam_id AS player_steam_id,
            match_id, map_partition, round_num, weapon, weapon_class_name,
            CAST(COUNT(*) AS BIGINT) AS shots_fired
        FROM weapon_fire_scoped
        GROUP BY match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name
    ),
    kills_scoped AS (
        -- Killer side of the ALREADY hygiene-filtered int_kills_clean (card
        -- §8: is_suicide / is_team_kill / WORLD / round-1-KNIFE are the int's
        -- base hygiene set, inherited — NOT re-applied). The ONE mart-side
        -- filter is killer_steam_id IS NOT NULL (C4-style per-mart filter;
        -- the int card's §4 hygiene list does not include it). Weapon
        -- normalization VERBATIM (gold_weapon_usage.py:79-83), identical to
        -- the fire side so the union keys match.
        SELECT
            ke.match_id, ke.map_partition, ke.round_num,
            ke.killer_steam_id AS player_steam_id, ke.killer_name AS player_raw_name,
            ke.killer_team_id AS player_team_id, ke.killer_team AS player_team,
            ke.killer_clan_name AS clan_name, ke.killer_hltv_id AS player_hltv_id,
            UPPER(TRIM(COALESCE(ke.weapon, 'UNKNOWN'))) AS weapon,
            CASE
                WHEN LENGTH(TRIM(COALESCE(ke.weapon_class_name, ''))) = 0 THEN 'Unknown'
                ELSE CONCAT(UPPER(SUBSTR(TRIM(ke.weapon_class_name), 1, 1)), LOWER(SUBSTR(TRIM(ke.weapon_class_name), 2)))
            END AS weapon_class_name,
            COALESCE(ke.is_headshot, false) AS is_headshot
        FROM _fwu_kills_clean AS ke
        WHERE ke.killer_steam_id IS NOT NULL
    ),
    kills_by_weapon AS (
        -- 1:1 against the grain key by GROUP BY collapse (card §3).
        SELECT
            match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name,
            CAST(COUNT(*) AS BIGINT) AS kills,
            CAST(SUM(CASE WHEN is_headshot THEN 1 ELSE 0 END) AS BIGINT) AS headshot_kills
        FROM kills_scoped
        GROUP BY match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name
    ),
    player_weapon_activity AS (
        -- The grain row set (card §1): DISTINCT key UNION of fired-or-
        -- killed-with weapons (gold_weapon_usage.py:102-109 verbatim).
        SELECT DISTINCT match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name
        FROM (
            SELECT match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name FROM shots_by_weapon
            UNION ALL
            SELECT match_id, map_partition, round_num, player_steam_id, weapon, weapon_class_name FROM kills_by_weapon
        ) AS activity_rows
    ),
    player_profile AS (
        -- Event-role identity attributes, MAX per attribute per (round,
        -- player), over the fire/kill actor union (gold_weapon_usage.py:110-122
        -- verbatim). MAX over raw names is the one permitted raw-name pick
        -- (DD17; no bare max_by anywhere).
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            MAX(player_raw_name) AS player_raw_name, MAX(player_team_id) AS player_team_id,
            MAX(player_team) AS player_team, MAX(clan_name) AS clan_name,
            MAX(player_hltv_id) AS player_hltv_id
        FROM (
            SELECT
                match_id, map_partition, round_num,
                shooter_steam_id AS player_steam_id,
                shooter_name AS player_raw_name, shooter_team_id AS player_team_id,
                shooter_team AS player_team, shooter_clan_name AS clan_name,
                shooter_hltv_id AS player_hltv_id
            FROM weapon_fire_scoped
            UNION ALL
            SELECT
                match_id, map_partition, round_num, player_steam_id, player_raw_name,
                player_team_id, player_team, clan_name, player_hltv_id
            FROM kills_scoped
        ) AS profile_rows
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    identity AS (
        SELECT * FROM _fwu_identity
    ),
    {team_round_own_buy_type_cte("team_round_buy_type", "_fwu_team_round_state")},
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _fwu_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id (join-on-id only,
        -- never name-matching). One row per id — the LEFT JOIN cannot multiply
        -- weapon rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _fwu_dim_team
    )

    SELECT
        -- Grain keys + partition/replace key.
        br.match_id, br.map_partition, br.round_num,
        pwa.player_steam_id,
        pwa.weapon, pwa.weapon_class_name,
        br.match_key, br.match_date,
        br.match_datetime,
        -- Shared match-context block (int_round_base; _crosscutting.md).
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        -- Identity attributes (DD3 policy-neutral; DD17 canonical-name
        -- dominance — player_raw_name / player_clan_name are diagnostic-only).
        pp.player_raw_name,
        pp.player_team_id,
        pp.player_team AS player_side,
        pp.clan_name AS player_clan_name,
        pp.player_hltv_id,
        COALESCE(dpr.canonical_nickname, pi.player_canonical_name, NULL) AS player_canonical_name,
        pi.player_identity_status,
        pi.player_team_hltv_id,
        COALESCE(dt.canonical_team_name, NULL) AS team_canonical_name,
        -- C3 own_buy_type of the player's team (axis B; never NULL).
        {own_buy_type_or_unknown_sql("obt.own_buy_type")} AS own_buy_type,
        -- Measures (all BIGINT additive, COALESCE 0; card §4).
        COALESCE(sbw.shots_fired, 0) AS shots_fired,
        COALESCE(kbw.kills, 0) AS kills,
        COALESCE(kbw.headshot_kills, 0) AS headshot_kills
    FROM player_weapon_activity AS pwa
    INNER JOIN base_rounds AS br
        ON pwa.match_id = br.match_id AND pwa.map_partition = br.map_partition AND pwa.round_num = br.round_num
    LEFT JOIN player_profile AS pp
        ON pwa.match_id = pp.match_id AND pwa.map_partition = pp.map_partition
        AND pwa.round_num = pp.round_num AND pwa.player_steam_id = pp.player_steam_id
    LEFT JOIN shots_by_weapon AS sbw
        ON pwa.match_id = sbw.match_id AND pwa.map_partition = sbw.map_partition
        AND pwa.round_num = sbw.round_num AND pwa.player_steam_id = sbw.player_steam_id
        AND pwa.weapon = sbw.weapon AND pwa.weapon_class_name = sbw.weapon_class_name
    LEFT JOIN kills_by_weapon AS kbw
        ON pwa.match_id = kbw.match_id AND pwa.map_partition = kbw.map_partition
        AND pwa.round_num = kbw.round_num AND pwa.player_steam_id = kbw.player_steam_id
        AND pwa.weapon = kbw.weapon AND pwa.weapon_class_name = kbw.weapon_class_name
    LEFT JOIN identity AS pi
        ON pwa.match_id = pi.match_id AND pwa.map_partition = pi.map_partition
        AND pwa.round_num = pi.round_num AND pwa.player_steam_id = pi.player_steam_id
    LEFT JOIN dim_players_ref AS dpr
        ON pp.player_hltv_id = dpr.hltv_player_id
    LEFT JOIN dim_team_ref AS dt
        ON pi.player_team_hltv_id = dt.hltv_team_id
    {team_round_buy_type_join_sql("team_round_buy_type", "obt", "pwa", own_side_id_sql("pp.player_team_id"))}
    """

    with registered_refs(con, "_fwu_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_weapon_usage] Window {window_start}..{window_end}: "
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
            model_name="fact_weapon_usage",
        )

    return arrow_table
