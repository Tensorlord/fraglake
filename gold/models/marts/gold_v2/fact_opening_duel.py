"""fact_opening_duel — gold_v2 round-grain opening-duel mart.

Spec card: gold/models/marts/gold_v2/specs/fact_opening_duel.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_opening_duel.yaml + policies.yaml.

Build recipe (plan v3 §5, pinned by gold/tests/test_gold_v2_build_chain.py):

    require_window_dates()
    -> dbt.ref() to v2 int intermediates / platform_pg dim mirrors ONLY (never
       silver directly — silver is read exclusively inside int_* SQL
       intermediates with gold_scope_predicate pushdown)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Grain (card §1): one row per (match_id, map_partition, round_num) = the first
valid kill of the round; kill_event_key is unique. Rounds with no qualifying
kill emit NO row (structural, not an error). match_date is the
partition/replace key.

Absorbs (card §8): gold_opening_duels.py (191 ln) whole — rejected_maps +
base_rounds -> int_round_base (rejected-maps anti-join inherited); kills_clean
-> int_kills_clean base hygiene MINUS the C4 weapon exclusion, which stays
mart-side here per plan §4 "per-mart exclusions stay in marts"; the
opening_kills ROW_NUMBER tie-break (:69-79) preserved verbatim; side CASEs
(:125-129, :140-144) preserved verbatim; last_place NULLIF/TRIM normalization
(:55, :58) preserved as a PROJECTION ONLY; the per-model player_identity CTE
(:80-99) -> int_player_round_identity (the single scoped player_states read);
dim_players/dim_team joins (:100-109, :162-175) preserved as 1:1 LEFT joins
on ids.

CHANGE vs old gold (documented in the card §8, NOT silent): the final row
filter `WHERE ok.killer_last_place_name IS NOT NULL AND
ok.victim_last_place_name IS NOT NULL` (gold_opening_duels.py:176-177) is
REMOVED — DD3 policy-neutral: rows with blank callouts are real opening duels;
callout gating is a catalog filter scope, not a population rule. Consequence:
v2 population ⊇ old population; the delta is quantified at the first build
under the M4.3 population-delta protocol. The old yml not_null tests on the
two last_place columns are correspondingly dropped (card §6).

Paired perspectives (C2): killer and victim blocks are paired columns; the
no-guard variant is canonical (NO damage-purity guard — opening attempt counts
regardless of how many others hit the victim/attacker). Canonical rate
kills/attempts (sum-divide family, C1-style) is a CATALOG measure over this
fact's columns (card §7) — this event fact stores NO additive measures (DD2).

Sources-deviation (documented per task-spec adjudication rule, same as
fact_trade): card §2 lists int_run_scope among the v2 refs, but this model
does NOT ref it — it would be a dead registered view. int_kills_clean already
inner-joins int_run_scope (int_kills_clean.sql:116-119) and the final INNER
JOIN to int_round_base enforces the same round key set, so no opening row can
reference a round outside the scope either ref would impose.

Dim access deviation (documented, same as fact_player_round / fact_trade):
the card's "dim_players / dim_team (platform_pg ATTACH, reused dims)" is
implemented via the gold_v2 platform_pg_dim_* mirror models. A direct ref to the
legacy dim models would pull them into the v2 driver's +tag:gold_v2 ancestor
selection and rebuild them into the FROZEN warehouse/gold/ prefix. See
platform_pg_dim_players.py header.

Physical target: warehouse/gold_v2/fact_opening_duel on the explicit OVH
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

# Per-mart weapon exclusion (card §3, plan §4 "per-mart exclusions stay in
# marts"): C4 bomb detonations are not opening duels. int_kills_clean carries
# the base hygiene only (suicide / team-kill / WORLD / round-1 knife); this
# exclusion is mart-local by design. Named constant per the config-driven
# rule — never a bare literal buried in the SQL.
EXCLUDED_OPENING_WEAPON = "C4"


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
        "FACT_OPENING_DUEL_DELTA_PATH",
        gold_v2_delta_path("fact_opening_duel"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # Shared v2 ints. int_kills_clean is already
        # hygiene-filtered AND scoped to non-rejected in-window rounds (inner
        # join to int_run_scope); int_round_base carries the match context;
        # int_player_round_identity is THE single scoped player_states
        # identity read (one row per round, player).
        "round_base": dbt.ref("int_round_base"),
        "kills_clean": dbt.ref("int_kills_clean"),
        "identity": dbt.ref("int_player_round_identity"),
        # Team-round state: C3 buy type of each duelist's team.
        "team_round_state": dbt.ref("int_team_round_state"),
        # Reused dims via the v2 platform_pg mirrors (see module docstring).
        "dim_players": dbt.ref("platform_pg_dim_players"),
        "dim_team": dbt.ref("platform_pg_dim_team"),
    }
    sql = f"""
    WITH base_rounds AS (
        SELECT * FROM _fod_round_base
    ),
    kills_clean AS (
        SELECT * FROM _fod_kills_clean
    ),
    opening_scoped AS (
        -- Mart-local exclusion (card §3): C4 detonations excluded HERE, not in
        -- int_kills_clean (per-mart exclusion, plan §4). last_place
        -- NULLIF/TRIM normalization (gold_opening_duels.py:55, :58) is a
        -- PROJECTION ONLY — no row drop (DD3; the old blank-callout filter is
        -- removed, card §8).
        SELECT
            kills.match_id, kills.map_partition, kills.round_num, kills.tick,
            kills.game_time,
            kills.round_time_from_freeze_end AS kill_round_time_from_freeze_end,
            kills.kill_event_key,
            kills.killer_steam_id, kills.killer_name, kills.killer_team_id,
            kills.killer_team, kills.killer_clan_name, kills.killer_hltv_id,
            NULLIF(TRIM(kills.killer_last_place_name), '') AS killer_last_place_name,
            kills.victim_steam_id, kills.victim_name, kills.victim_team_id,
            kills.victim_team, kills.victim_clan_name, kills.victim_hltv_id,
            NULLIF(TRIM(kills.victim_last_place_name), '') AS victim_last_place_name,
            kills.weapon, kills.weapon_class, kills.weapon_class_id,
            kills.is_headshot, kills.is_wallbang, kills.is_knife_kill
        FROM kills_clean AS kills
        WHERE UPPER(COALESCE(kills.weapon, '')) <> '{EXCLUDED_OPENING_WEAPON}'
    ),
    opening_kills AS (
        -- Deterministic opening selection (gold_opening_duels.py:69-79
        -- verbatim): first valid kill of the round by tick; tie-break
        -- kill_event_key then steam ids. <= 1 row per round by construction.
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, round_num
                ORDER BY tick ASC, kill_event_key,
                    COALESCE(CAST(killer_steam_id AS varchar), ''),
                    COALESCE(CAST(victim_steam_id AS varchar), '')
            ) AS rn
        FROM opening_scoped
    ),
    identity AS (
        -- int_player_round_identity: THE single scoped player_states identity
        -- read, one row per (round, player). REPLACES the old
        -- per-model player_identity CTE (gold_opening_duels.py:80-99).
        SELECT * FROM _fod_identity
    ),
    {team_round_own_buy_type_cte("team_round_buy_type", "_fod_team_round_state")},
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _fod_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id (join-on-id only,
        -- never name-matching). One row per id — the LEFT JOINs below cannot
        -- multiply opening-duel rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _fod_dim_team
    )

    SELECT
        -- Grain keys + match context (int_round_base; _crosscutting.md shared
        -- 11-col block; match_datetime is plain TIMESTAMP at the int level,
        -- the writer casts NTZ -> UTC on disk).
        br.match_id, br.map_partition, br.round_num,
        br.match_key, br.match_date,
        br.match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        ok.kill_event_key,
        -- Event timing (non-additive event attributes; NULL when the silver
        -- kill row lacked them — kept per DD3).
        ok.tick AS opening_kill_tick,
        ok.game_time AS opening_kill_game_time,
        ok.kill_round_time_from_freeze_end AS opening_kill_round_time_from_freeze_end,
        -- Opening killer block (paired perspective, C2). Side CASE
        -- normalization gold_opening_duels.py:125-129 verbatim; DD17
        -- canonical-name chain: dim_players.canonical_nickname first, then
        -- silver-resolved canonical; raw name/clan are diagnostic-only.
        ok.killer_steam_id AS opening_killer_steam_id,
        ok.killer_name AS opening_killer_name,
        ok.killer_team_id AS opening_killer_team_id,
        CASE
            WHEN UPPER(COALESCE(ok.killer_team, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(ok.killer_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS opening_killer_side,
        ok.killer_clan_name AS opening_killer_clan_name,
        ok.killer_hltv_id AS opening_killer_hltv_id,
        COALESCE(dpr_k.canonical_nickname, pi_k.player_canonical_name, NULL) AS opening_killer_canonical_name,
        pi_k.player_identity_status AS opening_killer_identity_status,
        pi_k.player_team_hltv_id AS opening_killer_team_hltv_id,
        COALESCE(dt_k.canonical_team_name, NULL) AS opening_killer_team_canonical_name,
        ok.killer_last_place_name AS opening_killer_last_place_name,
        -- Opening victim block (identical 11-column paired shape, C2).
        ok.victim_steam_id AS opening_victim_steam_id,
        ok.victim_name AS opening_victim_name,
        ok.victim_team_id AS opening_victim_team_id,
        CASE
            WHEN UPPER(COALESCE(ok.victim_team, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(ok.victim_team, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS opening_victim_side,
        ok.victim_clan_name AS opening_victim_clan_name,
        ok.victim_hltv_id AS opening_victim_hltv_id,
        COALESCE(dpr_v.canonical_nickname, pi_v.player_canonical_name, NULL) AS opening_victim_canonical_name,
        pi_v.player_identity_status AS opening_victim_identity_status,
        pi_v.player_team_hltv_id AS opening_victim_team_hltv_id,
        COALESCE(dt_v.canonical_team_name, NULL) AS opening_victim_team_canonical_name,
        ok.victim_last_place_name AS opening_victim_last_place_name,
        -- C3 own_buy_type of each duelist's own team (axis B; never
        -- NULL), named by role.
        {own_buy_type_or_unknown_sql("obt_k.own_buy_type")} AS opening_killer_own_buy_type,
        {own_buy_type_or_unknown_sql("obt_v.own_buy_type")} AS opening_victim_own_buy_type,
        -- Weapon block (non-additive event attributes).
        ok.weapon AS opening_weapon,
        ok.weapon_class AS opening_weapon_class,
        ok.weapon_class_id AS opening_weapon_class_id,
        ok.is_headshot AS opening_is_headshot,
        ok.is_wallbang AS opening_is_wallbang,
        ok.is_knife_kill AS opening_is_knife_kill
    FROM base_rounds AS br
    INNER JOIN opening_kills AS ok
        ON br.match_id = ok.match_id AND br.map_partition = ok.map_partition
        AND br.round_num = ok.round_num AND ok.rn = 1
    LEFT JOIN dim_players_ref AS dpr_k
        ON ok.killer_hltv_id = dpr_k.hltv_player_id
    LEFT JOIN dim_players_ref AS dpr_v
        ON ok.victim_hltv_id = dpr_v.hltv_player_id
    LEFT JOIN identity AS pi_k
        ON br.match_id = pi_k.match_id AND br.map_partition = pi_k.map_partition
        AND br.round_num = pi_k.round_num AND ok.killer_steam_id = pi_k.player_steam_id
    LEFT JOIN identity AS pi_v
        ON br.match_id = pi_v.match_id AND br.map_partition = pi_v.map_partition
        AND br.round_num = pi_v.round_num AND ok.victim_steam_id = pi_v.player_steam_id
    LEFT JOIN dim_team_ref AS dt_k
        ON pi_k.player_team_hltv_id = dt_k.hltv_team_id
    LEFT JOIN dim_team_ref AS dt_v
        ON pi_v.player_team_hltv_id = dt_v.hltv_team_id
    {team_round_buy_type_join_sql("team_round_buy_type", "obt_k", "ok", own_side_id_sql("ok.killer_team_id"))}
    {team_round_buy_type_join_sql("team_round_buy_type", "obt_v", "ok", own_side_id_sql("ok.victim_team_id"))}
    -- NO last_place row filter (card §8 — removed per DD3; documented change
    -- vs gold_opening_duels.py:176-177, population delta quantified at first
    -- build under the M4.3 protocol).
    """

    with registered_refs(con, "_fod_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_opening_duel] Window {window_start}..{window_end}: "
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
            model_name="fact_opening_duel",
        )

    return arrow_table
