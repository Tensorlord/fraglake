"""fact_trade — gold_v2 pair-grain trade mart.

Spec card: gold/models/marts/gold_v2/specs/fact_trade.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_trade.yaml + policies.yaml.

Build recipe (plan v3 §5, pinned by gold/tests/test_gold_v2_build_chain.py):

    require_window_dates()
    -> dbt.ref() to v2 int intermediates / platform_pg dim mirrors ONLY (never
       silver directly — silver is read exclusively inside int_* SQL
       intermediates with gold_scope_predicate pushdown)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Grain (DD11): one row per (death, avenging-kill) PAIR within the canonical 5s
window. The composite key (trade_event_key, death_event_key) is MANDATORY —
trade_event_key alone is NOT unique (one avenging kill can form N pairs;
kill -> ALL in-window deaths), while death_event_key IS unique post-dedup
(death -> earliest avenging kill, death_dedup_rank = 1). The trade-window semantics
("Trade Window 5s + Bridge") preserved verbatim from gold_trades.py.

Absorbs (card §8): gold_trades.py (251 ln) whole — rejected_maps + base_rounds
-> int_round_base; kills_clean -> int_kills_clean (base hygiene only, NO C4
weapon exclusion — preserved contrast with fact_opening_duel); the
trade_candidates self-join + window predicate (:65-105) verbatim; trade_pairs +
death_dedup_rank (:106-133) verbatim; the per-model player_identity CTE
(:134-153) -> int_player_round_identity (the single scoped player_states
read); side CASEs / bucket CASE / dim joins verbatim. The old yml's pre-dedup
~0.05% duplicate death_event_key carve-out is DROPPED-with-reason (G2.4): v2
rebuilds partitions wholesale from silver, so column-level unique on
death_event_key is restored.

Definitional reconciliation (documented in the card, NOT silent): the legacy
trade-window asymmetry (5s player-side got_traded vs 15s team-side
trade_kills) resolves to the canonical 5s — the declared catalog constant
policies.yaml trade_window_seconds (DD11/C4); the 15s variant has no v2 home.

MNAR caveat (card §4/§6/§7, binds the whole pairing population): kills with
NULL round_time_from_freeze_end are excluded from pairing ENTIRELY (both
NOT-NULL join clauses), and the missingness is NOT random — it is concentrated
in early event coverage, so the trade population is biased away from
early-coverage rounds. Monitor-only DQ (schema_int_intermediates.yml
mnar_null_rate_monitor_windowed on int_kills_clean), never a hard fail;
catalog caveats restate it (gold/catalog/fact_trade.yaml).

Sources-deviation (documented per task-spec adjudication rule): card §2 lists
int_run_scope among the v2 refs, but this model does NOT ref it — it would be
a dead registered view. int_kills_clean already inner-joins int_run_scope
(int_kills_clean.sql:116-119) and the final INNER JOIN to int_round_base
enforces the same round key set, so no pair can reference a round outside the
scope either ref would impose.

Dim access deviation (documented, same as fact_player_round): the card's
"dim_players / dim_team (platform_pg ATTACH, reused dims)" is implemented via the
gold_v2 platform_pg_dim_* mirror models. A direct ref to the legacy dim models
would pull them into the v2 driver's +tag:gold_v2 ancestor selection and
rebuild them into the FROZEN warehouse/gold/ prefix. See
platform_pg_dim_players.py header.

Physical target: warehouse/gold_v2/fact_trade on the explicit OVH bucket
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

# DD11/C4 canonical trade window (catalog constant policies.yaml
# trade_window_seconds): a (death, avenging-kill) pair counts as a trade when
# the avenging kill lands within this many seconds of round time from freeze
# end; revenge beyond it is not a trade. Named constant per the config-driven
# rule — never a bare literal.
TRADE_WINDOW_SECONDS = 5.0

# C4 trade_speed_bucket bounds (catalog constant policies.yaml
# trade_speed_bucket_bounds_seconds): the bucket rule is FIXED at build, not a
# consumer parameter (gold_trades.py:118-122 verbatim):
#   time_to_trade_seconds <= instant_max -> 'instant'
#   time_to_trade_seconds <= fast_max    -> 'fast'
#   else                                 -> 'late'
TRADE_SPEED_INSTANT_MAX_SECONDS = 1.5
TRADE_SPEED_FAST_MAX_SECONDS = 3.0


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
        "FACT_TRADE_DELTA_PATH",
        gold_v2_delta_path("fact_trade"),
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
        # Team-round state: C3 buy type of the trade killer's and the original
        # killer's team (fact_team_round is not ref'd, see
        # gold_pipeline/buy_type.py).
        "team_round_state": dbt.ref("int_team_round_state"),
        # Reused dims via the v2 platform_pg mirrors (see module docstring).
        "dim_players": dbt.ref("platform_pg_dim_players"),
        "dim_team": dbt.ref("platform_pg_dim_team"),
    }
    sql = f"""
    WITH base_rounds AS (
        SELECT * FROM _ft_round_base
    ),
    kills_clean AS (
        SELECT * FROM _ft_kills_clean
    ),
    trade_candidates AS (
        -- Pair self-join (gold_trades.py:65-105 verbatim predicate; DD11):
        -- k2 = avenging kill, k1 = traded death, same round, the avenged
        -- player is the original killer, same-team avenger, k2 strictly after
        -- k1, both freeze-relative times non-NULL (the MNAR exclusion —
        -- missingness concentrated in early coverage, see module docstring),
        -- lag inside the canonical 5s window. kill -> ALL in-window deaths.
        SELECT
            k2.match_id, k2.map_partition, k2.round_num,
            CONCAT('trade:', k2.kill_event_key) AS trade_event_key,
            CONCAT('death:', k1.kill_event_key) AS death_event_key,
            k1.tick AS death_tick,
            k1.round_time_from_freeze_end AS death_round_time_from_freeze_end,
            k1.victim_steam_id AS traded_player_steam_id,
            k1.victim_name AS traded_player_name,
            k1.victim_team_id AS traded_player_team_id,
            k1.victim_team AS traded_player_side_raw,
            k1.victim_clan_name AS traded_player_clan_name,
            k1.victim_hltv_id AS traded_player_hltv_id,
            k1.killer_steam_id AS original_killer_steam_id,
            k1.killer_name AS original_killer_name,
            k1.killer_team_id AS original_killer_team_id,
            k1.killer_team AS original_killer_side_raw,
            k1.killer_clan_name AS original_killer_clan_name,
            k1.killer_hltv_id AS original_killer_hltv_id,
            k2.tick AS trade_kill_tick,
            k2.round_time_from_freeze_end AS trade_kill_round_time_from_freeze_end,
            k2.killer_steam_id AS trade_killer_steam_id,
            k2.killer_name AS trade_killer_name,
            k2.killer_team_id AS trade_killer_team_id,
            k2.killer_team AS trade_killer_side_raw,
            k2.killer_clan_name AS trade_killer_clan_name,
            k2.killer_hltv_id AS trade_killer_hltv_id,
            k2.weapon AS trade_weapon,
            k2.is_headshot AS trade_is_headshot,
            k2.round_time_from_freeze_end - k1.round_time_from_freeze_end AS time_to_trade_seconds
        FROM kills_clean AS k2
        INNER JOIN kills_clean AS k1
            ON k2.match_id = k1.match_id AND k2.map_partition = k1.map_partition AND k2.round_num = k1.round_num
            AND k1.killer_steam_id = k2.victim_steam_id
            AND k1.victim_team = k2.killer_team
            AND k2.tick > k1.tick
            AND k1.round_time_from_freeze_end IS NOT NULL
            AND k2.round_time_from_freeze_end IS NOT NULL
            AND (k2.round_time_from_freeze_end - k1.round_time_from_freeze_end) >= 0.0
            AND (k2.round_time_from_freeze_end - k1.round_time_from_freeze_end) <= {TRADE_WINDOW_SECONDS}
    ),
    trade_pairs AS (
        SELECT
            match_id, map_partition, round_num, trade_event_key, death_event_key,
            death_tick, death_round_time_from_freeze_end,
            traded_player_steam_id, traded_player_name, traded_player_team_id,
            traded_player_side_raw, traded_player_clan_name, traded_player_hltv_id,
            original_killer_steam_id, original_killer_name, original_killer_team_id,
            original_killer_side_raw, original_killer_clan_name, original_killer_hltv_id,
            trade_kill_tick, trade_kill_round_time_from_freeze_end,
            trade_killer_steam_id, trade_killer_name, trade_killer_team_id,
            trade_killer_side_raw, trade_killer_clan_name, trade_killer_hltv_id,
            trade_weapon, trade_is_headshot, time_to_trade_seconds,
            -- C4: bucket rule FIXED at build (gold_trades.py:118-122 verbatim;
            -- bounds are the catalog constant trade_speed_bucket_bounds_seconds).
            CASE
                WHEN time_to_trade_seconds <= {TRADE_SPEED_INSTANT_MAX_SECONDS} THEN 'instant'
                WHEN time_to_trade_seconds <= {TRADE_SPEED_FAST_MAX_SECONDS} THEN 'fast'
                ELSE 'late'
            END AS trade_speed_bucket,
            -- death_dedup_rank: keeps one trade-kill per death (dedupes ~0.05%
            -- duplicate silver kill_event rows). Does NOT enforce
            -- trade_event_key uniqueness — a single trade kill can avenge
            -- multiple teammate deaths (intentional 1:N fan-out).
            -- Grain: (trade_event_key, death_event_key) pair, NOT
            -- trade_event_key alone. See the trade-window change ("Trade Window 5s + Bridge").
            -- Partitioning BY death_event_key also makes the G2.4 column-level
            -- unique on death_event_key structural: even if two distinct
            -- deaths ever collided on one kill_event_key, only rank 1 survives.
            ROW_NUMBER() OVER (
                PARTITION BY match_id, map_partition, round_num, death_event_key
                ORDER BY trade_kill_tick ASC, trade_event_key ASC
            ) AS death_dedup_rank
        FROM trade_candidates
    ),
    identity AS (
        -- int_player_round_identity: THE single scoped player_states identity
        -- read, one row per (round, player). REPLACES the old
        -- per-model player_identity CTE (gold_trades.py:134-153).
        SELECT * FROM _ft_identity
    ),
    {team_round_own_buy_type_cte("team_round_buy_type", "_ft_team_round_state")},
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _ft_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id (join-on-id only,
        -- never name-matching). One row per id — the LEFT JOINs below cannot
        -- multiply trade-pair rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _ft_dim_team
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
        tp.trade_event_key, tp.death_event_key,
        tp.death_tick, tp.death_round_time_from_freeze_end,
        -- Traded player block (the teammate who died). Side CASE normalization
        -- gold_trades.py:175-179 verbatim; DD17 canonical-name chain:
        -- dim_players.canonical_nickname first, then silver-resolved canonical.
        tp.traded_player_steam_id, tp.traded_player_name, tp.traded_player_team_id,
        CASE
            WHEN UPPER(COALESCE(tp.traded_player_side_raw, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(tp.traded_player_side_raw, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS traded_player_side,
        tp.traded_player_clan_name,
        tp.traded_player_hltv_id,
        COALESCE(dpr_tp.canonical_nickname, pi_tp.player_canonical_name, NULL) AS traded_player_canonical_name,
        pi_tp.player_identity_status AS traded_player_identity_status,
        pi_tp.player_team_hltv_id AS traded_player_team_hltv_id,
        COALESCE(dt_tp.canonical_team_name, NULL) AS traded_player_team_canonical_name,
        -- Original killer block (the player who got traded).
        tp.original_killer_steam_id, tp.original_killer_name, tp.original_killer_team_id,
        CASE
            WHEN UPPER(COALESCE(tp.original_killer_side_raw, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(tp.original_killer_side_raw, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS original_killer_side,
        tp.original_killer_clan_name,
        tp.original_killer_hltv_id,
        COALESCE(dpr_ok.canonical_nickname, pi_ok.player_canonical_name, NULL) AS original_killer_canonical_name,
        pi_ok.player_identity_status AS original_killer_identity_status,
        pi_ok.player_team_hltv_id AS original_killer_team_hltv_id,
        COALESCE(dt_ok.canonical_team_name, NULL) AS original_killer_team_canonical_name,
        -- Trade-kill-side attributes + trade killer block (the avenger).
        tp.trade_kill_tick, tp.trade_kill_round_time_from_freeze_end,
        tp.trade_killer_steam_id, tp.trade_killer_name, tp.trade_killer_team_id,
        CASE
            WHEN UPPER(COALESCE(tp.trade_killer_side_raw, '')) IN ('CT', 'COUNTERTERRORIST', 'COUNTER-TERRORIST') THEN 'CT'
            WHEN UPPER(COALESCE(tp.trade_killer_side_raw, '')) IN ('T', 'TERRORIST', 'TERRORISTS') THEN 'T'
            ELSE 'UNKNOWN'
        END AS trade_killer_side,
        tp.trade_killer_clan_name,
        tp.trade_killer_hltv_id,
        COALESCE(dpr_tk.canonical_nickname, pi_tk.player_canonical_name, NULL) AS trade_killer_canonical_name,
        pi_tk.player_identity_status AS trade_killer_identity_status,
        pi_tk.player_team_hltv_id AS trade_killer_team_hltv_id,
        COALESCE(dt_tk.canonical_team_name, NULL) AS trade_killer_team_canonical_name,
        tp.trade_weapon, tp.trade_is_headshot,
        -- Trade-lag measures: per-pair non-additive atom (DD2; sum+count are
        -- catalog-computed) + the FIXED build-time bucket (C4).
        tp.time_to_trade_seconds, tp.trade_speed_bucket,
        -- C3 own_buy_type of the team of each role (axis B; never
        -- NULL), named by role. The traded player shares the trade killer's team.
        {own_buy_type_or_unknown_sql("obt_tk.own_buy_type")} AS trade_killer_own_buy_type,
        {own_buy_type_or_unknown_sql("obt_ok.own_buy_type")} AS original_killer_own_buy_type
    FROM base_rounds AS br
    INNER JOIN trade_pairs AS tp
        ON br.match_id = tp.match_id AND br.map_partition = tp.map_partition AND br.round_num = tp.round_num
    LEFT JOIN dim_players_ref AS dpr_tp
        ON tp.traded_player_hltv_id = dpr_tp.hltv_player_id
    LEFT JOIN dim_players_ref AS dpr_ok
        ON tp.original_killer_hltv_id = dpr_ok.hltv_player_id
    LEFT JOIN dim_players_ref AS dpr_tk
        ON tp.trade_killer_hltv_id = dpr_tk.hltv_player_id
    LEFT JOIN identity AS pi_tp
        ON tp.match_id = pi_tp.match_id AND tp.map_partition = pi_tp.map_partition
        AND tp.round_num = pi_tp.round_num AND tp.traded_player_steam_id = pi_tp.player_steam_id
    LEFT JOIN identity AS pi_ok
        ON tp.match_id = pi_ok.match_id AND tp.map_partition = pi_ok.map_partition
        AND tp.round_num = pi_ok.round_num AND tp.original_killer_steam_id = pi_ok.player_steam_id
    LEFT JOIN identity AS pi_tk
        ON tp.match_id = pi_tk.match_id AND tp.map_partition = pi_tk.map_partition
        AND tp.round_num = pi_tk.round_num AND tp.trade_killer_steam_id = pi_tk.player_steam_id
    LEFT JOIN dim_team_ref AS dt_tp
        ON pi_tp.player_team_hltv_id = dt_tp.hltv_team_id
    LEFT JOIN dim_team_ref AS dt_ok
        ON pi_ok.player_team_hltv_id = dt_ok.hltv_team_id
    LEFT JOIN dim_team_ref AS dt_tk
        ON pi_tk.player_team_hltv_id = dt_tk.hltv_team_id
    {team_round_buy_type_join_sql("team_round_buy_type", "obt_tk", "tp", own_side_id_sql("tp.trade_killer_team_id"))}
    {team_round_buy_type_join_sql("team_round_buy_type", "obt_ok", "tp", own_side_id_sql("tp.original_killer_team_id"))}
    -- death -> earliest avenging kill (gold_trades.py:237 verbatim): collapses
    -- the death side to one row per death_event_key; the trade-kill side stays
    -- 1:N by design.
    WHERE tp.death_dedup_rank = 1
    """

    with registered_refs(con, "_ft_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_trade] Window {window_start}..{window_end}: "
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
            model_name="fact_trade",
        )

    return arrow_table
