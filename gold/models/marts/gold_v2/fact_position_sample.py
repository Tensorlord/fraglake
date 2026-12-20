"""fact_position_sample — gold_v2 position-sample fact.

Spec card: gold/models/marts/gold_v2/specs/fact_position_sample.md
(authoritative); shared invariants: specs/_crosscutting.md; semantics:
gold/catalog/fact_position_sample.yaml + policies.yaml (constants
position_sample_offsets_seconds / position_sample_band_seconds;
identity_policy keep_all — this fact is
identity-FREE by design, card §5).

Grain (card §1): one row per player x round x sample offset —
(match_id, map_partition, round_num, player_steam_id,
sample_offset_seconds) with sample_offset_seconds in {10, 25, 40} (three
fixed post-freeze samples per player per round). match_date is the
partition/replace key. Rows exist only where a nonblank-place player_state
lands inside the +/-2s band around the target offset — SPARSE by design,
not zero-filled.

Build recipe (plan v3 §5, pinned by gold/tests/test_gold_v2_build_chain.py):

    require_window_dates()
    -> dbt.ref() to v2 int intermediates ONLY (int_round_base round spine +
       the mart-local int_position_sample_player_states_scoped banded
       player_states read — never silver directly, DD16)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read
                                       path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs (card §8): gold_player_position_samples.py (135 ln) WHOLE — the
logic moves nearly verbatim: the offsets x rounds CROSS JOIN (1:3 bounded
expansion), the +/-2s band pre-filter (now inside the mart-local int), the
M:N candidate join collapsed by arg_min(col, sample_selection_order) per
grain key (future-first selection rank: nearest at-or-after tick preferred,
previous tick only as fallback inside the bounded window; rank ties go to
the lower tick, so the pick is deterministic, and only freeze_end-sourced clock
values are candidates), and the final
nonblank-place filter. The old model's explicit rejected_maps NOT EXISTS
block is inherited from int_round_base (anti-join absorbed there).
Dropped-with-reason: nothing — the old model is already atoms-only and
identity-free. Not carried: all other tick-level player_states columns
(position x/y/z, health, inventory, ... — no v2 consumer, int card §9).

Players only (card §2): the mart-local int keeps the ticks of ids
that are not silver non-players of the map (int_map_non_players) and that are
alive with a weapon in hand at a live sample somewhere on the map (the
fact_player_round roster rule, applied on every map, including maps without
player_event_states rows where silver has no flag). No identity column is
read here.

No structural floor (card §6): the former floor 2026-02-17
(ROUND_TIME_BOUNDARY) described a silver defect — the parser never set
player_states.round_time_from_freeze_end — not missing data. Silver now fills
it from bronze team_states of the same tick (NULL where no agreed snapshot
exists), so any date can yield rows. DQ asserts no volume.

Physical target: warehouse/gold_v2/fact_position_sample on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates

# Catalog-owned sampling constants (policies.yaml
# position_sample_offsets_seconds / position_sample_band_seconds), mirrored
# verbatim at build per the config-driven rule — the same values are mirrored
# in int_position_sample_player_states_scoped.sql's band pre-filter (SQL ints
# cannot import the catalog).
SAMPLE_OFFSETS_SECONDS = (10, 25, 40)
SAMPLE_BAND_SECONDS = 2.0
# Selection-rank fallback offset (old gold_player_position_samples.py:86-90
# verbatim): any previous-window tick ranks strictly after every at-or-after
# tick, so the future-first preference holds inside the bounded band.
PREVIOUS_TICK_RANK_OFFSET = 1000000.0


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
        "FACT_POSITION_SAMPLE_DELTA_PATH",
        gold_v2_delta_path("fact_position_sample"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # Shared v2 int: round spine + match_date; the
        # dq_rejected_maps anti-join is inherited from it (card §2/§8).
        "round_base": dbt.ref("int_round_base"),
        # Mart-local scoped int (card §2): banded tick-level player_states,
        # the ONLY sanctioned second read of that silver table, restricted to
        # players.
        "player_states_banded": dbt.ref("int_position_sample_player_states_scoped"),
    }
    offsets_values = ", ".join(f"({offset})" for offset in SAMPLE_OFFSETS_SECONDS)
    sql = f"""
    WITH base_rounds AS (
        SELECT match_id, map_partition, round_num, match_date
        FROM _fps_round_base
    ),
    sample_offsets AS (
        SELECT sample_offset_seconds
        FROM (VALUES {offsets_values}) AS offsets(sample_offset_seconds)
    ),
    round_targets AS (
        -- Intentional, bounded 1:3 expansion (card §3): exactly one target
        -- row per (round, offset).
        SELECT
            br.match_id, br.map_partition, br.round_num, br.match_date,
            so.sample_offset_seconds,
            CAST(so.sample_offset_seconds AS double) AS target_round_time_from_freeze_end
        FROM base_rounds AS br
        CROSS JOIN sample_offsets AS so
    ),
    player_state_candidates AS (
        -- Genuine M:N candidate relation (many ticks per target), collapsed
        -- in selected_samples below (old gold_player_position_samples.py:73-96
        -- verbatim, DuckDB dialect).
        SELECT
            rt.match_id, rt.map_partition, rt.round_num, rt.match_date,
            rt.sample_offset_seconds, rt.target_round_time_from_freeze_end,
            ps.steam_id_64 AS player_steam_id,
            ps.team_id AS player_team_id, ps.team AS player_side,
            ps.tick, ps.game_time, ps.round_time_from_freeze_end,
            ps.round_time_from_freeze_end - rt.target_round_time_from_freeze_end AS sample_time_delta_seconds,
            CASE
                WHEN ps.round_time_from_freeze_end >= rt.target_round_time_from_freeze_end THEN 'nearest_at_or_after'
                ELSE 'nearest_before'
            END AS sample_selection_method,
            ps.player_last_place_name,
            -- Total order of candidates inside one grain key: the
            -- future-first rank, then the tick, then every selected column, so
            -- no two distinct candidates compare equal and the pick cannot
            -- depend on scan order, thread count or file order. ROW comparison
            -- is field by field, NULLs last. (No brace literal here: dbt
            -- renders python model files through Jinja.)
            ROW(
                CASE
                    WHEN ps.round_time_from_freeze_end >= rt.target_round_time_from_freeze_end
                        THEN ps.round_time_from_freeze_end - rt.target_round_time_from_freeze_end
                    ELSE {PREVIOUS_TICK_RANK_OFFSET} + rt.target_round_time_from_freeze_end - ps.round_time_from_freeze_end
                END,
                ps.tick,
                ps.game_time,
                ps.player_last_place_name,
                ps.team_id,
                ps.team
            ) AS sample_selection_order
        FROM round_targets AS rt
        INNER JOIN _fps_player_states_banded AS ps
            ON rt.match_id = ps.match_id AND rt.map_partition = ps.map_partition AND rt.round_num = ps.round_num
            AND ps.round_time_from_freeze_end BETWEEN rt.target_round_time_from_freeze_end - {SAMPLE_BAND_SECONDS}
                AND rt.target_round_time_from_freeze_end + {SAMPLE_BAND_SECONDS}
    ),
    selected_samples AS (
        -- arg_min(col, sample_selection_order) per grain key (old :97-113;
        -- old Trino used min_by, v2 uses the DuckDB arg_min form per
        -- _crosscutting.md). The order is TOTAL: rank ties are
        -- real (two ticks of one player and round can carry the same
        -- round_time_from_freeze_end), and a bare arg_min on the rank then
        -- returned whichever tick the scan met first, so rebuilds differed in
        -- sampled_tick / sampled_game_time / player_last_place_name for 5.3%
        -- of a window. Ties now go to the lower tick. Candidates are
        -- freeze_end-sourced only (int_position_sample_player_states_scoped;
        -- card section 3), so equal clock values mean equal ticks apart from
        -- duplicated silver rows, which the trailing struct fields order.
        -- Result: 1:1 per grain key by construction.
        SELECT
            match_id, map_partition, round_num, match_date,
            sample_offset_seconds, target_round_time_from_freeze_end, player_steam_id,
            arg_min(player_team_id, sample_selection_order) AS player_team_id,
            arg_min(player_side, sample_selection_order) AS player_side,
            arg_min(tick, sample_selection_order) AS sampled_tick,
            arg_min(game_time, sample_selection_order) AS sampled_game_time,
            arg_min(round_time_from_freeze_end, sample_selection_order) AS sampled_round_time_from_freeze_end,
            arg_min(sample_time_delta_seconds, sample_selection_order) AS sample_time_delta_seconds,
            arg_min(sample_selection_method, sample_selection_order) AS sample_selection_method,
            arg_min(player_last_place_name, sample_selection_order) AS player_last_place_name
        FROM player_state_candidates
        GROUP BY
            match_id, map_partition, round_num, match_date,
            sample_offset_seconds, target_round_time_from_freeze_end, player_steam_id
    )

    SELECT
        match_id, map_partition, round_num, player_steam_id, sample_offset_seconds,
        match_date, player_team_id, player_side, target_round_time_from_freeze_end,
        sampled_tick, sampled_game_time, sampled_round_time_from_freeze_end,
        sample_time_delta_seconds, sample_selection_method, player_last_place_name
    FROM selected_samples
    -- Final nonblank-place filter (old :115-122 verbatim; row-level, cannot
    -- fan out). Redundant with the int's band pre-filter, kept as the
    -- load-bearing contract guard.
    WHERE TRIM(COALESCE(player_last_place_name, '')) <> ''
    """

    with registered_refs(con, "_fps_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_position_sample] Window {window_start}..{window_end}: "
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
            model_name="fact_position_sample",
        )

    return arrow_table
