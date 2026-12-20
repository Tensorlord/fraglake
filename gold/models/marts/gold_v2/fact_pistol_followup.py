"""fact_pistol_followup — gold_v2 L3 fact: one row per player of the pistol-WINNING team per pistol-win event.

Spec card: gold/models/marts/gold_v2/specs/fact_pistol_followup.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_pistol_followup.yaml + policies.yaml.

Build recipe (plan v3 §5, the pattern proven on fact_player_round):

    require_window_dates()
    -> dbt.ref() to v2 facts ONLY (fact_team_round + fact_player_round)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs (card §8): dashboards/sql/evidence_views/v_pistol_followup.sql
(team grain) + v_player_pistol_followup.sql (player grain). Unified grain
subsumes both old views; the designated atom source for the future
second-half-kills model (C1 resolution).

Definitional reconciliations (documented in the card, NOT silent):
  * Grain unification: one row per (match_id, map_partition, pistol_round_num,
    team_id, player_steam_id). Old team view = dedup to pistol-win key; old
    player view = this grain.
  * Averages/ratios dropped (DD2/C1): only sum atoms stored; catalog divides.
  * V3 availability gate (`followup_rounds_available > 0` / full window) is a
    catalog filter option, never baked into the mart.
  * multikill source change (N3): counts rows where fact_player_round.
    multikill_class IN ('2k','3k','4k','5k'); old views summed a precomputed
    has_multikill flag.
  * team_wins_next_3_total sourced from fact_team_round (team grain) rather
    than the player-round window in the old player view — same round set,
    cleaner provenance.
  * Pistol buy type = fact_team_round.own_buy_type at the pistol round
    (equipment-state axis, C3).
  * Canonical-name dominance (DD17): player/team display names come from the
    referenced v2 facts' identity chains; raw old-view `player_name`/
    `team_name`/`opponent_name` columns are not carried.

Physical target: warehouse/gold_v2/fact_pistol_followup on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates

# C1: the "next 3 rounds" follow-up window after a round-1/13 pistol win.
# Named constant per the config-driven rule — never a bare literal.
PISTOL_FOLLOWUP_WINDOW_ROUNDS = 3

# Pistol rounds by round-num convention (start of each regulation half).
PISTOL_ROUND_NUMS = (1, 13)

# Regulation half length for half arithmetic (rounds 1-12 -> half 1,
# 13-24 -> half 2). Named constant per policies.yaml.
REGULATION_HALF_LENGTH_ROUNDS = 12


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
        "FACT_PISTOL_FOLLOWUP_DELTA_PATH",
        gold_v2_delta_path("fact_pistol_followup"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # v2 refs ONLY (card §2): fact_team_round + fact_player_round.
        "team_round": dbt.ref("fact_team_round"),
        "player_round": dbt.ref("fact_player_round"),
    }

    # Window bounds are injected via f-string only into the replace_predicate;
    # the SQL body is window-agnostic because upstream facts are already
    # window-scoped by the driver.
    sql = f"""
    WITH team_round AS (
        SELECT * FROM _fpf_team_round
    ),
    player_round AS (
        SELECT * FROM _fpf_player_round
    ),
    pistol_wins AS (
        -- Driving set: one row per pistol win (rounds 1/13, round_won = 1).
        SELECT
            tr.match_id,
            tr.map_partition,
            tr.round_num AS pistol_round_num,
            tr.team_id,
            tr.match_date,
            -- Shared match-context block (int_round_base; _crosscutting.md).
            tr.match_key,
            tr.match_datetime,
            tr.map_name,
            tr.event_key,
            tr.event_name,
            tr.team1_key,
            tr.team2_key,
            tr.team1_name,
            tr.team2_name,
            tr.team1_hltv_id,
            tr.team2_hltv_id,
            -- Pistol-round context + identity.
            tr.team_side AS pistol_side,
            tr.team_hltv_id,
            tr.team_canonical_name,
            tr.team_identity_status,
            -- Team atoms at the pistol round (semi-additive, repeated per player).
            tr.kills AS pistol_round_kills,
            tr.damage_dealt AS pistol_round_damage,
            tr.own_buy_type AS pistol_buy_type
        FROM team_round AS tr
        WHERE tr.round_num IN {PISTOL_ROUND_NUMS}
          AND tr.round_won = 1
    ),
    roster AS (
        -- Intentional 1:N expansion: ~5 player rows per pistol win (grain).
        -- Ghost-row filter in fact_player_round can yield fewer than 5.
        SELECT
            pw.*,
            pr.player_steam_id,
            pr.player_hltv_id,
            pr.player_canonical_name,
            pr.player_identity_status,
            -- Player atoms at the pistol round.
            pr.kills AS pistol_player_kills,
            pr.damage_dealt AS pistol_player_damage
        FROM pistol_wins AS pw
        INNER JOIN player_round AS pr
            ON pw.match_id = pr.match_id
            AND pw.map_partition = pr.map_partition
            AND pw.pistol_round_num = pr.round_num
            AND pw.team_id = pr.player_team_id
    ),
    player_followup AS (
        -- Player-grain follow-up window self-join (0-3 rows collapsed to sums).
        SELECT
            r.match_id,
            r.map_partition,
            r.pistol_round_num,
            r.team_id,
            r.player_steam_id,
            CAST(COALESCE(SUM(n.kills), 0) AS BIGINT) AS player_kills_next_3_total,
            CAST(COALESCE(SUM(n.damage_dealt), 0) AS BIGINT) AS player_damage_next_3_total,
            CAST(COUNT(CASE WHEN n.multikill_class IN ('2k', '3k', '4k', '5k') THEN 1 END) AS BIGINT) AS player_multikill_rounds_next_3
        FROM roster AS r
        LEFT JOIN player_round AS n
            ON r.match_id = n.match_id
            AND r.map_partition = n.map_partition
            AND r.player_steam_id = n.player_steam_id
            AND n.round_num BETWEEN r.pistol_round_num + 1 AND r.pistol_round_num + {PISTOL_FOLLOWUP_WINDOW_ROUNDS}
        GROUP BY r.match_id, r.map_partition, r.pistol_round_num, r.team_id, r.player_steam_id
    ),
    team_window_rounds AS (
        -- Team-grain follow-up window rows (1 row per follow-up round).
        SELECT
            pw.match_id,
            pw.map_partition,
            pw.pistol_round_num,
            pw.team_id,
            tr.round_num,
            tr.round_won,
            tr.kills,
            tr.damage_dealt
        FROM pistol_wins AS pw
        LEFT JOIN team_round AS tr
            ON pw.match_id = tr.match_id
            AND pw.map_partition = tr.map_partition
            AND pw.team_id = tr.team_id
            AND tr.round_num BETWEEN pw.pistol_round_num + 1 AND pw.pistol_round_num + {PISTOL_FOLLOWUP_WINDOW_ROUNDS}
    ),
    team_window_agg AS (
        SELECT
            match_id,
            map_partition,
            pistol_round_num,
            team_id,
            CAST(COUNT(round_num) AS BIGINT) AS followup_rounds_available,
            CAST(COALESCE(SUM(round_won), 0) AS BIGINT) AS team_wins_next_3_total,
            CAST(COALESCE(SUM(kills), 0) AS BIGINT) AS team_kills_next_3_total,
            CAST(COALESCE(SUM(damage_dealt), 0) AS BIGINT) AS team_damage_next_3_total
        FROM team_window_rounds
        GROUP BY match_id, map_partition, pistol_round_num, team_id
    ),
    team_window_multikill AS (
        -- N3: team multikill count derived from player-round grain rows.
        SELECT
            pw.match_id,
            pw.map_partition,
            pw.pistol_round_num,
            pw.team_id,
            CAST(COUNT(CASE WHEN pr.multikill_class IN ('2k', '3k', '4k', '5k') THEN 1 END) AS BIGINT) AS multikill_rounds_next_3
        FROM pistol_wins AS pw
        LEFT JOIN player_round AS pr
            ON pw.match_id = pr.match_id
            AND pw.map_partition = pr.map_partition
            AND pw.team_id = pr.player_team_id
            AND pr.round_num BETWEEN pw.pistol_round_num + 1 AND pw.pistol_round_num + {PISTOL_FOLLOWUP_WINDOW_ROUNDS}
        GROUP BY pw.match_id, pw.map_partition, pw.pistol_round_num, pw.team_id
    ),
    team_followup AS (
        SELECT
            a.match_id,
            a.map_partition,
            a.pistol_round_num,
            a.team_id,
            a.followup_rounds_available,
            a.team_wins_next_3_total,
            a.team_kills_next_3_total,
            a.team_damage_next_3_total,
            COALESCE(m.multikill_rounds_next_3, 0) AS multikill_rounds_next_3
        FROM team_window_agg AS a
        LEFT JOIN team_window_multikill AS m
            ON a.match_id = m.match_id
            AND a.map_partition = m.map_partition
            AND a.pistol_round_num = m.pistol_round_num
            AND a.team_id = m.team_id
    )

    SELECT
        -- Grain keys + partition/replace key.
        r.match_id,
        r.map_partition,
        r.pistol_round_num,
        r.team_id,
        r.player_steam_id,
        r.match_date,
        -- Shared match-context block (_crosscutting.md).
        r.match_key,
        r.match_datetime,
        r.map_name,
        r.event_key,
        r.event_name,
        r.team1_key,
        r.team2_key,
        r.team1_name,
        r.team2_name,
        r.team1_hltv_id,
        r.team2_hltv_id,
        -- Pistol-round context.
        CASE
            WHEN r.pistol_round_num BETWEEN 1 AND {REGULATION_HALF_LENGTH_ROUNDS} THEN 1
            ELSE 2
        END AS pistol_half_number,
        r.pistol_side,
        -- Opponent derivation: side flip over the match-context block via
        -- fact_team_round identity (old view: match team_hltv_id to team1/2).
        CASE
            WHEN r.team_hltv_id = r.team1_hltv_id THEN r.team2_hltv_id
            WHEN r.team_hltv_id = r.team2_hltv_id THEN r.team1_hltv_id
            ELSE NULL
        END AS opponent_team_hltv_id,
        CASE
            WHEN r.team_hltv_id = r.team1_hltv_id THEN r.team2_name
            WHEN r.team_hltv_id = r.team2_hltv_id THEN r.team1_name
            ELSE NULL
        END AS opponent_team_canonical_name,
        -- Player identity block (from fact_player_round).
        r.player_hltv_id,
        r.player_canonical_name,
        r.player_identity_status,
        -- Team identity block (from fact_team_round).
        r.team_hltv_id,
        r.team_canonical_name,
        r.team_identity_status,
        -- Player atoms (additive over the grain, COALESCE 0).
        r.pistol_player_kills,
        r.pistol_player_damage,
        pf.player_kills_next_3_total,
        pf.player_damage_next_3_total,
        pf.player_multikill_rounds_next_3,
        -- Team atoms (semi-additive: repeated per player row of the pistol win).
        r.pistol_round_kills,
        r.pistol_round_damage,
        r.pistol_buy_type,
        tf.followup_rounds_available,
        tf.team_wins_next_3_total,
        tf.team_kills_next_3_total,
        tf.team_damage_next_3_total,
        tf.multikill_rounds_next_3,
        CASE WHEN tf.followup_rounds_available = {PISTOL_FOLLOWUP_WINDOW_ROUNDS} THEN 1 ELSE 0 END AS has_full_next_3_window
    FROM roster AS r
    LEFT JOIN player_followup AS pf
        ON r.match_id = pf.match_id
        AND r.map_partition = pf.map_partition
        AND r.pistol_round_num = pf.pistol_round_num
        AND r.team_id = pf.team_id
        AND r.player_steam_id = pf.player_steam_id
    LEFT JOIN team_followup AS tf
        ON r.match_id = tf.match_id
        AND r.map_partition = tf.map_partition
        AND r.pistol_round_num = tf.pistol_round_num
        AND r.team_id = tf.team_id
    """

    with registered_refs(con, "_fpf_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_pistol_followup] Window {window_start}..{window_end}: "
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
            model_name="fact_pistol_followup",
        )

    return arrow_table
