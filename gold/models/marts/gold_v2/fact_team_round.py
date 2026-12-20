"""fact_team_round — gold_v2 L2 fact: one row per team per round.

Spec card: gold/models/marts/gold_v2/specs/fact_team_round.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_team_round.yaml + policies.yaml.

Build recipe (plan v3 §5, the pattern proven on fact_player_round):

    require_window_dates()
    -> dbt.ref() to v2 int intermediates / mart-local scoped ints / v2 facts /
       platform_pg dim mirrors ONLY (never silver directly — silver is read
       exclusively inside int_* SQL intermediates with gold_scope_predicate
       pushdown)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs (card §8): gold_team_round_stats.py (378 ln) + its 6 sibling SQLs
(now the v2 int_* set) + the DD4 tier bake (new at mart level).

Definitional reconciliations (documented in the card, NOT silent):
  * buy_type → own_buy_type (C3): the equipment-derived axis is renamed and
    NULL start_equipment_value maps to 'unknown' (old ELSE-'full' fallthrough
    retired).
  * trade_kills/traded_deaths: the card sources these from fact_trade (L1).
    fact_trade is not yet merged in this worktree, so the atoms
    are derived locally from int_kills_clean using the SAME canonical 5s
    self-join predicate fact_trade will use (DD11/C4). This is a temporary
    deviation; once fact_trade lands, fact_team_round should be updated to
    ref it and count distinct trade_event_key / death_event_key.
  * multikill_players added (N3): derived once at player-round grain in
    fact_player_round; this mart counts rows in the threshold classes.
  * plants/defuses join key hardened: aggregation uses actor_team_id when
    non-null, with a CT/T → side-id fallback for NULL actor_team_id rows.
  * clan_name twin dropped: only team_clan_name is carried (raw diagnostic).
  * team_identity_key: resolved per map and per starting-side slot
    (gold_pipeline.team_identity_key), not per row. The per-row COALESCE
    produced the literal 'hltv:' for NULL ids (DuckDB CONCAT) and split a team
    over several keys. team_hltv_id / team_identity_status stay the round-level
    stamps (NOT rewritten from the key: parity compares them).
  * DD4 tier bake added: team_tier + team_world_rank via as-of join on
    dim_team_rank_asof.

Physical target: warehouse/gold_v2/fact_team_round on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.buy_type import own_buy_type_sql, start_equipment_value_sql
from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.round_attributes import half_number_sql, is_pistol_round_sql
from gold_pipeline.team_identity_key import (
    starting_side_slot_sql,
    team_identity_key_ctes,
)

# DD11/C4 canonical trade window (catalog constant policies.yaml
# trade_window_seconds): a death counts as traded when the killer is killed by
# the victim's team within this many seconds of round time from freeze end.
# Named constant per the config-driven rule — never a bare literal.
TRADE_WINDOW_SECONDS = 5.0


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
        "FACT_TEAM_ROUND_DELTA_PATH",
        gold_v2_delta_path("fact_team_round"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # Shared v2 ints.
        "round_base": dbt.ref("int_round_base"),
        "kills_clean": dbt.ref("int_kills_clean"),
        "team_round_state": dbt.ref("int_team_round_state"),
        # v2 L1/L2 facts for atoms this mart consumes.
        "player_round": dbt.ref("fact_player_round"),
        # Mart-local scoped ints (card §2 — silver scoped reads no shared int
        # covers; every one follows the int rules: window predicate in the
        # first CTE + int_run_scope round-key join).
        "damage_scoped": dbt.ref("int_team_round_damage_events_scoped"),
        "plant_scoped": dbt.ref("int_team_round_bomb_plant_events_scoped"),
        "defuse_scoped": dbt.ref("int_team_round_bomb_defuses_scoped"),
        # Reused dims via the v2 platform_pg mirrors (see module docstring).
        "dim_team": dbt.ref("platform_pg_dim_team"),
        "team_rank_asof": dbt.ref("platform_pg_team_rank_asof"),
    }
    sql = f"""
    WITH team_round_state AS (
        SELECT * FROM _ftr_team_round_state
    ),
    base_rounds AS (
        SELECT * FROM _ftr_round_base
    ),
    kills_clean AS (
        SELECT * FROM _ftr_kills_clean
    ),
    player_round AS (
        SELECT * FROM _ftr_player_round
    ),
    kill_counts AS (
        SELECT
            match_id, map_partition, round_num,
            killer_team_id AS team_id,
            CAST(COUNT(*) AS BIGINT) AS kills
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, killer_team_id
    ),
    death_counts AS (
        SELECT
            match_id, map_partition, round_num,
            victim_team_id AS team_id,
            CAST(COUNT(*) AS BIGINT) AS deaths
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, victim_team_id
    ),
    opening_kill AS (
        -- First kill of the round by tick; deterministic tie-break on
        -- kill_event_key (gold_team_round_stats.py:206-216).
        SELECT match_id, map_partition, round_num, killer_team_id AS opening_kill_team_id
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY match_id, map_partition, round_num
                    ORDER BY tick ASC, kill_event_key
                ) AS rn
            FROM kills_clean
        ) AS ranked
        WHERE rn = 1
    ),
    trade_kills AS (
        -- DEVIATION (documented): fact_trade is not yet merged,
        -- so trade atoms are derived locally from int_kills_clean using the
        -- same canonical 5s self-join predicate fact_trade will use (DD11/C4).
        SELECT
            k2.match_id, k2.map_partition, k2.round_num,
            k2.killer_team_id AS team_id,
            CAST(COUNT(DISTINCT k2.kill_event_key) AS BIGINT) AS trade_kills
        FROM kills_clean AS k1
        INNER JOIN kills_clean AS k2
            ON k1.match_id = k2.match_id
            AND k1.map_partition = k2.map_partition
            AND k1.round_num = k2.round_num
            AND k2.killer_team = k1.victim_team
            AND k2.victim_steam_id = k1.killer_steam_id
            AND k2.tick > k1.tick
            AND k1.round_time_from_freeze_end IS NOT NULL
            AND k2.round_time_from_freeze_end IS NOT NULL
            AND (k2.round_time_from_freeze_end - k1.round_time_from_freeze_end) >= 0.0
            AND (k2.round_time_from_freeze_end - k1.round_time_from_freeze_end) <= {TRADE_WINDOW_SECONDS}
        GROUP BY k2.match_id, k2.map_partition, k2.round_num, k2.killer_team_id
    ),
    traded_deaths AS (
        -- DEVIATION (documented): paired with trade_kills above; once
        -- fact_trade lands, replace with COUNT(DISTINCT death_event_key) from
        -- fact_trade grouped by traded_player_team_id.
        SELECT
            k1.match_id, k1.map_partition, k1.round_num,
            k1.victim_team_id AS team_id,
            CAST(COUNT(DISTINCT k1.kill_event_key) AS BIGINT) AS traded_deaths
        FROM kills_clean AS k1
        INNER JOIN kills_clean AS k2
            ON k1.match_id = k2.match_id
            AND k1.map_partition = k2.map_partition
            AND k1.round_num = k2.round_num
            AND k2.killer_team = k1.victim_team
            AND k2.victim_steam_id = k1.killer_steam_id
            AND k2.tick > k1.tick
            AND k1.round_time_from_freeze_end IS NOT NULL
            AND k2.round_time_from_freeze_end IS NOT NULL
            AND (k2.round_time_from_freeze_end - k1.round_time_from_freeze_end) >= 0.0
            AND (k2.round_time_from_freeze_end - k1.round_time_from_freeze_end) <= {TRADE_WINDOW_SECONDS}
        GROUP BY k1.match_id, k1.map_partition, k1.round_num, k1.victim_team_id
    ),
    damage_by_team AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.attacker_team_id AS team_id,
            CAST(SUM(de.health_damage) AS BIGINT) AS damage_dealt,
            CAST(SUM(CASE WHEN de.is_team_damage THEN de.health_damage ELSE 0 END) AS BIGINT) AS team_damage
        FROM _ftr_damage_scoped AS de
        WHERE de.attacker_team_id IS NOT NULL
        GROUP BY de.match_id, de.map_partition, de.round_num, de.attacker_team_id
    ),
    plants_by_team AS (
        -- Aggregation-internal keying: actor_team_id when non-null, side-name
        -- fallback otherwise (card §8(d)).
        SELECT match_id, map_partition, round_num, team_id, CAST(COUNT(*) AS BIGINT) AS plants
        FROM (
            SELECT
                bp.match_id, bp.map_partition, bp.round_num,
                COALESCE(
                    bp.actor_team_id,
                    CASE bp.actor_team
                        WHEN 'CT' THEN 3
                        WHEN 'T' THEN 2
                    END
                ) AS team_id
            FROM _ftr_plant_scoped AS bp
            WHERE bp.plant_event_status = 'planted'
        ) AS keyed
        GROUP BY match_id, map_partition, round_num, team_id
    ),
    defuses_by_team AS (
        -- Aggregation-internal keying: actor_team_id when non-null, side-name
        -- fallback otherwise (card §8(d)). The dedupe key mirrors the legacy
        -- concat_ws form (gold_team_round_stats.py:249-262).
        SELECT
            match_id, map_partition, round_num, team_id,
            CAST(COUNT(DISTINCT defuse_dedupe_key) AS BIGINT) AS defuse_attempts,
            CAST(SUM(CASE WHEN defuse_status = 'defused' THEN 1 ELSE 0 END) AS BIGINT) AS successful_defuses
        FROM (
            SELECT
                bd.match_id, bd.map_partition, bd.round_num,
                COALESCE(
                    bd.actor_team_id,
                    CASE bd.actor_team
                        WHEN 'CT' THEN 3
                        WHEN 'T' THEN 2
                    END
                ) AS team_id,
                bd.defuse_status,
                CONCAT_WS('|',
                    CAST(bd.match_id AS varchar), CAST(bd.map_partition AS varchar),
                    CAST(bd.round_num AS varchar), CAST(bd.defuse_start_tick AS varchar),
                    COALESCE(CAST(bd.actor_steam_id AS varchar), 'unknown_actor'),
                    COALESCE(CAST(bd.actor_team_id AS varchar), 'unknown_team_id'),
                    COALESCE(CAST(bd.actor_team AS varchar), 'unknown_team')
                ) AS defuse_dedupe_key
            FROM _ftr_defuse_scoped AS bd
        ) AS keyed
        GROUP BY match_id, map_partition, round_num, team_id
    ),
    player_team_identity_counts AS (
        -- Player-majority reconstruction (gold_team_round_stats.py:263-284
        -- verbatim logic, re-pointed at the v2 fact_player_round).
        SELECT
            match_id, map_partition, round_num,
            player_team_id AS team_id,
            player_team_hltv_id AS team_hltv_id,
            COUNT(*) AS cnt
        FROM player_round
        WHERE player_team_hltv_id IS NOT NULL
        GROUP BY match_id, map_partition, round_num, player_team_id, player_team_hltv_id
    ),
    player_team_identity AS (
        SELECT match_id, map_partition, round_num, team_id, team_hltv_id
        FROM (
            SELECT
                match_id, map_partition, round_num, team_id, team_hltv_id,
                ROW_NUMBER() OVER (
                    PARTITION BY match_id, map_partition, round_num, team_id
                    ORDER BY cnt DESC, team_hltv_id ASC
                ) AS rn
            FROM player_team_identity_counts
        ) AS ranked
        WHERE rn = 1
    ),
    multikill_players AS (
        -- N3: count fact_player_round rows in multikill threshold classes
        -- (multikill derived once at player-round grain).
        SELECT
            match_id, map_partition, round_num,
            player_team_id AS team_id,
            CAST(COUNT(*) AS BIGINT) AS multikill_players
        FROM player_round
        WHERE multikill_class IN ('2k', '3k', '4k', '5k')
        GROUP BY match_id, map_partition, round_num, player_team_id
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id (join-on-id only).
        SELECT hltv_team_id, canonical_team_name
        FROM _ftr_dim_team
    ),
    team_round_final AS (
        -- Every output column; team_identity_key is a typed placeholder here
        -- and is replaced by the map-level key below. _slot is the
        -- swap-invariant starting-side slot of the team (helper columns only).
    SELECT
        -- Grain keys + partition/replace key.
        trs.match_id, trs.map_partition, trs.round_num,
        trs.team_id,
        trs.match_date,
        -- Shared match-context block (int_round_base; _crosscutting.md).
        br.match_key,
        br.match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        -- Identity & side attributes (DD3 policy-neutral; DD17 canonical-name
        -- dominance).
        trs.team AS team_side,
        trs.clan_name AS team_clan_name,
        COALESCE(trs.team_hltv_id, pti.team_hltv_id) AS team_hltv_id,
        COALESCE(
            dt.canonical_team_name,
            CASE
                WHEN COALESCE(trs.team_hltv_id, pti.team_hltv_id) = br.team1_hltv_id THEN br.team1_name
                WHEN COALESCE(trs.team_hltv_id, pti.team_hltv_id) = br.team2_hltv_id THEN br.team2_name
            END,
            trs.team_canonical_name
        ) AS team_canonical_name,
        CASE
            WHEN trs.team_hltv_id IS NOT NULL THEN trs.team_identity_status
            WHEN pti.team_hltv_id IS NOT NULL THEN 'reconstructed_from_player_rounds'
            ELSE trs.team_identity_status
        END AS team_identity_status,
        CAST(NULL AS VARCHAR) AS team_identity_key,
        -- DD4 tier bake (new at mart level): exclusive as-of bands on the team
        -- rank interval bridge; 'unranked' conflates no-snapshot/no-identity
        -- (N10, documented in policies.yaml graduated_bands.team_tier).
        COALESCE(tra.rank_tier, 'unranked') AS team_tier,
        tra.world_rank AS team_world_rank,
        -- Round-boundary state (freeze-END tactical-start; non-additive
        -- snapshots; source label derived per card §4 TEAM_ROUND selection).
        trs.event_state_capture_status,
        CASE
            WHEN trs.fe_exact_source = 'team_event_states.freeze_time_end'
                THEN 'team_event_states.freeze_time_end'
            WHEN trs.fe_exact_source IN ('team_event_states.round_start_fallback', 'team_event_states.missing')
                THEN 'team_states.sampled_round_start'
            ELSE 'team_states.sampled_freeze_end'
        END AS start_state_source,
        trs.fe_exact_event_id AS start_state_event_id,
        CASE
            WHEN trs.fe_exact_source = 'team_event_states.freeze_time_end' THEN trs.fe_exact_tick
            WHEN trs.fe_exact_source IN ('team_event_states.round_start_fallback', 'team_event_states.missing')
                THEN trs.fe_sampled_round_start_tick
            ELSE trs.fe_sampled_freeze_tick
        END AS start_state_tick,
        CASE
            WHEN trs.fe_exact_source = 'team_event_states.freeze_time_end' THEN CAST(0 AS bigint)
            WHEN trs.fe_exact_source IN ('team_event_states.round_start_fallback', 'team_event_states.missing')
                THEN CAST(0 AS bigint)
            ELSE trs.fe_sampled_freeze_tick_delta
        END AS start_state_tick_delta,
        CASE
            WHEN trs.fe_exact_source = 'team_event_states.freeze_time_end' THEN trs.fe_exact_money
            WHEN trs.fe_exact_source IN ('team_event_states.round_start_fallback', 'team_event_states.missing')
                THEN trs.fe_sampled_round_start_money
            ELSE trs.fe_sampled_freeze_money
        END AS start_money,
        -- Freeze-end tactical-start equipment value (C3 routing shared with
        -- every fact that carries a buy type: gold_pipeline/buy_type.py).
        {start_equipment_value_sql("trs")} AS start_equipment_value,
        -- Measures (BIGINT additive, COALESCE 0).
        COALESCE(kc.kills, 0) AS kills,
        COALESCE(dc.deaths, 0) AS deaths,
        COALESCE(tk.trade_kills, 0) AS trade_kills,
        COALESCE(td.traded_deaths, 0) AS traded_deaths,
        COALESCE(db.damage_dealt, 0) AS damage_dealt,
        COALESCE(db.team_damage, 0) AS team_damage,
        COALESCE(pb.plants, 0) AS plants,
        COALESCE(df.defuse_attempts, 0) AS defuse_attempts,
        COALESCE(df.successful_defuses, 0) AS successful_defuses,
        COALESCE(mk.multikill_players, 0) AS multikill_players,
        -- Outcome & flags.
        br.winner_team_id,
        CASE WHEN br.winner_team_id = trs.team_id THEN 1 ELSE 0 END AS round_won,
        -- Round-number arithmetic shared with fact_player_round.
        {is_pistol_round_sql("trs.round_num")} AS is_pistol_round,
        {half_number_sql("trs.round_num")} AS half_number,
        br.round_end_reason_name,
        br.objective,
        br.ct_score,
        br.t_score,
        ok.opening_kill_team_id,
        CASE WHEN ok.opening_kill_team_id = trs.team_id THEN 1 ELSE 0 END AS opening_kill_for_team,
        -- C3 own_buy_type: NULL equipment maps to 'unknown' (deliberate change
        -- vs old ELSE-'full' fallthrough). Same CASE as the player/event facts
        -- (gold_pipeline/buy_type.py).
        {own_buy_type_sql("start_equipment_value")} AS own_buy_type,
        {starting_side_slot_sql("trs.team_id", "trs.round_num")} AS _slot
    FROM team_round_state AS trs
    INNER JOIN base_rounds AS br
        ON trs.match_id = br.match_id
        AND trs.map_partition = br.map_partition
        AND trs.round_num = br.round_num
    LEFT JOIN kill_counts AS kc
        ON trs.match_id = kc.match_id AND trs.map_partition = kc.map_partition
        AND trs.round_num = kc.round_num AND trs.team_id = kc.team_id
    LEFT JOIN death_counts AS dc
        ON trs.match_id = dc.match_id AND trs.map_partition = dc.map_partition
        AND trs.round_num = dc.round_num AND trs.team_id = dc.team_id
    LEFT JOIN trade_kills AS tk
        ON trs.match_id = tk.match_id AND trs.map_partition = tk.map_partition
        AND trs.round_num = tk.round_num AND trs.team_id = tk.team_id
    LEFT JOIN traded_deaths AS td
        ON trs.match_id = td.match_id AND trs.map_partition = td.map_partition
        AND trs.round_num = td.round_num AND trs.team_id = td.team_id
    LEFT JOIN damage_by_team AS db
        ON trs.match_id = db.match_id AND trs.map_partition = db.map_partition
        AND trs.round_num = db.round_num AND trs.team_id = db.team_id
    LEFT JOIN plants_by_team AS pb
        ON trs.match_id = pb.match_id AND trs.map_partition = pb.map_partition
        AND trs.round_num = pb.round_num AND trs.team_id = pb.team_id
    LEFT JOIN defuses_by_team AS df
        ON trs.match_id = df.match_id AND trs.map_partition = df.map_partition
        AND trs.round_num = df.round_num AND trs.team_id = df.team_id
    LEFT JOIN opening_kill AS ok
        ON trs.match_id = ok.match_id AND trs.map_partition = ok.map_partition
        AND trs.round_num = ok.round_num
    LEFT JOIN player_team_identity AS pti
        ON trs.match_id = pti.match_id AND trs.map_partition = pti.map_partition
        AND trs.round_num = pti.round_num AND trs.team_id = pti.team_id
    LEFT JOIN multikill_players AS mk
        ON trs.match_id = mk.match_id AND trs.map_partition = mk.map_partition
        AND trs.round_num = mk.round_num AND trs.team_id = mk.team_id
    LEFT JOIN dim_team_ref AS dt
        ON COALESCE(trs.team_hltv_id, pti.team_hltv_id) = dt.hltv_team_id
    LEFT JOIN _ftr_team_rank_asof AS tra
        ON COALESCE(trs.team_hltv_id, pti.team_hltv_id) = tra.hltv_team_id
        AND tra.valid_from <= trs.match_date
        AND trs.match_date < tra.valid_to
    ),
    {team_identity_key_ctes("team_round_final", "player_round")}

    -- Column order and types are unchanged: only team_identity_key is replaced.
    -- LEFT JOIN: a round whose team_id is neither side id (not expected) keeps
    -- its row and gets a slot-labelled key rather than being dropped.
    SELECT
        f.* EXCLUDE (_slot)
        REPLACE (COALESCE(k.team_identity_key, 'slot:' || CAST(f._slot AS varchar)) AS team_identity_key)
    FROM team_round_final AS f
    LEFT JOIN team_identity_keys AS k
        ON f.match_id = k.match_id
        AND f.map_partition = k.map_partition
        AND f._slot = k.slot
    """

    with registered_refs(con, "_ftr_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_team_round] Window {window_start}..{window_end}: "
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
            model_name="fact_team_round",
        )

    return arrow_table
