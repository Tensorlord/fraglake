"""fact_player_round — gold_v2 hub fact: one row per player per round.

Spec card: gold/models/marts/gold_v2/specs/fact_player_round.md (authoritative);
shared invariants: specs/_crosscutting.md; measure semantics:
gold/catalog/fact_player_round.yaml + policies.yaml.

Build recipe (plan v3 §5, pinned by gold/tests/test_gold_v2_build_chain.py):

    require_window_dates()
    -> dbt.ref() to v2 int intermediates / mart-local scoped ints / platform_pg dim
       mirrors ONLY (never silver directly — silver is read exclusively inside
       int_* SQL intermediates with gold_scope_predicate pushdown)
    -> registered_refs()
    -> relation_to_arrow()            (NEVER the deadlock-prone Arrow read path)
    -> write_gold_delta(replace_predicate on the match_date window)

Absorbs (card §8): gold_player_round_stats.py (574 ln) — roster driving +
ghost-row filter, kills/deaths/assists, opening flags, 5s trade_deaths
self-join, damage/flash/grenade aggregates, player_profile 8-branch,
identity COALESCE chains, dim joins — plus the gold_utility_impact.py
player-round-grain utility merge (flash_assists, grenade thrown counts by
normalized-name classification, enemy-flash raw-duration sum+count atom pair)
and the DD4 tier bake (as-of join on the team rank interval bridge, exclusive
bands — new at mart level; old gold baked tier only in Evidence views).

Definitional reconciliations (documented in the card, NOT silent):
  * grenade_damage uses the utility_impact definition (normalized weapon class
    'Grenade', EXCLUDING team and self damage) — the old player_round_stats
    definition double-counted rows also in team_damage_*.
  * the got_traded window stays 5s (DD11/C4 canonical, policies.yaml
    trade_window_seconds); the legacy team-side 15s variant is retired.
  * the old duplicate twin column clan_name is DROPPED (deprecated in the old
    yml); player_clan_name carries the raw diagnostic.
  * enemy-flash raw duration is stored as the DD2 sum+count atom pair
    (enemy_flash_duration_raw_seconds_sum + enemy_flashes, same population);
    the old per-row AVG is dropped (catalog divides).
  * match-grain clan fallback is a deterministic ROW_NUMBER over
    int_player_round_identity (clan_tick DESC, clan_name ASC) — never a bare
    tick-argmax name pick (DD17).

Dim access deviation (documented): the card's "dim_players / dim_team /
dim_team_rank_asof (platform_pg ATTACH, reused dims)" is implemented via the
gold_v2 platform_pg_dim_* mirror models (platform_pg READ_ONLY ATTACH, faithful
subsets of dim_players.py / dim_team.py / agent_team_rank_asof.py). A direct
ref to the legacy dim models would pull them into the v2 driver's
+tag:gold_v2 ancestor selection and rebuild them into the FROZEN
warehouse/gold/ prefix. See platform_pg_dim_players.py header.

Physical target: warehouse/gold_v2/fact_player_round on the explicit OVH
bucket (DD18) via gold_v2_delta_path() + get_storage_options().
"""

import os

from gold_pipeline.buy_type import (
    opposing_side_id_sql,
    own_buy_type_or_unknown_sql,
    own_side_id_sql,
    team_round_buy_type_join_sql,
    team_round_own_buy_type_cte,
)
from gold_pipeline.delta_writer import get_storage_options, relation_to_arrow, write_gold_delta
from gold_pipeline.duckdb_paths import gold_v2_delta_path
from gold_pipeline.freeze_spend import start_after_purchases_sql
from gold_pipeline.model_bootstrap import registered_refs, require_window_dates
from gold_pipeline.non_players import is_round_member_sql, non_player_round_acts_sql
from gold_pipeline.round_attributes import (
    half_number_sql,
    is_pistol_round_sql,
    round_won_null_safe_sql,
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
        "FACT_PLAYER_ROUND_DELTA_PATH",
        gold_v2_delta_path("fact_player_round"),
    )
    # OVH credentials from the shared lake contract (DD18): raises LakeSettingsError
    # naming the variable when the OVH_S3_* env is absent.
    storage_options = get_storage_options()

    _refs = {
        # Shared v2 ints.
        "round_base": dbt.ref("int_round_base"),
        "kills_clean": dbt.ref("int_kills_clean"),
        "identity": dbt.ref("int_player_round_identity"),
        "players_in_round": dbt.ref("int_players_in_round"),
        "player_round_state": dbt.ref("int_player_round_state"),
        "capture_status": dbt.ref("int_round_capture_status"),
        # Silver non-players of the map:
        # dropped from the passive roster branch, and from the event actors in
        # a round where they do not act (gold_pipeline/non_players.py).
        "map_non_players": dbt.ref("int_map_non_players"),
        # Team-round state for the C3 buy type of the player's team and of the
        # opposing team (fact_team_round cannot be ref'd: it refs this model).
        "team_round_state": dbt.ref("int_team_round_state"),
        # Mart-local scoped ints (card §2 — silver scoped reads no shared int
        # covers; every one follows the int rules: window predicate in the
        # first CTE + int_run_scope round-key join).
        "damage_scoped": dbt.ref("int_player_round_damage_events_scoped"),
        "flash_scoped": dbt.ref("int_player_round_flash_events_scoped"),
        "economy_scoped": dbt.ref("int_player_round_economy_events_scoped"),
        "grenade_scoped": dbt.ref("int_player_round_grenade_events_scoped"),
        # Reused dims via the v2 platform_pg mirrors (see module docstring).
        "dim_players": dbt.ref("platform_pg_dim_players"),
        "dim_team": dbt.ref("platform_pg_dim_team"),
        "team_rank_asof": dbt.ref("platform_pg_team_rank_asof"),
    }
    # The player's side id (2 = T, 3 = CT): the same expression as the
    # player_team_id output column.
    player_side_id = "COALESCE(pis.player_team_id, pp.player_team_id)"
    sql = f"""
    WITH non_player_round_acts AS (
        -- Rounds in which a silver non-player (int_map_non_players) acts: a
        -- kill, a death, an assist, or non-zero damage dealt to or taken from
        -- ANOTHER player (gold_pipeline/non_players.py). Silver writes
        -- self-damage rows (weapon World, C4 or
        -- the coach's own pistol, often 100 damage) with a coach as attacker
        -- and victim, and flash rows, so being an event actor alone does not
        -- make a flagged id act.
        {non_player_round_acts_sql(kills="_fpr_kills_clean", damage="_fpr_damage_scoped", map_non_players="_fpr_map_non_players")}
    ),
    players_in_round AS (
        -- Round members: the event
        -- actors, plus every player who has a live player_states sample in
        -- the round and is alive WITH A WEAPON IN HAND at a live sample in ANY
        -- round of the map (a passive player has no event; a player dead at
        -- every sample of this round is alive elsewhere). A player listed
        -- only in player_event_states who is never alive and armed at a live
        -- sample of the map (coach, observer: CS2 reports a coach alive at
        -- freeze time but never with a weapon) is not a member; this replaces
        -- the earlier boundary-state union.
        -- Silver non-players: an id that
        -- silver flags is_non_player = true on the map (int_map_non_players)
        -- is not a passive member, and is an event-actor member only in a
        -- round where he acts (non_player_round_acts), so team and player
        -- death totals agree. NULL and false flag nobody; unflagged ids are
        -- unaffected.
        SELECT pir.match_id, pir.map_partition, pir.round_num, pir.player_steam_id, pir.match_date
        FROM _fpr_players_in_round AS pir
        WHERE {is_round_member_sql("pir", acts="non_player_round_acts", map_non_players="_fpr_map_non_players")}
        UNION
        SELECT i.match_id, i.map_partition, i.round_num, i.player_steam_id, i.match_date
        FROM _fpr_identity AS i
        WHERE i.has_live_sample AND i.is_armed_alive_in_live_sample_on_map
            AND NOT EXISTS (
                SELECT 1
                FROM _fpr_map_non_players AS np
                WHERE np.match_id = i.match_id
                    AND np.map_partition = i.map_partition
                    AND np.player_steam_id = i.player_steam_id
            )
    ),
    base_rounds AS (
        SELECT * FROM _fpr_round_base
    ),
    kills_clean AS (
        SELECT * FROM _fpr_kills_clean
    ),
    identity AS (
        SELECT * FROM _fpr_identity
    ),
    capture_status AS (
        SELECT * FROM _fpr_capture_status
    ),
    {team_round_own_buy_type_cte("team_round_buy_type", "_fpr_team_round_state")},
    player_profile AS (
        -- Event-role identity attributes, MAX per attribute per (round, player)
        -- (absorbs gold_player_round_stats.py:185-283). Kill branches read the
        -- ALREADY hygiene-filtered int_kills_clean (card §4 — no re-filter).
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            MAX(player_hltv_id) AS player_hltv_id,
            MAX(player_name) AS player_name,
            MAX(player_team_id) AS player_team_id,
            MAX(player_team) AS player_team,
            MAX(clan_name) AS clan_name
        FROM (
            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.killer_steam_id AS player_steam_id,
                ke.killer_hltv_id AS player_hltv_id, ke.killer_name AS player_name,
                ke.killer_team_id AS player_team_id, ke.killer_team AS player_team,
                ke.killer_clan_name AS clan_name
            FROM kills_clean AS ke

            UNION ALL

            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.victim_steam_id AS player_steam_id,
                ke.victim_hltv_id AS player_hltv_id, ke.victim_name AS player_name,
                ke.victim_team_id AS player_team_id, ke.victim_team AS player_team,
                ke.victim_clan_name AS clan_name
            FROM kills_clean AS ke

            UNION ALL

            SELECT
                ke.match_id, ke.map_partition, ke.round_num,
                ke.assister_steam_id AS player_steam_id,
                ke.assister_hltv_id AS player_hltv_id, ke.assister_name AS player_name,
                CAST(NULL AS integer) AS player_team_id,
                CAST(NULL AS varchar) AS player_team,
                CAST(NULL AS varchar) AS clan_name
            FROM kills_clean AS ke
            WHERE ke.assister_steam_id IS NOT NULL

            UNION ALL

            SELECT
                ee.match_id, ee.map_partition, ee.round_num,
                ee.player_steam_id, ee.player_hltv_id, ee.player_name,
                ee.player_team_id, ee.player_team, ee.player_clan_name AS clan_name
            FROM _fpr_economy_scoped AS ee

            UNION ALL

            SELECT
                de.match_id, de.map_partition, de.round_num,
                de.attacker_steam_id AS player_steam_id,
                de.attacker_hltv_id AS player_hltv_id, de.attacker_name AS player_name,
                de.attacker_team_id AS player_team_id, de.attacker_team AS player_team,
                de.attacker_clan_name AS clan_name
            FROM _fpr_damage_scoped AS de

            UNION ALL

            SELECT
                de.match_id, de.map_partition, de.round_num,
                de.victim_steam_id AS player_steam_id,
                de.victim_hltv_id AS player_hltv_id, de.victim_name AS player_name,
                de.victim_team_id AS player_team_id, de.victim_team AS player_team,
                de.victim_clan_name AS clan_name
            FROM _fpr_damage_scoped AS de

            UNION ALL

            SELECT
                fe.match_id, fe.map_partition, fe.round_num,
                fe.flasher_steam_id AS player_steam_id,
                fe.flasher_hltv_id AS player_hltv_id, fe.flasher_name AS player_name,
                fe.flasher_team_id AS player_team_id, fe.flasher_team AS player_team,
                fe.flasher_clan_name AS clan_name
            FROM _fpr_flash_scoped AS fe

            UNION ALL

            SELECT
                fe.match_id, fe.map_partition, fe.round_num,
                fe.flashed_steam_id AS player_steam_id,
                fe.flashed_hltv_id AS player_hltv_id, fe.flashed_name AS player_name,
                fe.flashed_team_id AS player_team_id, fe.flashed_team AS player_team,
                fe.flashed_clan_name AS clan_name
            FROM _fpr_flash_scoped AS fe
        ) AS p
        WHERE player_steam_id IS NOT NULL
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    match_clan AS (
        -- Match-grain raw-clan fallback (absorbs gold_player_round_stats.py:416-427
        -- player_match_clan, lifted back to map grain over the round-grain
        -- identity int per card §5): the clan of the round with the highest
        -- clan_tick, tie-break clan_name ASC — deterministic, DD17-compliant.
        SELECT match_id, map_partition, player_steam_id, clan_name
        FROM (
            SELECT
                i.match_id, i.map_partition, i.player_steam_id, i.clan_name,
                ROW_NUMBER() OVER (
                    PARTITION BY i.match_id, i.map_partition, i.player_steam_id
                    ORDER BY i.clan_tick DESC NULLS LAST, i.clan_name ASC
                ) AS rn
            FROM identity AS i
            WHERE i.clan_name IS NOT NULL AND TRIM(i.clan_name) <> ''
        ) AS ranked
        WHERE rn = 1
    ),
    kills_by_player AS (
        SELECT match_id, map_partition, round_num, killer_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS kills
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, killer_steam_id
    ),
    deaths_by_player AS (
        SELECT match_id, map_partition, round_num, victim_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS deaths
        FROM kills_clean
        GROUP BY match_id, map_partition, round_num, victim_steam_id
    ),
    assists_by_player AS (
        SELECT match_id, map_partition, round_num, assister_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS assists
        FROM kills_clean
        WHERE assister_steam_id IS NOT NULL
        GROUP BY match_id, map_partition, round_num, assister_steam_id
    ),
    flash_assists_by_player AS (
        -- Utility merge (absorbs gold_utility_impact.py:110-123): kills with
        -- assisted_flash = true, attributed to the assister. int_kills_clean is
        -- already hygiene-filtered, so only the assister/flag gates remain.
        SELECT match_id, map_partition, round_num, assister_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS flash_assists
        FROM kills_clean
        WHERE assister_steam_id IS NOT NULL
            AND COALESCE(assisted_flash, false) = true
        GROUP BY match_id, map_partition, round_num, assister_steam_id
    ),
    opening_kill AS (
        -- First kill of the round by tick; deterministic tie-break on
        -- kill_event_key then steam ids (gold_player_round_stats.py:303-318).
        SELECT match_id, map_partition, round_num,
            killer_steam_id AS opening_killer_steam_id,
            victim_steam_id AS opening_victim_steam_id
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY match_id, map_partition, round_num
                    ORDER BY tick ASC, kill_event_key,
                        COALESCE(CAST(killer_steam_id AS varchar), ''),
                        COALESCE(CAST(victim_steam_id AS varchar), '')
                ) AS rn
            FROM kills_clean
        ) AS ranked
        WHERE rn = 1
    ),
    trade_deaths AS (
        -- got_traded atom (gold_player_round_stats.py:319-337): the death is
        -- avenged by the victim's team killing the killer within the canonical
        -- 5s window on round_time_from_freeze_end (both non-NULL — the
        -- fact_trade NULL-round_time MNAR caveat in _crosscutting.md applies
        -- to the same pairing population here).
        SELECT
            k1.match_id, k1.map_partition, k1.round_num,
            k1.victim_steam_id AS player_steam_id,
            CAST(COUNT(*) AS BIGINT) AS times_traded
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
        GROUP BY k1.match_id, k1.map_partition, k1.round_num, k1.victim_steam_id
    ),
    damage_dealt AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.attacker_steam_id AS player_steam_id,
            CAST(SUM(CASE WHEN de.is_team_damage THEN 0 ELSE de.health_damage END) AS BIGINT) AS damage_dealt,
            CAST(SUM(CASE WHEN de.is_team_damage THEN de.health_damage ELSE 0 END) AS BIGINT) AS team_damage_dealt
        FROM _fpr_damage_scoped AS de
        WHERE de.attacker_steam_id IS NOT NULL
        GROUP BY de.match_id, de.map_partition, de.round_num, de.attacker_steam_id
    ),
    map_actor AS (
        -- Players with a kill, death, assist or dealt damage in ANY round of
        -- the map: the activity the ghost-row filter counts, over
        -- the whole map. The filter takes the player_states clan as a clan
        -- signal only for them.
        SELECT DISTINCT match_id, map_partition, player_steam_id
        FROM (
            SELECT match_id, map_partition, player_steam_id FROM kills_by_player
            UNION ALL
            SELECT match_id, map_partition, player_steam_id FROM deaths_by_player
            UNION ALL
            SELECT match_id, map_partition, player_steam_id FROM assists_by_player
            UNION ALL
            SELECT match_id, map_partition, player_steam_id
            FROM damage_dealt WHERE COALESCE(damage_dealt, 0) > 0
        ) AS acts
        WHERE player_steam_id IS NOT NULL
    ),
    damage_taken AS (
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.victim_steam_id AS player_steam_id,
            CAST(SUM(CASE WHEN COALESCE(de.is_team_damage, false) THEN 0 ELSE de.health_damage END) AS BIGINT) AS damage_taken,
            CAST(SUM(CASE WHEN COALESCE(de.is_team_damage, false) THEN de.health_damage ELSE 0 END) AS BIGINT) AS team_damage_taken
        FROM _fpr_damage_scoped AS de
        WHERE de.victim_steam_id IS NOT NULL
        GROUP BY de.match_id, de.map_partition, de.round_num, de.victim_steam_id
    ),
    grenade_damage AS (
        -- RECONCILED definition (card §8): the utility_impact form — normalized
        -- weapon class 'Grenade', EXCLUDING team damage and self damage
        -- (gold_utility_impact.py:149-170). The old player_round_stats form
        -- (including team/self) double-counted rows also in team_damage_*.
        SELECT
            de.match_id, de.map_partition, de.round_num,
            de.attacker_steam_id AS player_steam_id,
            CAST(SUM(COALESCE(de.health_damage, 0)) AS BIGINT) AS grenade_damage
        FROM _fpr_damage_scoped AS de
        WHERE de.attacker_steam_id IS NOT NULL
            AND (
                CASE
                    WHEN LENGTH(TRIM(COALESCE(de.weapon_class_name, ''))) = 0 THEN 'Unknown'
                    ELSE CONCAT(UPPER(SUBSTR(TRIM(de.weapon_class_name), 1, 1)), LOWER(SUBSTR(TRIM(de.weapon_class_name), 2)))
                END
            ) = 'Grenade'
            AND COALESCE(de.is_team_damage, false) = false
            AND (de.victim_steam_id IS NULL OR de.attacker_steam_id <> de.victim_steam_id)
        GROUP BY de.match_id, de.map_partition, de.round_num, de.attacker_steam_id
    ),
    flash_instances AS (
        SELECT DISTINCT
            fe.match_id, fe.map_partition, fe.round_num, fe.tick, fe.flasher_steam_id
        FROM _fpr_flash_scoped AS fe
        WHERE fe.flasher_steam_id IS NOT NULL
    ),
    flash_instances_agg AS (
        SELECT match_id, map_partition, round_num, flasher_steam_id AS player_steam_id, CAST(COUNT(*) AS BIGINT) AS flashes_thrown
        FROM flash_instances
        GROUP BY match_id, map_partition, round_num, flasher_steam_id
    ),
    enemy_flash_rows AS (
        -- Enemy determination (gold_player_round_stats.py:369-405 verbatim):
        -- team_id mismatch, with the trimmed team-name fallback when either id
        -- is NULL. Aggregation-internal — no join fan-out.
        SELECT
            fe.match_id, fe.map_partition, fe.round_num,
            fe.flasher_steam_id AS player_steam_id,
            fe.flash_duration_seconds,
            COALESCE(fe.flash_duration_raw, 0.0) AS flash_duration_raw
        FROM _fpr_flash_scoped AS fe
        WHERE fe.flasher_steam_id IS NOT NULL
            AND fe.flashed_steam_id IS NOT NULL
            AND (
                (fe.flasher_team_id IS NOT NULL AND fe.flashed_team_id IS NOT NULL
                    AND fe.flasher_team_id <> fe.flashed_team_id)
                OR (
                    (fe.flasher_team_id IS NULL OR fe.flashed_team_id IS NULL)
                    AND LENGTH(TRIM(COALESCE(fe.flasher_team, ''))) > 0
                    AND LENGTH(TRIM(COALESCE(fe.flashed_team, ''))) > 0
                    AND TRIM(fe.flasher_team) <> TRIM(fe.flashed_team)
                )
            )
    ),
    enemy_flash_agg AS (
        -- DD2 sum+count atoms over the same population: the count IS
        -- enemy_flashes; the raw-duration AVG of old gold_utility_impact.py:89-97
        -- is stored as the SUM atom (catalog divides).
        SELECT match_id, map_partition, round_num, player_steam_id,
            CAST(COUNT(*) AS BIGINT) AS enemy_flashes,
            SUM(flash_duration_seconds) AS enemy_flash_duration_seconds,
            SUM(flash_duration_raw) AS enemy_flash_duration_raw_seconds_sum
        FROM enemy_flash_rows
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    flash_agg AS (
        SELECT
            fi.match_id, fi.map_partition, fi.round_num, fi.player_steam_id,
            fi.flashes_thrown,
            COALESCE(ef.enemy_flashes, 0) AS enemy_flashes,
            COALESCE(ef.enemy_flash_duration_seconds, 0) AS enemy_flash_duration_seconds,
            COALESCE(ef.enemy_flash_duration_raw_seconds_sum, 0.0) AS enemy_flash_duration_raw_seconds_sum
        FROM flash_instances_agg AS fi
        LEFT JOIN enemy_flash_agg AS ef
            ON fi.match_id = ef.match_id AND fi.map_partition = ef.map_partition
            AND fi.round_num = ef.round_num AND fi.player_steam_id = ef.player_steam_id
    ),
    grenade_agg AS (
        -- Utility merge (absorbs gold_utility_impact.py:124-148): thrown counts
        -- by normalized-name classification. The classification literals are
        -- catalog-owned (policies.yaml weapon_vocabulary_n6
        -- grenade_name_classification) and mirrored here verbatim at build.
        SELECT
            match_id, map_partition, round_num, player_steam_id,
            CAST(COUNT(*) AS BIGINT) AS grenades_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%flash%' THEN 1 ELSE 0 END) AS BIGINT) AS flash_grenades_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%decoy%' THEN 1 ELSE 0 END) AS BIGINT) AS decoys_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%he grenade%' OR grenade_name_normalized LIKE '%high explosive%' THEN 1 ELSE 0 END) AS BIGINT) AS he_grenades_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%molotov%' THEN 1 ELSE 0 END) AS BIGINT) AS molotovs_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%incendiary%' THEN 1 ELSE 0 END) AS BIGINT) AS incendiary_grenades_thrown,
            CAST(SUM(CASE WHEN grenade_name_normalized LIKE '%smoke%' THEN 1 ELSE 0 END) AS BIGINT) AS smokes_thrown
        FROM (
            SELECT
                ge.match_id, ge.map_partition, ge.round_num,
                ge.thrower_steam_id AS player_steam_id,
                LOWER(TRIM(COALESCE(ge.grenade_name, 'unknown'))) AS grenade_name_normalized
            FROM _fpr_grenade_scoped AS ge
            WHERE ge.thrower_steam_id IS NOT NULL
        ) AS grenade_events_normalized
        GROUP BY match_id, map_partition, round_num, player_steam_id
    ),
    dim_players_ref AS (
        SELECT hltv_player_id, canonical_nickname
        FROM _fpr_dim_players
    ),
    dim_team_ref AS (
        -- dim_team canonical names, keyed on hltv team id (join-on-id only,
        -- never name-matching). One row per id — the LEFT JOIN cannot multiply
        -- player-round rows.
        SELECT hltv_team_id, canonical_team_name
        FROM _fpr_dim_team
    )

    SELECT
        -- Grain keys + partition/replace key.
        br.match_id, br.map_partition, br.round_num,
        pir.player_steam_id,
        br.match_date,
        -- Shared match-context block (int_round_base; _crosscutting.md).
        br.match_key,
        br.match_datetime,
        br.map_name, br.event_key, br.event_name,
        br.team1_key, br.team2_key, br.team1_name, br.team2_name,
        br.team1_hltv_id, br.team2_hltv_id,
        -- Identity attributes (DD3 policy-neutral; DD17 canonical-name dominance).
        COALESCE(pis.player_hltv_id, pp.player_hltv_id) AS player_hltv_id,
        COALESCE(
            dpr.canonical_nickname,
            pis.player_canonical_name,
            NULL
        ) AS player_canonical_name,
        pis.player_team_hltv_id,
        dt.canonical_team_name AS team_canonical_name,
        pis.player_identity_status,
        pp.player_name,
        pp.player_name AS player_raw_name,
        -- Side at the latest live tick of the round (int_player_round_identity);
        -- the event-stamp MAX of player_profile is only the
        -- fallback for a player that has no player_states row with a side.
        COALESCE(pis.player_team_id, pp.player_team_id) AS player_team_id,
        COALESCE(pis.player_side, pp.player_team) AS player_side,
        COALESCE(NULLIF(TRIM(pp.clan_name), ''), mc.clan_name) AS player_clan_name,
        -- DD4 tier bake (new at mart level): exclusive as-of bands on the team
        -- rank interval bridge; 'unranked' conflates no-snapshot/no-identity
        -- (N10, documented in policies.yaml graduated_bands.team_tier).
        COALESCE(tra.rank_tier, 'unranked') AS team_tier,
        tra.world_rank AS team_world_rank,
        -- Round context. round_won is NULL-safe (DD22): an
        -- unknown winner is NULL, never 0; fact_team_round.round_won keeps
        -- legacy ELSE-0 (documented DD22 deviation). Pistol/half are
        -- round-number arithmetic shared with fact_team_round
        -- (gold_pipeline/round_attributes.py); half 3 = overtime, no extended
        -- OT numbering.
        {round_won_null_safe_sql("br.winner_team_id", "COALESCE(pis.player_team_id, pp.player_team_id)")} AS round_won,
        {is_pistol_round_sql("br.round_num")} AS is_pistol_round,
        {half_number_sql("br.round_num")} AS half_number,
        -- C3 own_buy_type of the player's team and of the opposing
        -- team in the round (axis B; 'unknown' when no team-round row matches,
        -- never NULL). Joined on the SIDE id (team_id), never round-only.
        {own_buy_type_or_unknown_sql("obt.own_buy_type")} AS own_buy_type,
        {own_buy_type_or_unknown_sql("obt_opp.own_buy_type")} AS opponent_own_buy_type,
        -- Measures (all BIGINT additive, COALESCE 0).
        COALESCE(k.kills, 0) AS kills,
        COALESCE(d.deaths, 0) AS deaths,
        COALESCE(a.assists, 0) AS assists,
        COALESCE(dd.damage_dealt, 0) AS damage_dealt,
        COALESCE(dt2.damage_taken, 0) AS damage_taken,
        COALESCE(dd.team_damage_dealt, 0) AS team_damage_dealt,
        COALESCE(dt2.team_damage_taken, 0) AS team_damage_taken,
        COALESCE(f.flashes_thrown, 0) AS flashes_thrown,
        COALESCE(f.enemy_flashes, 0) AS enemy_flashes,
        COALESCE(f.enemy_flash_duration_seconds, 0) AS enemy_flash_duration_seconds,
        COALESCE(f.enemy_flash_duration_raw_seconds_sum, 0.0) AS enemy_flash_duration_raw_seconds_sum,
        COALESCE(g.grenade_damage, 0) AS grenade_damage,
        COALESCE(fas.flash_assists, 0) AS flash_assists,
        COALESCE(ga.grenades_thrown, 0) AS grenades_thrown,
        COALESCE(ga.flash_grenades_thrown, 0) AS flash_grenades_thrown,
        COALESCE(ga.decoys_thrown, 0) AS decoys_thrown,
        COALESCE(ga.he_grenades_thrown, 0) AS he_grenades_thrown,
        COALESCE(ga.molotovs_thrown, 0) AS molotovs_thrown,
        COALESCE(ga.incendiary_grenades_thrown, 0) AS incendiary_grenades_thrown,
        COALESCE(ga.smokes_thrown, 0) AS smokes_thrown,
        COALESCE(f.flashes_thrown, 0) + COALESCE(ga.grenades_thrown, 0) AS total_utility_actions,
        -- Flags (INTEGER 0/1, additive as sums).
        CASE WHEN k.kills IS NOT NULL THEN 1 ELSE 0 END AS has_kill,
        CASE WHEN a.assists IS NOT NULL THEN 1 ELSE 0 END AS has_assist,
        CASE WHEN d.deaths IS NULL THEN 1 ELSE 0 END AS survived,
        CASE WHEN td.times_traded IS NOT NULL THEN 1 ELSE 0 END AS got_traded,
        -- KAST composition (policies.yaml kast_definition — DQ-enforced).
        CASE
            WHEN k.kills IS NOT NULL
                OR a.assists IS NOT NULL
                OR d.deaths IS NULL
                OR td.times_traded IS NOT NULL
                THEN 1
            ELSE 0
        END AS kast_round,
        CASE WHEN ok.opening_killer_steam_id = pir.player_steam_id THEN 1 ELSE 0 END AS opening_kill,
        CASE WHEN ok.opening_victim_steam_id = pir.player_steam_id THEN 1 ELSE 0 END AS opening_death,
        -- N3: multikill derived ONCE at this grain; team views count classes.
        CASE
            WHEN COALESCE(k.kills, 0) >= 5 THEN '5k'
            WHEN COALESCE(k.kills, 0) = 4 THEN '4k'
            WHEN COALESCE(k.kills, 0) = 3 THEN '3k'
            WHEN COALESCE(k.kills, 0) = 2 THEN '2k'
            WHEN COALESCE(k.kills, 0) = 1 THEN '1k'
            ELSE '0k'
        END AS multikill_class,
        -- Round-boundary state (int_player_round_state is EXACT-ONLY; rounds
        -- without capture emit no row there, so the source labels are derived
        -- here via the capture verdict — old gold_player_round_stats.py:136-184
        -- semantics reproduced at the roster join).
        prs.start_money, prs.start_equipment_value,
        prs.end_money, prs.end_equipment_value,
        -- A round-1 freeze start below the start money was recorded
        -- after this player's purchases (late demo start): no spend.
        CASE WHEN prs.freeze_start_event_id IS NOT NULL AND prs.freeze_end_event_id IS NOT NULL
             AND NOT {start_after_purchases_sql("pir.round_num", "prs.freeze_start_money", "1")}
             THEN CAST(prs.freeze_start_money - prs.freeze_end_money AS BIGINT)
             ELSE CAST(NULL AS BIGINT) END AS freeze_spend,
        prs.is_alive_end,
        rcs.event_state_capture_status,
        CASE
            WHEN prs.player_steam_id IS NOT NULL THEN prs.start_state_source
            WHEN rcs.has_player_event_states = true THEN 'player_event_states.round_start_missing'
            ELSE 'unavailable'
        END AS start_state_source,
        CASE
            WHEN prs.player_steam_id IS NOT NULL THEN prs.end_state_source
            WHEN rcs.has_player_event_states = true THEN 'player_event_states.round_end_missing'
            ELSE 'unavailable'
        END AS end_state_source,
        prs.start_state_event_id, prs.end_state_event_id,
        prs.start_state_tick, prs.end_state_tick,
        prs.start_state_tick_delta, prs.end_state_tick_delta
    FROM players_in_round AS pir
    INNER JOIN base_rounds AS br
        ON pir.match_id = br.match_id AND pir.map_partition = br.map_partition AND pir.round_num = br.round_num
    INNER JOIN capture_status AS rcs
        ON pir.match_id = rcs.match_id AND pir.map_partition = rcs.map_partition
        AND pir.round_num = rcs.round_num
    LEFT JOIN _fpr_player_round_state AS prs
        ON pir.match_id = prs.match_id AND pir.map_partition = prs.map_partition
        AND pir.round_num = prs.round_num AND pir.player_steam_id = prs.player_steam_id
    LEFT JOIN player_profile AS pp
        ON pir.match_id = pp.match_id AND pir.map_partition = pp.map_partition
        AND pir.round_num = pp.round_num AND pir.player_steam_id = pp.player_steam_id
    LEFT JOIN identity AS pis
        ON pir.match_id = pis.match_id AND pir.map_partition = pis.map_partition
        AND pir.round_num = pis.round_num AND pir.player_steam_id = pis.player_steam_id
    LEFT JOIN kills_by_player AS k
        ON pir.match_id = k.match_id AND pir.map_partition = k.map_partition
        AND pir.round_num = k.round_num AND pir.player_steam_id = k.player_steam_id
    LEFT JOIN deaths_by_player AS d
        ON pir.match_id = d.match_id AND pir.map_partition = d.map_partition
        AND pir.round_num = d.round_num AND pir.player_steam_id = d.player_steam_id
    LEFT JOIN assists_by_player AS a
        ON pir.match_id = a.match_id AND pir.map_partition = a.map_partition
        AND pir.round_num = a.round_num AND pir.player_steam_id = a.player_steam_id
    LEFT JOIN flash_assists_by_player AS fas
        ON pir.match_id = fas.match_id AND pir.map_partition = fas.map_partition
        AND pir.round_num = fas.round_num AND pir.player_steam_id = fas.player_steam_id
    LEFT JOIN opening_kill AS ok
        ON pir.match_id = ok.match_id AND pir.map_partition = ok.map_partition AND pir.round_num = ok.round_num
    LEFT JOIN trade_deaths AS td
        ON pir.match_id = td.match_id AND pir.map_partition = td.map_partition
        AND pir.round_num = td.round_num AND pir.player_steam_id = td.player_steam_id
    LEFT JOIN damage_dealt AS dd
        ON pir.match_id = dd.match_id AND pir.map_partition = dd.map_partition
        AND pir.round_num = dd.round_num AND pir.player_steam_id = dd.player_steam_id
    LEFT JOIN damage_taken AS dt2
        ON pir.match_id = dt2.match_id AND pir.map_partition = dt2.map_partition
        AND pir.round_num = dt2.round_num AND pir.player_steam_id = dt2.player_steam_id
    LEFT JOIN flash_agg AS f
        ON pir.match_id = f.match_id AND pir.map_partition = f.map_partition
        AND pir.round_num = f.round_num AND pir.player_steam_id = f.player_steam_id
    LEFT JOIN grenade_damage AS g
        ON pir.match_id = g.match_id AND pir.map_partition = g.map_partition
        AND pir.round_num = g.round_num AND pir.player_steam_id = g.player_steam_id
    LEFT JOIN grenade_agg AS ga
        ON pir.match_id = ga.match_id AND pir.map_partition = ga.map_partition
        AND pir.round_num = ga.round_num AND pir.player_steam_id = ga.player_steam_id
    LEFT JOIN map_actor AS ma
        ON pir.match_id = ma.match_id AND pir.map_partition = ma.map_partition
        AND pir.player_steam_id = ma.player_steam_id
    LEFT JOIN match_clan AS mc
        ON pir.match_id = mc.match_id AND pir.map_partition = mc.map_partition
        AND pir.player_steam_id = mc.player_steam_id
    LEFT JOIN dim_players_ref AS dpr
        ON COALESCE(pis.player_hltv_id, pp.player_hltv_id) = dpr.hltv_player_id
    LEFT JOIN dim_team_ref AS dt
        ON pis.player_team_hltv_id = dt.hltv_team_id
    LEFT JOIN _fpr_team_rank_asof AS tra
        ON pis.player_team_hltv_id = tra.hltv_team_id
        AND tra.valid_from <= br.match_date
        AND br.match_date < tra.valid_to
    {team_round_buy_type_join_sql("team_round_buy_type", "obt", "br", own_side_id_sql(player_side_id))}
    {team_round_buy_type_join_sql("team_round_buy_type", "obt_opp", "br", opposing_side_id_sql(player_side_id))}
    -- Ghost-row filter (gold_player_round_stats.py:548-560 verbatim): drop
    -- roster rows with no identity AND no activity, and rows with no team
    -- attribution and no clan signal anywhere.
    WHERE NOT (
        COALESCE(pis.player_hltv_id, pp.player_hltv_id) IS NULL
        -- The clan signal is the player_profile clan (event rows) or,
        -- for a player who kills, dies, assists or deals damage in another round
        -- of the map, the player_states clan: a passive round of an unresolved
        -- active player stays; a player who never acts on the map (a stand-in
        -- that stands armed at one spot, an idle bot) is a ghost whatever his clan.
        AND TRIM(COALESCE(
            NULLIF(TRIM(pp.clan_name), ''),
            CASE WHEN ma.player_steam_id IS NOT NULL THEN mc.clan_name END,
            ''
        )) = ''
        AND COALESCE(k.kills, 0) = 0
        AND COALESCE(d.deaths, 0) = 0
        AND COALESCE(a.assists, 0) = 0
        AND COALESCE(dd.damage_dealt, 0) = 0
    )
    AND NOT (
        COALESCE(pis.player_team_id, pp.player_team_id) IS NULL
        AND TRIM(COALESCE(pp.clan_name, '')) = ''
        AND TRIM(COALESCE(mc.clan_name, '')) = ''
    )
    """

    with registered_refs(con, "_fpr_", _refs):
        arrow_table = relation_to_arrow(con.sql(sql))
        print(
            f"[fact_player_round] Window {window_start}..{window_end}: "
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
            model_name="fact_player_round",
        )

    return arrow_table
