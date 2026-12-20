"""Per player-map kills and deaths of silver against the HLTV scoreboard.

The extraction rules are the ones established in a separate task (research notes
``groundtruth-round-resets.md`` section 4 and ``hltv-round-history-check.md``):

* ``rec``          the recommended rule: kills of the final RoundStart instance of every round plus
                   the aborted mid-match instances after the live start of round 1, rows after the
                   last backup-restore burst of the instance only, last death per victim per
                   instance, round-1 knife rows dropped. No upper window bound (98.09 %).
* ``rec_windowed`` the same with the window ending at the next instance or round start (97.99 %).
* ``as_is``        every kill row of the usable maps, no extraction (diagnostic: how much silver does
                   on its own).

Kills are enemy kills (not suicide, not team kill). Deaths are every death except a self-inflicted
World death with a killer id. A player-map is compared when HLTV lists exactly ten players with
parsable K-D, the map names agree and each HLTV player maps to exactly one silver steam id.
Maps whose rounds carry ``map_incomplete`` (the demo stops before the final score, so the scoreboard
holds kills silver cannot have) are left out of the eligible maps and counted separately.
"""

from __future__ import annotations

from typing import Any, Dict, List

from .session import ReadOnlySession

GATE_RULE = "rec"
RULES = ("rec", "rec_windowed", "as_is")

_WINDOW_NONE = "true"
_WINDOW_NEXT_START = (
    "(CASE WHEN k.final_inst THEN (k.next_start IS NULL OR k.tick < k.next_start) "
    "ELSE (i.next_inst IS NULL OR k.tick < i.next_inst) END)"
)


def _build_eligible_player_maps(session: ReadOnlySession) -> None:
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_hltv AS
        SELECT match_hltv_id AS match_id, map_order AS map_partition, lower(map_name) AS map_name,
               player_hltv_id AS hltv_id,
               try_cast(split_part(kd, '-', 1) AS INTEGER) AS h_k,
               try_cast(split_part(kd, '-', 2) AS INTEGER) AS h_d
        FROM hltv_player_map_performances
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_players AS
        SELECT DISTINCT match_id, map_partition, killer_steam_id AS steam_id
        FROM gt_kill
        WHERE killer_steam_id IS NOT NULL AND killer_steam_id <> coalesce(victim_steam_id, -1)
        UNION
        SELECT DISTINCT match_id, map_partition, victim_steam_id
        FROM gt_kill WHERE victim_steam_id IS NOT NULL
        """
    )
    # The silver-stamped HLTV id of a steam id on a map is the one stamped most often on the kill
    # rows of that map (ties: lowest id); the global steam identity table fills the gaps.
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_sid AS
        SELECT match_id, map_partition, steam_id,
               list(hltv_id ORDER BY n DESC, hltv_id)[1] AS hltv_id
        FROM (SELECT match_id, map_partition, steam_id, hltv_id, count(*) AS n
              FROM (SELECT match_id, map_partition, killer_steam_id AS steam_id, killer_hltv_id AS hltv_id FROM gt_kill
                    UNION ALL
                    SELECT match_id, map_partition, victim_steam_id, victim_hltv_id FROM gt_kill)
              WHERE steam_id IS NOT NULL AND hltv_id IS NOT NULL AND hltv_id > 0
              GROUP BY ALL)
        GROUP BY ALL
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_pmap AS
        SELECT p.match_id, p.map_partition, p.steam_id, coalesce(s.hltv_id, g.hltv_player_id) AS hltv_id
        FROM gt_players p
        LEFT JOIN gt_sid s USING (match_id, map_partition, steam_id)
        LEFT JOIN hltv_steam_identities g ON g.steam_id_64 = p.steam_id AND g.hltv_player_id > 0
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_hm AS
        SELECT match_id, map_partition, count(*) AS n, count(DISTINCT hltv_id) AS nd,
               bool_and(h_k IS NOT NULL AND h_d IS NOT NULL) AS kd_ok, min(map_name) AS map_name
        FROM gt_hltv GROUP BY ALL
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_jm AS
        SELECT h.match_id, h.map_partition, h.hltv_id, h.h_k, h.h_d, p.steam_id
        FROM gt_hltv h
        LEFT JOIN (SELECT * FROM gt_pmap
                   QUALIFY count(*) OVER (PARTITION BY match_id, map_partition, hltv_id) = 1) p
          USING (match_id, map_partition, hltv_id)
        """
    )
    session.execute(
        "CREATE OR REPLACE TEMP TABLE gt_mm AS "
        "SELECT DISTINCT match_id, map_partition, lower(map_name) AS map_name FROM match_metadata"
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_incomplete AS
        SELECT match_id, map_partition FROM round_events GROUP BY ALL HAVING bool_or(coalesce(map_incomplete, false))
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_elig_scoreboard AS
        SELECT DISTINCT hm.match_id, hm.map_partition
        FROM gt_hm hm
        JOIN (SELECT DISTINCT match_id, map_partition FROM gt_kill) s USING (match_id, map_partition)
        LEFT JOIN gt_mm mm USING (match_id, map_partition)
        WHERE hm.n = 10 AND hm.nd = 10 AND hm.kd_ok
          AND (mm.map_name IS NULL OR mm.map_name = hm.map_name)
          AND (hm.match_id, hm.map_partition) IN (
              SELECT (match_id, map_partition) FROM gt_jm GROUP BY ALL HAVING count(steam_id) = 10)
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_elig AS
        SELECT * FROM gt_elig_scoreboard
        WHERE (match_id, map_partition) NOT IN (SELECT (match_id, map_partition) FROM gt_incomplete)
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_player AS
        SELECT j.match_id, j.map_partition, j.steam_id, j.h_k, j.h_d
        FROM gt_jm j JOIN gt_elig USING (match_id, map_partition)
        """
    )


def _build_rule_rows(session: ReadOnlySession, rule: str) -> str:
    table = f"gt_rows_{rule}"
    if rule == "as_is":
        session.execute(f"CREATE OR REPLACE TEMP TABLE {table} AS SELECT * FROM gt_kill")
        return table
    window = _WINDOW_NONE if rule == "rec" else _WINDOW_NEXT_START
    session.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE {table} AS
        SELECT * EXCLUDE (rn) FROM (
            SELECT k.*, row_number() OVER (
                       PARTITION BY k.match_id, k.map_partition, k.round_num, k.round_start_tick, k.victim_steam_id
                       ORDER BY k.tick DESC, k.event_id DESC NULLS LAST,
                                k.killer_steam_id DESC NULLS LAST, k.weapon DESC NULLS LAST) AS rn
            FROM gt_kill k
            JOIN gt_inst i USING (match_id, map_partition, round_num, round_start_tick)
            LEFT JOIN gt_r1 USING (match_id, map_partition)
            LEFT JOIN gt_burst_inst bu USING (match_id, map_partition, round_num, round_start_tick)
            LEFT JOIN match_metadata m USING (match_id, map_partition)
            WHERE k.in_scope
              AND (k.final_inst OR (k.round_num > 1 AND (
                       coalesce(m.tick_base_reset, false) OR k.round_start_tick >= gt_r1.r1_start
                   )))
              AND k.tick >= k.round_start_tick
              AND k.tick > coalesce(bu.last_burst, -1)
              AND {window}
        ) WHERE rn = 1 AND NOT knife_r1
        """
    )
    return table


def _score_rule(session: ReadOnlySession, rows_table: str) -> Dict[str, Any]:
    result = session.rows(
        f"""
        WITH events AS (
            SELECT match_id, map_partition, killer_steam_id AS steam_id, 1 AS k, 0 AS d
            FROM {rows_table}
            WHERE killer_steam_id IS NOT NULL AND NOT is_suicide AND NOT is_team_kill
            UNION ALL
            SELECT match_id, map_partition, victim_steam_id, 0, 1
            FROM {rows_table}
            WHERE victim_steam_id IS NOT NULL
              AND NOT (killer_steam_id IS NOT NULL AND killer_steam_id = victim_steam_id
                       AND upper(coalesce(weapon, '')) = 'WORLD')
        ),
        agg AS (SELECT match_id, map_partition, steam_id, sum(k) AS k, sum(d) AS d FROM events GROUP BY ALL)
        SELECT (r.match_id IS NOT NULL) AS restore_map,
               count(*) AS player_maps,
               sum((coalesce(a.k, 0) = p.h_k)::INTEGER) AS k_exact,
               sum((coalesce(a.d, 0) = p.h_d)::INTEGER) AS d_exact,
               sum((coalesce(a.k, 0) = p.h_k AND coalesce(a.d, 0) = p.h_d)::INTEGER) AS both_exact
        FROM gt_player p
        LEFT JOIN agg a USING (match_id, map_partition, steam_id)
        LEFT JOIN gt_restore_map r USING (match_id, map_partition)
        GROUP BY ALL ORDER BY 1
        """
    )
    totals = {"player_maps": 0, "k_exact": 0, "d_exact": 0, "both_exact": 0}
    restore = {"player_maps": 0, "k_exact": 0, "d_exact": 0, "both_exact": 0}
    for is_restore, player_maps, k_exact, d_exact, both_exact in result:
        for target in ([totals, restore] if is_restore else [totals]):
            target["player_maps"] += int(player_maps)
            target["k_exact"] += int(k_exact)
            target["d_exact"] += int(d_exact)
            target["both_exact"] += int(both_exact)
    return {
        "rule": rows_table.replace("gt_rows_", ""),
        "all_maps": totals,
        "backup_restore_maps": restore,
        "duel_rows": int(session.scalar(f"SELECT count(*) FROM {rows_table}")),
    }


def run_population(session: ReadOnlySession) -> Dict[str, Any]:
    """Kills and deaths of every rule against HLTV on the eligible maps."""

    _build_eligible_player_maps(session)
    rules: List[Dict[str, Any]] = []
    for rule in RULES:
        rules.append(_score_rule(session, _build_rule_rows(session, rule)))
    return {
        "gate_rule": GATE_RULE,
        "eligible_maps": int(session.scalar("SELECT count(*) FROM gt_elig")),
        "eligible_player_maps": int(session.scalar("SELECT count(*) FROM gt_player")),
        "map_incomplete_excluded_maps": int(
            session.scalar(
                "SELECT count(*) FROM gt_elig_scoreboard "
                "WHERE (match_id, map_partition) IN (SELECT (match_id, map_partition) FROM gt_incomplete)"
            )
        ),
        "backup_restore_eligible_maps": int(
            session.scalar("SELECT count(*) FROM gt_elig JOIN gt_restore_map USING (match_id, map_partition)")
        ),
        "rules": rules,
    }
