"""Shared in-memory working tables of the replay: usable maps, round rows, kill rows with round context."""

from __future__ import annotations

from typing import Dict

from .session import ReadOnlySession

# A backup restore replays the server state and kills every player in one tick; five suicides at
# one tick mark it (groundtruth-round-resets.md section 4, step 5).
RESTORE_BURST_SIZE = 5


def prepare_base(session: ReadOnlySession) -> Dict[str, int]:
    """Build gt_rej, gt_round, gt_kill, gt_r1, gt_inst, gt_burst_inst, gt_restore_map.

    Rejected maps (dq_rejected_maps, any reason) are excluded from every check: silver states why
    they are not usable. Returns counts that describe the input.
    """

    session.execute("CREATE OR REPLACE TEMP TABLE gt_rej AS SELECT DISTINCT match_id, map_partition FROM dq_rejected_maps")

    # One row per round key. Conflicting copies resolve like the silver rule: the row whose score
    # sum equals the round number first, then the latest start, then the event id.
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_round_dedup AS
        SELECT match_id, map_partition, round_num, start_tick, end_tick, ct_score, t_score,
               winner_team_id, round_end_reason_name, winner_source, map_incomplete, map_incomplete_reason
        FROM round_events
        ANTI JOIN gt_rej USING (match_id, map_partition)
        QUALIFY row_number() OVER (
            PARTITION BY match_id, map_partition, round_num
            ORDER BY (coalesce(ct_score, 0) + coalesce(t_score, 0) = round_num) DESC,
                     start_tick DESC, event_id DESC NULLS LAST, end_tick DESC NULLS LAST,
                     ct_score DESC NULLS LAST, t_score DESC NULLS LAST) = 1
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_round AS
        SELECT *, lead(start_tick) OVER (PARTITION BY match_id, map_partition ORDER BY round_num) AS next_start
        FROM gt_round_dedup
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_kill AS
        SELECT k.match_id, k.map_partition, k.round_num, k.tick, k.event_id, k.round_start_tick,
               k.killer_steam_id, k.victim_steam_id, k.killer_hltv_id, k.victim_hltv_id,
               k.weapon, k.is_suicide, k.is_team_kill,
               (r.match_id IS NOT NULL) AS in_scope, r.start_tick, r.end_tick, r.next_start,
               (k.round_start_tick = r.start_tick) AS final_inst,
               (k.round_num = 1 AND upper(coalesce(k.weapon, '')) = 'KNIFE') AS knife_r1
        FROM kill_events k
        ANTI JOIN gt_rej USING (match_id, map_partition)
        LEFT JOIN gt_round r USING (match_id, map_partition, round_num)
        """
    )
    session.execute(
        "CREATE OR REPLACE TEMP TABLE gt_r1 AS "
        "SELECT match_id, map_partition, start_tick AS r1_start FROM gt_round WHERE round_num = 1"
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_inst AS
        SELECT match_id, map_partition, round_num, round_start_tick,
               lead(round_start_tick) OVER (
                   PARTITION BY match_id, map_partition ORDER BY round_start_tick, round_num) AS next_inst
        FROM (SELECT DISTINCT match_id, map_partition, round_num, round_start_tick FROM gt_kill WHERE in_scope)
        """
    )
    session.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE gt_burst_inst AS
        SELECT match_id, map_partition, round_num, round_start_tick, max(tick) AS last_burst
        FROM (SELECT match_id, map_partition, round_num, round_start_tick, tick
              FROM gt_kill WHERE in_scope AND is_suicide
              GROUP BY ALL HAVING count(*) >= {RESTORE_BURST_SIZE})
        GROUP BY ALL
        """
    )
    session.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE gt_restore_map AS
        SELECT DISTINCT match_id, map_partition
        FROM (SELECT match_id, map_partition, round_num, tick
              FROM gt_kill WHERE in_scope AND final_inst AND is_suicide
              GROUP BY ALL HAVING count(*) >= {RESTORE_BURST_SIZE})
        """
    )
    return {
        "rejected_maps_excluded": session.scalar("SELECT count(*) FROM gt_rej"),
        "round_rows": session.scalar("SELECT count(*) FROM gt_round"),
        "duplicate_round_keys_collapsed": session.scalar(
            "SELECT (SELECT count(*) FROM round_events ANTI JOIN gt_rej USING (match_id, map_partition)) "
            "- (SELECT count(*) FROM gt_round)"
        ),
        "usable_maps_with_kills": session.scalar(
            "SELECT count(*) FROM (SELECT DISTINCT match_id, map_partition FROM gt_kill)"
        ),
        "kill_rows": session.scalar("SELECT count(*) FROM gt_kill"),
    }
