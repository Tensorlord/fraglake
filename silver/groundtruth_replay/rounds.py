"""Round-level checks: tally against the HLTV BO1 score, empty rows, rows before the live start, partitions."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml

from .session import ReadOnlySession

# Category of later-round attempts on split-demo maps: reported next to the others, but allowed (not a failing map).
SPLIT_DEMO_CATEGORY = "split_demo_aborted_instance"
PARTITION_MIN = 1
PARTITION_MAX = 5

# Spec: "rows with no winner, no end tick and a 0-0 score" are empty round rows.
_EMPTY_ROUND = (
    "(coalesce(winner_team_id, 0) = 0 AND coalesce(end_tick, 0) <= 0 "
    "AND coalesce(ct_score, 0) = 0 AND coalesce(t_score, 0) = 0)"
)


# A round silver reconstructed for a missing round whose winner the neighbouring scores do not
# determine (round numbering R4): no winner, no scores, no end tick, winner_source 'undetermined'.
# It is legitimate only on a map flagged incomplete for that reason.
_MISSING_ROUND = (
    "(winner_source = 'undetermined' AND winner_team_id IS NULL AND end_tick IS NULL "
    "AND ct_score IS NULL AND t_score IS NULL)"
)
_FLAGGED_UNDETERMINED = (
    "(coalesce(map_incomplete, false) AND coalesce(map_incomplete_reason, '') LIKE '%winner_undetermined%')"
)
_ALLOWED_MISSING_ROUND = f"({_MISSING_ROUND} AND {_FLAGGED_UNDETERMINED})"


class ExceptionFileError(ValueError):
    """The documented tally exception file is malformed."""


def load_tally_exceptions(path: Optional[str]) -> List[Dict[str, Any]]:
    """Read the documented list of maps allowed to differ from the HLTV score."""

    if path is None:
        return []
    document = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(document, dict) or not isinstance(document.get("maps"), list):
        raise ExceptionFileError(f"{path}: expected a mapping with a 'maps' list")
    seen = set()
    maps: List[Dict[str, Any]] = []
    for entry in document["maps"]:
        if not isinstance(entry, dict):
            raise ExceptionFileError(f"{path}: every entry must be a mapping")
        match_id, partition, reason = entry.get("match_id"), entry.get("map_partition"), entry.get("reason")
        if (
            isinstance(match_id, bool)
            or not isinstance(match_id, int)
            or isinstance(partition, bool)
            or not isinstance(partition, int)
        ):
            raise ExceptionFileError(f"{path}: match_id and map_partition must be integers in {entry!r}")
        if not isinstance(reason, str) or not reason.strip():
            raise ExceptionFileError(f"{path}: map {match_id}/{partition} has no reason")
        if (match_id, partition) in seen:
            raise ExceptionFileError(f"{path}: map {match_id}/{partition} is listed twice")
        seen.add((match_id, partition))
        maps.append({"match_id": match_id, "map_partition": partition, "reason": reason.strip()})
    return sorted(maps, key=lambda item: (item["match_id"], item["map_partition"]))


def _map_list(rows: List[tuple]) -> List[List[int]]:
    return [[int(row[0]), int(row[1])] for row in rows]


def run_empty_rounds(session: ReadOnlySession) -> Dict[str, Any]:
    """Maps with an empty round row, counted over every map in round_events.

    Unlike the other checks this one does not leave out maps listed in dq_rejected_maps: the epic
    acceptance is zero maps with empty round rows in silver, rejected maps included (a rejected map
    is still a map in the table). The rejected share is reported separately.

    A round silver reconstructed for a missing round whose winner the neighbouring scores do not
    determine (spec, round numbering: the winner is set only when the neighbouring scores determine it,
    otherwise the map is flagged incomplete) has no winner, end tick or score too, but it is not an
    empty bronze row. It is counted apart (``undetermined_missing_round_*``) and allowed only on a map
    flagged incomplete for that reason; the same row on any other map is an empty round row.
    """

    session.execute(
        f"CREATE OR REPLACE TEMP TABLE gt_empty_round AS SELECT * FROM round_events "
        f"WHERE {_EMPTY_ROUND} AND NOT {_ALLOWED_MISSING_ROUND}"
    )
    session.execute(
        f"CREATE OR REPLACE TEMP TABLE gt_missing_round AS SELECT * FROM round_events WHERE {_ALLOWED_MISSING_ROUND}"
    )
    maps = session.rows(
        "SELECT DISTINCT match_id, map_partition FROM gt_empty_round ORDER BY match_id, map_partition"
    )
    rejected = session.rows(
        "SELECT DISTINCT match_id, map_partition FROM gt_empty_round SEMI JOIN gt_rej USING (match_id, map_partition) "
        "ORDER BY match_id, map_partition"
    )
    return {
        "empty_round_rows": int(session.scalar("SELECT count(*) FROM gt_empty_round")),
        "empty_round_maps": len(maps),
        "empty_round_maps_usable": len(maps) - len(rejected),
        "empty_round_maps_rejected": len(rejected),
        "maps": _map_list(maps),
        "rejected_maps": _map_list(rejected),
        "undetermined_missing_round_rows": int(session.scalar("SELECT count(*) FROM gt_missing_round")),
        "undetermined_missing_round_maps": _map_list(
            session.rows("SELECT DISTINCT match_id, map_partition FROM gt_missing_round ORDER BY 1, 2")
        ),
        "still_in_progress_rows": int(
            session.scalar("SELECT count(*) FROM round_events WHERE round_end_reason_name = 'StillInProgress'")
        ),
    }


def run_tally(session: ReadOnlySession, exceptions: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Round tally of every usable map against the server score, and of BO1 maps against HLTV.

    Server score check (all maps): walking the decided rounds in order, round numbers are
    consecutive and each round adds exactly one point to the side named by the winner column, the
    two scores being exchanged at a side swap. A gap (an empty row left a hole, a round is missing) or
    a point that does not follow the winner is a break. HLTV check (BO1 maps): the last decided
    round's score and the number of decided rounds equal the HLTV map score. The two silver score
    columns belong to the sides, so scores are compared as unordered pairs.

    A reconstructed round with an undetermined winner (allowed on a map flagged incomplete for that
    reason) is an unknown, not a hole and not a point: it counts as a decided round for the HLTV round
    count, is skipped in the progression, and the next decided row must raise the score sum by the
    number of skipped rounds plus one with neither team losing points.
    """

    session.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE gt_progression AS
        WITH marked AS (
            SELECT *, {_ALLOWED_MISSING_ROUND} AS is_missing,
                   sum(({_ALLOWED_MISSING_ROUND})::INTEGER) OVER (
                       PARTITION BY match_id, map_partition ORDER BY round_num ROWS UNBOUNDED PRECEDING) AS cum_missing
            FROM gt_round),
        decided AS (SELECT * FROM marked WHERE NOT {_EMPTY_ROUND} AND NOT is_missing),
        stepped AS (
            SELECT *, lag(ct_score, 1, 0) OVER w AS prev_ct, lag(t_score, 1, 0) OVER w AS prev_t,
                   lag(round_num, 1, 0) OVER w AS prev_round,
                   cum_missing - lag(cum_missing, 1, 0) OVER w AS skipped
            FROM decided WINDOW w AS (PARTITION BY match_id, map_partition ORDER BY round_num))
        SELECT match_id, map_partition,
               round_num <> prev_round + 1 + skipped AS has_gap,
               CASE WHEN skipped = 0 THEN
                   NOT ((ct_score = prev_ct + (winner_team_id = 3)::INTEGER AND t_score = prev_t + (winner_team_id = 2)::INTEGER)
                     OR (ct_score = prev_t + (winner_team_id = 3)::INTEGER AND t_score = prev_ct + (winner_team_id = 2)::INTEGER))
               ELSE
                   -- undetermined rounds skipped: the score sum rises by skipped + 1 and neither team loses points
                   NOT (ct_score + t_score = prev_ct + prev_t + skipped + 1
                        AND ((ct_score >= prev_ct AND t_score >= prev_t) OR (ct_score >= prev_t AND t_score >= prev_ct)))
               END AS score_break
        FROM stepped
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_progression_break AS
        SELECT match_id, map_partition, bool_or(has_gap) AS has_gap, bool_or(score_break) AS score_break
        FROM gt_progression GROUP BY ALL HAVING bool_or(has_gap) OR bool_or(score_break)
        """
    )
    session.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE gt_tally AS
        WITH decided AS (SELECT * FROM gt_round WHERE NOT {_EMPTY_ROUND} AND NOT {_ALLOWED_MISSING_ROUND}),
        last_row AS (
            SELECT * FROM decided
            QUALIFY row_number() OVER (PARTITION BY match_id, map_partition ORDER BY round_num DESC) = 1),
        counts AS (SELECT match_id, map_partition, count(*) AS decided_rows FROM gt_round
                   WHERE NOT {_EMPTY_ROUND} OR {_ALLOWED_MISSING_ROUND} GROUP BY ALL)
        SELECT m.match_id, m.map_partition,
               greatest(l.ct_score, l.t_score) AS server_hi, least(l.ct_score, l.t_score) AS server_lo,
               c.decided_rows,
               greatest(h.team1_score, h.team2_score) AS hltv_hi, least(h.team1_score, h.team2_score) AS hltv_lo
        FROM (SELECT DISTINCT match_id, map_partition FROM gt_round) m
        JOIN hltv_matches h ON h.hltv_match_id = m.match_id
        LEFT JOIN last_row l USING (match_id, map_partition)
        LEFT JOIN counts c USING (match_id, map_partition)
        WHERE h.best_of = 1 AND h.team1_score IS NOT NULL AND h.team2_score IS NOT NULL
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_tally_mismatch AS
        SELECT * FROM gt_tally
        WHERE server_hi IS DISTINCT FROM hltv_hi OR server_lo IS DISTINCT FROM hltv_lo
           OR decided_rows IS DISTINCT FROM hltv_hi + hltv_lo
        """
    )
    session.execute(
        """
        CREATE OR REPLACE TEMP TABLE gt_tally_union AS
        SELECT m.match_id, m.map_partition,
               coalesce(p.has_gap, false) AS has_gap, coalesce(p.score_break, false) AS score_break,
               (h.match_id IS NOT NULL) AS hltv_mismatch,
               h.server_hi, h.server_lo, h.decided_rows, h.hltv_hi, h.hltv_lo
        FROM (SELECT match_id, map_partition FROM gt_progression_break
              UNION SELECT match_id, map_partition FROM gt_tally_mismatch) m
        LEFT JOIN gt_progression_break p USING (match_id, map_partition)
        LEFT JOIN gt_tally_mismatch h USING (match_id, map_partition)
        """
    )
    documented = {(item["match_id"], item["map_partition"]) for item in exceptions}
    mismatches = session.rows(
        "SELECT match_id, map_partition, has_gap, score_break, hltv_mismatch, server_hi, server_lo, "
        "decided_rows, hltv_hi, hltv_lo FROM gt_tally_union ORDER BY match_id, map_partition"
    )
    undocumented = [row for row in mismatches if (int(row[0]), int(row[1])) not in documented]
    mismatched_keys = {(int(row[0]), int(row[1])) for row in mismatches}
    checked_keys = {
        (int(row[0]), int(row[1])) for row in session.rows("SELECT DISTINCT match_id, map_partition FROM gt_round")
    }
    stale = sorted((documented & checked_keys) - mismatched_keys)
    return {
        "maps_checked_for_server_score": len(checked_keys),
        "bo1_maps_compared": int(session.scalar("SELECT count(*) FROM gt_tally")),
        "progression_break_maps": int(session.scalar("SELECT count(*) FROM gt_progression_break")),
        "progression_round_gap_maps": int(session.scalar("SELECT count(*) FROM gt_progression_break WHERE has_gap")),
        "progression_score_break_maps": int(
            session.scalar("SELECT count(*) FROM gt_progression_break WHERE score_break")
        ),
        "hltv_mismatch_maps": int(session.scalar("SELECT count(*) FROM gt_tally_mismatch")),
        "mismatch_maps": len(mismatches),
        "documented_mismatch_maps": len(mismatches) - len(undocumented),
        "undocumented_mismatch_maps": len(undocumented),
        "undocumented": [
            {
                "match_id": int(row[0]),
                "map_partition": int(row[1]),
                "round_gap": bool(row[2]),
                "score_break": bool(row[3]),
                "hltv_mismatch": bool(row[4]),
                "server_score": [int(row[5]), int(row[6])] if row[4] and row[5] is not None else None,
                "decided_rows": int(row[7]) if row[4] and row[7] is not None else None,
                "hltv_score": [int(row[8]), int(row[9])] if row[4] else None,
            }
            for row in undocumented
        ],
        "documented_exceptions": len(documented),
        "documented_exceptions_now_matching": [list(key) for key in stale],
    }


def run_prelive(session: ReadOnlySession, tables: Tuple[str, ...]) -> Dict[str, Any]:
    """Event rows placed before the live start of their map, per silver event table.

    A row is before the live start when it has no round (warm-up, round 0), lies in the final
    instance of its round before the round start or at or before the last backup-restore burst, or
    lies in an earlier instance of round 1 or in an instance older than the live start of round 1.
    Earlier instances of any round that start after the live start (spec: rows earlier than the live
    start are pre-live) are aborted mid-match attempts and are allowed (HLTV counts them), round 1
    included. A map whose round 1 has no start tick (silver found no live start: the first rounds are
    missing from bronze) has nothing for an instance to precede, so its non-final instances are not
    judged; the map is listed as ``maps_without_live_start`` instead (warm-up rows and rows of a
    final instance still count). On tick-base-reset maps, all non-final instances (any round, round 1 too: the parser
    restarts the round numbering in part two) are allowed because ticks from separate demo parts
    cannot be compared; these are reported separately. The
    audit definition (tick before the start tick of the round row,
    aborted attempts included) is reported next to it for comparison with the silver audit.
    """

    per_table: Dict[str, Any] = {}
    union_parts: List[str] = []
    for table in tables:
        marked = f"gt_placed_{table}"
        session.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE {marked} AS
            SELECT e.match_id, e.map_partition, e.round_num,
                   CASE
                       WHEN e.round_num <= 0 OR r.match_id IS NULL OR e.round_start_tick IS NULL THEN 'unscoped'
                       WHEN e.round_start_tick = r.start_tick THEN
                           CASE WHEN e.tick < r.start_tick THEN 'before_round_start'
                                WHEN bu.last_burst IS NOT NULL AND e.tick <= bu.last_burst THEN 'before_restore'
                           END
                       WHEN coalesce(m.tick_base_reset, false) THEN '{SPLIT_DEMO_CATEGORY}'
                       WHEN r1.r1_start IS NULL OR e.round_start_tick >= r1.r1_start THEN NULL
                       ELSE 'voided_instance'
                   END AS category,
                   coalesce(e.tick < r.start_tick, false) AS audit_before_start
            FROM {table} e
            ANTI JOIN gt_rej USING (match_id, map_partition)
            LEFT JOIN gt_round r USING (match_id, map_partition, round_num)
            LEFT JOIN gt_r1 r1 USING (match_id, map_partition)
            LEFT JOIN match_metadata m USING (match_id, map_partition)
            LEFT JOIN gt_burst_inst bu
              ON bu.match_id = e.match_id AND bu.map_partition = e.map_partition
             AND bu.round_num = e.round_num AND bu.round_start_tick = e.round_start_tick
            """
        )
        categories = session.rows(
            f"SELECT category, count(*) AS row_count, count(DISTINCT (match_id, map_partition)) AS map_count "
            f"FROM {marked} WHERE category IS NOT NULL GROUP BY category ORDER BY category"
        )
        audit = session.rows(
            f"SELECT (round_num = 1) AS round_one, count(*) AS row_count, "
            f"count(DISTINCT (match_id, map_partition)) AS map_count "
            f"FROM {marked} WHERE audit_before_start GROUP BY ALL ORDER BY 1 DESC"
        )
        per_table[table] = {
            "rows_by_category": {row[0]: int(row[1]) for row in categories},
            "maps_by_category": {row[0]: int(row[2]) for row in categories},
            "audit_definition": {
                ("round_1" if row[0] else "later_rounds"): {"rows": int(row[1]), "maps": int(row[2])}
                for row in audit
            },
        }
        union_parts.append(
            f"SELECT match_id, map_partition FROM {marked} "
            f"WHERE category IS NOT NULL AND category <> '{SPLIT_DEMO_CATEGORY}'"
        )
    session.execute("CREATE OR REPLACE TEMP TABLE gt_prelive_maps AS " + " UNION ".join(union_parts))
    maps = session.rows("SELECT match_id, map_partition FROM gt_prelive_maps ORDER BY match_id, map_partition")
    no_live_start = session.rows(
        "SELECT DISTINCT match_id, map_partition FROM gt_round "
        "ANTI JOIN (SELECT match_id, map_partition FROM gt_r1 WHERE r1_start IS NOT NULL) "
        "USING (match_id, map_partition) ORDER BY match_id, map_partition"
    )
    return {
        "prelive_row_maps": len(maps),
        "tables": per_table,
        "maps": _map_list(maps),
        "maps_without_live_start": _map_list(no_live_start),
    }


def run_partitions(session: ReadOnlySession) -> Dict[str, Any]:
    """Maps whose partition is outside 1..5 in any silver table that carries one of the checked tables."""

    out_of_range: Dict[str, int] = {}
    keys: List[str] = []
    for table in ("round_events", "kill_events", "match_metadata"):
        count = int(
            session.scalar(
                f"SELECT count(*) FROM (SELECT DISTINCT match_id, map_partition FROM {table} "
                f"WHERE map_partition IS NULL OR map_partition NOT BETWEEN {PARTITION_MIN} AND {PARTITION_MAX})"
            )
        )
        out_of_range[table] = count
        keys.append(
            f"SELECT match_id, map_partition FROM {table} "
            f"WHERE map_partition IS NULL OR map_partition NOT BETWEEN {PARTITION_MIN} AND {PARTITION_MAX}"
        )
    maps = session.rows(
        "SELECT DISTINCT match_id, map_partition FROM (" + " UNION ALL ".join(keys) + ") ORDER BY 1, 2"
    )
    missing_metadata = int(
        session.scalar(
            "SELECT count(*) FROM (SELECT DISTINCT match_id, map_partition FROM gt_round) r "
            "ANTI JOIN (SELECT DISTINCT match_id, map_partition FROM match_metadata) m "
            "USING (match_id, map_partition)"
        )
    )
    return {
        "partition_out_of_range_maps": len(maps),
        "out_of_range_maps_by_table": out_of_range,
        "round_maps_without_matching_match_metadata": missing_metadata,
        "maps": _map_list(maps),
    }
