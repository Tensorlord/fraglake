"""Round numbering repair: round numbers follow the server score.

A silver round number is the number of rounds decided so far, which is the
score sum after the round (``ct_score + t_score``). Bronze ``round_num`` drifts
from that on a small share of maps (empty rows left by joined demo parts,
rounds voided by a server restore, recordings that end early). This module
holds the rule and nothing else; ``duckdb_base_pipeline`` applies its result to
every silver table that carries ``round_num``.

The rule (investigation note ``round-numbering-and-winners.md``):

R1  An empty row (no end tick, no winner, 0-0 score) is not a round.
R2  Keep the longest chain of rows whose score columns agree with each other in
    the team frame (the score columns follow the sides, so they swap at the
    half). Rows outside the chain are stale and are not rounds either.
R3  The new round number is the score sum. ``MapNumbering.correction`` lists
    ``(old, new)`` for every source row, kept or dropped.
R4  A round without a usable row gets its winner from the neighbouring scores
    only when they determine it; otherwise its winner stays unknown and the
    map is flagged incomplete.
R5  A map is incomplete when its last score is not a legal final score or when
    a winner stays undetermined. Nothing is inferred beyond the last decided
    round.
R6  Where the winner column and the score progression disagree for a counted
    round, the score progression wins and the recorded winner is kept as a
    diagnostic (``RepairedRound.recorded_winner_team``).

Expected values for tests come from HLTV (final scores and round histories),
not from this code.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from itertools import groupby
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pyarrow as pa
from cs_platform_common.match_format import (
    FIRST_OVERTIME_SWAP_ROUND,
    FIRST_SWAP_ROUND,
    OVERTIME_SEGMENT_ROUNDS,
    is_side_swap_round,
    legal_final_score,
)

# Team codes in the bronze winner column (``enum_mappings.TEAM_MAP``).
TEAM_T = 2
TEAM_CT = 3

# Winner source labels (``winner_source`` column of silver round_events).
SOURCE_SCORE_PROGRESSION = "score_progression"
SOURCE_RECORDED_WINNER = "recorded_winner"
SOURCE_NEIGHBOUR_SCORES = "neighbour_scores"
SOURCE_UNDETERMINED = "undetermined"

# Map incomplete reasons (``map_incomplete_reason`` column).
REASON_LAST_SCORE_NOT_FINAL = "last_score_not_final"
REASON_WINNER_UNDETERMINED = "winner_undetermined"
REASON_NO_USABLE_ROUND = "no_usable_round"

# Run-global TEMP TABLES, built once per connection from bronze round_events.
ROUND_NUMBERING_MAPS_TABLE = "_round_numbering_maps"
ROUND_NUMBERING_ROUNDS_TABLE = "_round_numbering_rounds"
ROUND_NUMBERING_CORRECTION_TABLE = "_round_numbering_correction"
ROUND_NUMBERING_INSTANCES_TABLE = "_round_numbering_instances"
ROUND_NUMBERING_AFFECTED_ROUNDS_TABLE = "_round_numbering_affected_rounds"

# Columns the repair reads from bronze round_events. The clan names are optional
# (they fix the team frame when present; the schedule decides when absent).
ROUND_NUMBERING_REQUIRED_COLUMNS = (
    "match_id",
    "map_partition",
    "round_num",
    "start_tick",
    "end_tick",
    "winner_team",
    "ct_score",
    "t_score",
)
ROUND_NUMBERING_CLAN_COLUMNS = ("ct_clan_name", "t_clan_name")

# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SourceRound:
    """One deduplicated bronze round_events row."""

    round_num: int
    start_tick: Optional[int]
    end_tick: int
    winner_team: int
    ct_score: int
    t_score: int
    ct_clan_name: Optional[str] = None
    t_clan_name: Optional[str] = None


@dataclass(frozen=True)
class RepairedRound:
    """One round of the repaired map.

    ``recorded`` is True when a kept source row backs the round. Otherwise the
    round has no usable row (a missing round): ``template_round_num`` names the
    kept row that supplies the map-level columns, ``source_round_num`` the
    dropped row that stood in for the round (None when there is none).
    ``winner_team`` is a team code (2 T, 3 CT) or None while unknown;
    ``ct_score``/``t_score`` are the scores after the round in the sides of
    that round, None while unknown.
    """

    round_num: int
    recorded: bool
    template_round_num: int
    source_round_num: Optional[int]
    winner_team: Optional[int]
    ct_score: Optional[int]
    t_score: Optional[int]
    winner_source: str
    recorded_winner_team: Optional[int]
    clan_swap: bool
    backing_start_tick: Optional[int]


@dataclass(frozen=True)
class MapNumbering:
    usable: bool
    incomplete: bool
    reasons: Tuple[str, ...]
    rounds: Tuple[RepairedRound, ...]
    # (old round_num, new round_num) for every source row, kept or dropped.
    correction: Tuple[Tuple[int, int], ...]
    # Server score of the last kept row, winner first (None without a usable row).
    final_score: Optional[Tuple[int, int]]
    dropped_round_nums: Tuple[int, ...]
    # Dropped rows whose events land on a round that has a kept row of its own
    # (a phantom round start merged into the round that follows it). Dropped rows
    # that stand in for a missing round, or trail the last kept round, are not here.
    merged_round_nums: Tuple[int, ...] = ()
    # Dropped rows after the last kept row (an unfinished trailing round). Their
    # events carry the number of the last real round and are post-round rows.
    trailing_round_nums: Tuple[int, ...] = ()


# ---------------------------------------------------------------------------
# Rule helpers
# ---------------------------------------------------------------------------


def corrected_round_num_sql(
    round_expr: str = "round_num",
    ct_expr: str = "ct_score",
    t_expr: str = "t_score",
    start_expr: str = "start_tick",
) -> str:
    """SQL (DuckDB) for the round a bronze ``round_events`` row belongs to.

    Bronze labels a later round as round 1 when a demo part restarts its label or a
    restore replays a round (score sum 13, 17 on 2393448 m1, 2394502 m1), and the real
    round 1 then has no row of its own. A non-empty row labelled 1 whose score sum S
    (the scores after the round) is 2 or more is round S. Conversely the row of score
    sum 1 is round 1 whatever its label: bronze labels every round three too high on a
    demo whose first rounds sit in empty restart rows (2390145 m3: round 1 labelled 4).
    Every other row keeps its label. An empty row (0-0) has S = 0 and keeps the label, so
    it never changes a round number here. Rows without a start tick are not instances and
    keep their label.
    The round-instance registry, the round numbering source rows and the round_events
    entity all use this one expression, so they agree on which row is round S.
    """
    total = f"(COALESCE({ct_expr}, 0) + COALESCE({t_expr}, 0))"
    return (
        f"CASE WHEN {start_expr} IS NULL THEN {round_expr} "
        f"WHEN {round_expr} = 1 AND {total} >= 2 THEN {total} "
        f"WHEN {round_expr} > 1 AND {total} = 1 THEN 1 "
        f"ELSE {round_expr} END"
    )


def side_swap_parity_sql(round_expr: str) -> str:
    """SQL (DuckDB) for the number of scheduled swaps up to and including a round, mod 2.

    1 means the sides are swapped against round 1. Same schedule as
    ``is_side_swap_round`` (pinned against it in the tests).
    """
    overtime_swaps = (
        f"CASE WHEN {round_expr} >= {FIRST_OVERTIME_SWAP_ROUND} "
        f"THEN ({round_expr} - {FIRST_OVERTIME_SWAP_ROUND}) // {OVERTIME_SEGMENT_ROUNDS} + 1 "
        f"ELSE 0 END"
    )
    regulation_swap = f"CASE WHEN {round_expr} >= {FIRST_SWAP_ROUND} THEN 1 ELSE 0 END"
    return f"(({regulation_swap}) + ({overtime_swaps})) % 2"


def _swap_parity(after_round: int, through_round: int) -> int:
    """Number of scheduled swaps before rounds after_round+1 .. through_round, mod 2."""
    return sum(
        1 for k in range(after_round + 1, through_round + 1) if is_side_swap_round(k)
    ) % 2


def _is_empty(row: SourceRound) -> bool:
    return row.end_tick == 0 and row.winner_team == 0 and row.ct_score + row.t_score == 0


def _team_scores(row: SourceRound, orientation: int) -> Tuple[int, int]:
    """(team A, team B) scores of a row; orientation 0 means team A is the CT column."""
    if orientation == 0:
        return row.ct_score, row.t_score
    return row.t_score, row.ct_score


def _winner_code(team: str, orientation: int) -> int:
    """Side code of the winning team ('A' or 'B') in a round with this orientation."""
    team_a_is_ct = orientation == 0
    if team == "A":
        return TEAM_CT if team_a_is_ct else TEAM_T
    return TEAM_T if team_a_is_ct else TEAM_CT


# ---------------------------------------------------------------------------
# Score chain (R2)
# ---------------------------------------------------------------------------


def _forced_orientations(rows: Sequence[SourceRound]) -> List[Optional[int]]:
    """Orientation per row fixed by the clan names the rows carry, None when unknown."""
    counts: Counter = Counter()
    for row in rows:
        for name in (row.ct_clan_name, row.t_clan_name):
            if name:
                counts[name.strip().lower()] += 1
    top = [name for name, _ in counts.most_common(2)]
    forced: List[Optional[int]] = [None] * len(rows)
    if len(top) < 2:
        return forced
    first, second = top
    for index, row in enumerate(rows):
        ct = (row.ct_clan_name or "").strip().lower()
        t = (row.t_clan_name or "").strip().lower()
        if ct == first and t == second:
            forced[index] = 0
        elif ct == second and t == first:
            forced[index] = 1
    return forced


def _best_chain(rows: Sequence[SourceRound]) -> List[Tuple[int, int]]:
    """Longest chain of mutually consistent rows as (row index, orientation).

    Between two consecutive kept rows the score sum rises and both team scores
    do not decrease and rise by exactly the difference of the sums. Ties between
    chains of equal length: more agreements with the winner column and the side
    schedule, then the later row.
    """
    count = len(rows)
    sums = [row.ct_score + row.t_score for row in rows]
    forced = _forced_orientations(rows)

    def step_ok(prev_i: int, prev_o: int, i: int, o: int) -> bool:
        prev_a, prev_b = (0, 0) if prev_i < 0 else _team_scores(rows[prev_i], prev_o)
        prev_sum = 0 if prev_i < 0 else sums[prev_i]
        a, b = _team_scores(rows[i], o)
        da, db = a - prev_a, b - prev_b
        return da >= 0 and db >= 0 and da + db == sums[i] - prev_sum and sums[i] > prev_sum

    def agreement(prev_i: int, prev_o: int, i: int, o: int) -> int:
        prev_a, prev_b = (0, 0) if prev_i < 0 else _team_scores(rows[prev_i], prev_o)
        prev_sum = 0 if prev_i < 0 else sums[prev_i]
        a, b = _team_scores(rows[i], o)
        score = 0
        if sums[i] - prev_sum == 1:
            side_a = TEAM_CT if o == 0 else TEAM_T
            winner_side = side_a if (a - prev_a) == 1 else (TEAM_CT + TEAM_T - side_a)
            score += 1 if winner_side == rows[i].winner_team else 0
        flipped = 0 if prev_i < 0 else (prev_o ^ o)
        if prev_i < 0 or flipped == _swap_parity(prev_sum, sums[i]):
            score += 1
        return score

    best: Dict[Tuple[int, int], Tuple[Tuple[int, int], Tuple[int, int]]] = {}
    for i in range(count):
        for o in ((0, 1) if forced[i] is None else (forced[i],)):
            top: Optional[Tuple[Tuple[int, int], int, int]] = None
            for prev_i in range(-1, i):
                for prev_o in ((0,) if prev_i < 0 else (0, 1)):
                    if prev_i >= 0 and (prev_i, prev_o) not in best:
                        continue
                    if not step_ok(prev_i, prev_o, i, o):
                        continue
                    prev_score = (0, 0) if prev_i < 0 else best[(prev_i, prev_o)][0]
                    score = (
                        prev_score[0] + 1,
                        prev_score[1] + agreement(prev_i, prev_o, i, o),
                    )
                    candidate = (score, prev_i, prev_o)
                    if top is None or candidate >= top:
                        top = candidate
            if top is not None:
                best[(i, o)] = (top[0], (top[1], top[2]))
    if not best:
        return []
    end_key = max(best, key=lambda key: (best[key][0][0], best[key][0][1], key[0], key[1]))
    path: List[Tuple[int, int]] = []
    node = end_key
    while node[0] >= 0:
        path.append(node)
        node = best[node][1]
    path.reverse()
    return path


# ---------------------------------------------------------------------------
# Repair of one map
# ---------------------------------------------------------------------------


def _unusable(rows: Sequence[SourceRound]) -> MapNumbering:
    return MapNumbering(
        usable=False,
        incomplete=True,
        reasons=(REASON_NO_USABLE_ROUND,),
        rounds=(),
        correction=tuple((row.round_num, row.round_num) for row in rows),
        final_score=None,
        dropped_round_nums=(),
    )


def repair_map(source_rows: Iterable[SourceRound]) -> MapNumbering:
    """Apply R1-R6 to the deduplicated round rows of one map."""
    ordered = sorted(source_rows, key=lambda row: row.round_num)
    valid = [row for row in ordered if not _is_empty(row)]
    if not valid:
        return _unusable(ordered)
    path = _best_chain(valid)
    if not path:
        return _unusable(ordered)

    sums = [row.ct_score + row.t_score for row in valid]
    kept_old = {valid[i].round_num: (i, o) for i, o in path}

    # Dropped rows are those not in the chain: empty rows and stale rows.
    # Correction: kept row -> its score sum; the j-th dropped row after a kept
    # row (score sum s) lands on round s + j, capped at the next kept round.
    correction: List[Tuple[int, int]] = []
    dropped: List[int] = []
    merged: List[int] = []
    trailing: List[int] = []
    backing: Dict[int, int] = {}  # missing round number -> old round_num of its stand-in row
    kept_sorted = [(valid[i].round_num, sums[i]) for i, _ in path]
    run_start_sum = 0
    run_count = 0
    next_kept_index = 0
    for row in ordered:
        if row.round_num in kept_old:
            index, _ = kept_old[row.round_num]
            correction.append((row.round_num, sums[index]))
            run_start_sum = sums[index]
            run_count = 0
            next_kept_index += 1
            continue
        run_count += 1
        dropped.append(row.round_num)
        if next_kept_index < len(kept_sorted):
            gap = kept_sorted[next_kept_index][1] - run_start_sum - 1
            new_num = run_start_sum + min(run_count, gap + 1)
            if run_count <= gap:
                backing[new_num] = row.round_num
            else:
                merged.append(row.round_num)
        else:
            # Rows after the last kept round are not a round: they keep the last
            # real round's number (and are flagged post-round downstream).
            new_num = run_start_sum
            trailing.append(row.round_num)
        correction.append((row.round_num, new_num))

    rounds: List[RepairedRound] = []
    undetermined = False
    prev_a = prev_b = prev_sum = 0
    prev_orientation: Optional[int] = None
    prev_round_num: Optional[int] = None
    for index, orientation in path:
        row = valid[index]
        total = sums[index]
        a, b = _team_scores(row, orientation)
        gap_rounds = list(range(prev_sum + 1, total))
        da, db = a - prev_a, b - prev_b
        recorded_team: Optional[str] = None
        if row.winner_team in (TEAM_T, TEAM_CT):
            side_a = TEAM_CT if orientation == 0 else TEAM_T
            recorded_team = "A" if row.winner_team == side_a else "B"

        gap_team: Dict[int, Optional[str]] = {}
        gap_source: Dict[int, str] = {}
        if not gap_rounds:
            own_team: Optional[str] = "A" if da == 1 else "B"
            own_source = SOURCE_SCORE_PROGRESSION
        else:
            own_team = None
            own_source = SOURCE_NEIGHBOUR_SCORES
            if recorded_team == "A" and da >= 1:
                own_team, own_source = "A", SOURCE_RECORDED_WINNER
            elif recorded_team == "B" and db >= 1:
                own_team, own_source = "B", SOURCE_RECORDED_WINNER
            rest_a = da - (1 if own_team == "A" else 0)
            rest_b = db - (1 if own_team == "B" else 0)
            missing = gap_rounds if own_team else gap_rounds + [total]
            if rest_a == 0 or rest_b == 0:
                team = "A" if rest_b == 0 else "B"
                for number in missing:
                    gap_team[number] = team
                    gap_source[number] = SOURCE_NEIGHBOUR_SCORES
                if own_team is None:
                    own_team = team
            else:
                undetermined = True
                for number in missing:
                    gap_team[number] = None
                    gap_source[number] = SOURCE_UNDETERMINED
                if own_team is None:
                    own_source = SOURCE_UNDETERMINED

        # Rounds without a usable row, in order, with running team scores.
        running_a, running_b = prev_a, prev_b
        scores_known = True
        for number in gap_rounds:
            if prev_orientation is not None:
                gap_orientation = prev_orientation ^ _swap_parity(prev_sum, number)
                template_old = prev_round_num
                template_orientation = prev_orientation
            else:
                gap_orientation = orientation ^ _swap_parity(number, total)
                template_old = row.round_num
                template_orientation = orientation
            team = gap_team.get(number)
            if team is None:
                scores_known = False
            if team == "A":
                running_a += 1
            elif team == "B":
                running_b += 1
            if scores_known and team is not None:
                ct_score, t_score = (
                    (running_a, running_b) if gap_orientation == 0 else (running_b, running_a)
                )
            else:
                ct_score = t_score = None
            stand_in = backing.get(number)
            rounds.append(
                RepairedRound(
                    round_num=number,
                    recorded=False,
                    template_round_num=template_old,
                    source_round_num=stand_in,
                    winner_team=None if team is None else _winner_code(team, gap_orientation),
                    ct_score=ct_score,
                    t_score=t_score,
                    winner_source=gap_source.get(number, SOURCE_UNDETERMINED),
                    recorded_winner_team=_recorded_of(ordered, stand_in),
                    clan_swap=template_orientation != gap_orientation,
                    backing_start_tick=_start_tick_of(ordered, stand_in),
                )
            )

        own_winner = None if own_team is None else _winner_code(own_team, orientation)
        rounds.append(
            RepairedRound(
                round_num=total,
                recorded=True,
                template_round_num=row.round_num,
                source_round_num=row.round_num,
                winner_team=own_winner,
                ct_score=row.ct_score,
                t_score=row.t_score,
                winner_source=own_source if own_team is not None else SOURCE_UNDETERMINED,
                recorded_winner_team=row.winner_team,
                clan_swap=False,
                backing_start_tick=row.start_tick,
            )
        )
        prev_a, prev_b, prev_sum = a, b, total
        prev_orientation, prev_round_num = orientation, row.round_num

    reasons: List[str] = []
    if not legal_final_score(prev_a, prev_b):
        reasons.append(REASON_LAST_SCORE_NOT_FINAL)
    if undetermined:
        reasons.append(REASON_WINNER_UNDETERMINED)
    return MapNumbering(
        usable=True,
        incomplete=bool(reasons),
        reasons=tuple(reasons),
        rounds=tuple(rounds),
        correction=tuple(correction),
        final_score=(max(prev_a, prev_b), min(prev_a, prev_b)),
        dropped_round_nums=tuple(dropped),
        merged_round_nums=tuple(merged),
        trailing_round_nums=tuple(trailing),
    )


def _row_of(ordered: Sequence[SourceRound], round_num: Optional[int]) -> Optional[SourceRound]:
    if round_num is None:
        return None
    for row in ordered:
        if row.round_num == round_num:
            return row
    return None


def _recorded_of(ordered: Sequence[SourceRound], round_num: Optional[int]) -> Optional[int]:
    row = _row_of(ordered, round_num)
    return None if row is None else row.winner_team


def _start_tick_of(ordered: Sequence[SourceRound], round_num: Optional[int]) -> Optional[int]:
    row = _row_of(ordered, round_num)
    return None if row is None else row.start_tick


# ---------------------------------------------------------------------------
# DuckDB integration: run-global tables
# ---------------------------------------------------------------------------

_ROUND_NUMBERING_MAP_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("usable", pa.bool_()),
        ("map_incomplete", pa.bool_()),
        ("map_incomplete_reason", pa.string()),
    ]
)
_ROUND_NUMBERING_ROUND_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("round_num", pa.int64()),
        ("recorded", pa.bool_()),
        ("template_round_num", pa.int64()),
        ("source_round_num", pa.int64()),
        ("winner_team", pa.int64()),
        ("ct_score", pa.int64()),
        ("t_score", pa.int64()),
        ("winner_source", pa.string()),
        ("recorded_winner_team", pa.int64()),
        ("clan_swap", pa.bool_()),
        ("backing_start_tick", pa.int64()),
    ]
)
_ROUND_NUMBERING_CORRECTION_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("old_round_num", pa.int64()),
        ("new_round_num", pa.int64()),
        ("merged_phantom", pa.bool_()),
        ("trailing_unfinished", pa.bool_()),
    ]
)


def build_source_rows_sql(source_sql: str, has_clan_columns: bool) -> str:
    """SQL for the deduplicated bronze round rows the repair reads.

    ``source_sql`` is the entity's bronze select (date window and partition
    normalisation already applied). The dedup mirrors the round_events entity:
    a row whose score sum equals the round number first, then the latest start (a row
    relabelled to round S by ``corrected_round_num_sql`` and a row labelled S compete on
    start alone: the later one is the replay after a restore).
    """
    clan_select = (
        "ct_clan_name, t_clan_name"
        if has_clan_columns
        else "CAST(NULL AS VARCHAR) AS ct_clan_name, CAST(NULL AS VARCHAR) AS t_clan_name"
    )
    corrected = corrected_round_num_sql()
    return f"""
SELECT
    match_id,
    map_partition,
    _eff_round AS round_num,
    start_tick,
    end_tick,
    winner_team,
    ct_score,
    t_score,
    ct_clan_name,
    t_clan_name
FROM (
    SELECT
        match_id,
        map_partition,
        {corrected} AS _eff_round,
        round_num <> {corrected} AS _relabelled,
        start_tick,
        COALESCE(end_tick, 0) AS end_tick,
        COALESCE(winner_team, 0) AS winner_team,
        COALESCE(ct_score, 0) AS ct_score,
        COALESCE(t_score, 0) AS t_score,
        {clan_select}
    FROM ({source_sql}) AS _bronze_round_events
    WHERE round_num > 0 AND match_id IS NOT NULL AND map_partition IS NOT NULL
) AS _corrected
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY match_id, map_partition, _eff_round
    ORDER BY
        CASE WHEN ct_score + t_score = _eff_round THEN 0 ELSE 1 END ASC,
        start_tick DESC NULLS LAST,
        end_tick DESC NULLS LAST,
        _relabelled ASC,
        winner_team DESC NULLS LAST,
        ct_score DESC NULLS LAST,
        t_score DESC NULLS LAST,
        ct_clan_name ASC NULLS LAST,
        t_clan_name ASC NULLS LAST
) = 1
ORDER BY match_id, map_partition, _eff_round
"""


def numbering_by_map(rows: Iterable[Sequence[Any]]) -> Dict[Tuple[int, int], MapNumbering]:
    """Group ordered bronze rows by map and repair each map.

    Rows are ``(match_id, map_partition, round_num, start_tick, end_tick,
    winner_team, ct_score, t_score, ct_clan_name, t_clan_name)`` ordered by map.
    """
    result: Dict[Tuple[int, int], MapNumbering] = {}
    for key, group in groupby(rows, key=lambda r: (int(r[0]), int(r[1]))):
        result[key] = repair_map(
            SourceRound(
                round_num=int(r[2]),
                start_tick=None if r[3] is None else int(r[3]),
                end_tick=int(r[4]),
                winner_team=int(r[5]),
                ct_score=int(r[6]),
                t_score=int(r[7]),
                ct_clan_name=r[8],
                t_clan_name=r[9],
            )
            for r in group
        )
    return result


def _arrow_table(schema: pa.Schema, columns: Dict[str, List[Any]]) -> pa.Table:
    return pa.table({field.name: pa.array(columns[field.name], type=field.type) for field in schema}, schema=schema)


def create_round_numbering_tables(con: Any, numbering: Dict[Tuple[int, int], MapNumbering]) -> Dict[str, int]:
    """Create the three run-global TEMP TABLES from the repaired maps."""
    maps: Dict[str, List[Any]] = {f.name: [] for f in _ROUND_NUMBERING_MAP_SCHEMA}
    rounds: Dict[str, List[Any]] = {f.name: [] for f in _ROUND_NUMBERING_ROUND_SCHEMA}
    corrections: Dict[str, List[Any]] = {f.name: [] for f in _ROUND_NUMBERING_CORRECTION_SCHEMA}
    for (match_id, partition), result in numbering.items():
        maps["match_id"].append(match_id)
        maps["map_partition"].append(partition)
        maps["usable"].append(result.usable)
        maps["map_incomplete"].append(result.incomplete)
        maps["map_incomplete_reason"].append(",".join(result.reasons) if result.reasons else None)
        for item in result.rounds:
            rounds["match_id"].append(match_id)
            rounds["map_partition"].append(partition)
            rounds["round_num"].append(item.round_num)
            rounds["recorded"].append(item.recorded)
            rounds["template_round_num"].append(item.template_round_num)
            rounds["source_round_num"].append(item.source_round_num)
            rounds["winner_team"].append(item.winner_team)
            rounds["ct_score"].append(item.ct_score)
            rounds["t_score"].append(item.t_score)
            rounds["winner_source"].append(item.winner_source)
            rounds["recorded_winner_team"].append(item.recorded_winner_team)
            rounds["clan_swap"].append(item.clan_swap)
            rounds["backing_start_tick"].append(item.backing_start_tick)
        # Only changed numbers and merged phantom rows are stored: an unchanged map
        # costs no join work.
        merged_rounds = set(result.merged_round_nums)
        trailing_rounds = set(result.trailing_round_nums)
        for old, new in result.correction:
            if old != new or old in merged_rounds or old in trailing_rounds:
                corrections["match_id"].append(match_id)
                corrections["map_partition"].append(partition)
                corrections["old_round_num"].append(old)
                corrections["new_round_num"].append(new)
                corrections["merged_phantom"].append(old in merged_rounds)
                corrections["trailing_unfinished"].append(old in trailing_rounds)

    for table_name, schema, columns in (
        (ROUND_NUMBERING_MAPS_TABLE, _ROUND_NUMBERING_MAP_SCHEMA, maps),
        (ROUND_NUMBERING_ROUNDS_TABLE, _ROUND_NUMBERING_ROUND_SCHEMA, rounds),
        (ROUND_NUMBERING_CORRECTION_TABLE, _ROUND_NUMBERING_CORRECTION_SCHEMA, corrections),
    ):
        arrow = _arrow_table(schema, columns)
        con.register("_round_numbering_stage", arrow)
        try:
            con.execute(f"DROP TABLE IF EXISTS {table_name}")
            con.execute(f"CREATE TEMP TABLE {table_name} AS SELECT * FROM _round_numbering_stage")
        finally:
            con.unregister("_round_numbering_stage")
    return {
        "maps": len(maps["match_id"]),
        "rounds": len(rounds["match_id"]),
        "renumbered_rows": sum(
            1 for old, new in zip(corrections["old_round_num"], corrections["new_round_num"]) if old != new
        ),
        "incomplete_maps": sum(1 for flag in maps["map_incomplete"] if flag),
    }


def create_round_instances_table(con: Any, registry_instances_table: str) -> int:
    """Per-instance consequences of the renumbering for the round-instance columns (T11 contract).

    One row per live instance of every round that a phantom round start was
    merged into or that a dropped trailing round was attached to, keyed by ``(match_id, map_partition, round_start_tick)``:

    * ``new_ordinal``: 1-based rank of the instance by start tick among all
      instances that now carry the round number;
    * ``new_aborted``: the registry flag, or True for an instance of a merged
      phantom round unless it starts on the tick that backs the round (a
      phantom that shares the real round's start tick is the real instance);
    * ``new_post_round``: True for an instance of a dropped trailing round
      (its rows are post-round rows of the last real round).

    A second table, ``_round_numbering_affected_rounds`` (one row per final round that a
    phantom or trailing round was attached to), carries what rows WITHOUT a registry
    instance ("unplaced" rows: a ``round_start_tick`` the registry does not know) need to
    get the same consequences: the highest registry ordinal of the round (``last_ordinal``)
    and the tick that backs the round. An unplaced start tick ranks after every registry
    instance of the round, so it can never share an ordinal with one.

    Needs the round-instance registry (``registry_instances_table``) and the
    ``_round_numbering_rounds/_correction`` tables. Returns the instance row count.
    """
    con.execute(f"DROP TABLE IF EXISTS {ROUND_NUMBERING_INSTANCES_TABLE}")
    con.execute(f"DROP TABLE IF EXISTS {ROUND_NUMBERING_AFFECTED_ROUNDS_TABLE}")
    con.execute(
        f"""
CREATE TEMP TABLE {ROUND_NUMBERING_INSTANCES_TABLE} AS
WITH live AS (
    SELECT
        i.match_id,
        i.map_partition,
        i.round_start_tick,
        i.is_aborted,
        COALESCE(c.new_round_num, i.round_num) AS new_round_num,
        COALESCE(c.merged_phantom, FALSE) AS merged_phantom,
        COALESCE(c.trailing_unfinished, FALSE) AS unfinished
    FROM {registry_instances_table} AS i
    LEFT JOIN {ROUND_NUMBERING_CORRECTION_TABLE} AS c
        ON i.match_id = c.match_id
       AND i.map_partition = c.map_partition
       AND i.round_num = c.old_round_num
    WHERE NOT i.is_pre_live
),
affected AS (
    SELECT DISTINCT match_id, map_partition, new_round_num FROM live WHERE merged_phantom OR unfinished
)
SELECT
    l.match_id,
    l.map_partition,
    l.round_start_tick,
    l.new_round_num AS round_num,
    CAST(ROW_NUMBER() OVER (
        PARTITION BY l.match_id, l.map_partition, l.new_round_num
        ORDER BY l.round_start_tick
    ) AS SMALLINT) AS new_ordinal,
    (l.is_aborted
     OR (l.merged_phantom AND l.round_start_tick IS DISTINCT FROM r.backing_start_tick)) AS new_aborted,
    l.unfinished AS new_post_round
FROM live AS l
JOIN affected AS a
    ON l.match_id = a.match_id
   AND l.map_partition = a.map_partition
   AND l.new_round_num = a.new_round_num
LEFT JOIN {ROUND_NUMBERING_ROUNDS_TABLE} AS r
    ON l.match_id = r.match_id
   AND l.map_partition = r.map_partition
   AND l.new_round_num = r.round_num
"""
    )
    con.execute(
        f"""
CREATE TEMP TABLE {ROUND_NUMBERING_AFFECTED_ROUNDS_TABLE} AS
WITH affected AS (
    SELECT DISTINCT match_id, map_partition, new_round_num AS round_num
    FROM {ROUND_NUMBERING_CORRECTION_TABLE}
    WHERE merged_phantom OR trailing_unfinished
    UNION
    SELECT DISTINCT match_id, map_partition, round_num FROM {ROUND_NUMBERING_INSTANCES_TABLE}
)
SELECT
    a.match_id,
    a.map_partition,
    a.round_num,
    CAST(COALESCE(MAX(n.new_ordinal), 0) AS SMALLINT) AS last_ordinal,
    MAX(r.backing_start_tick) AS backing_start_tick
FROM affected AS a
LEFT JOIN {ROUND_NUMBERING_INSTANCES_TABLE} AS n
    ON a.match_id = n.match_id AND a.map_partition = n.map_partition AND a.round_num = n.round_num
LEFT JOIN {ROUND_NUMBERING_ROUNDS_TABLE} AS r
    ON a.match_id = r.match_id AND a.map_partition = r.map_partition AND a.round_num = r.round_num
GROUP BY a.match_id, a.map_partition, a.round_num
"""
    )
    return int(con.execute(f"SELECT COUNT(*) FROM {ROUND_NUMBERING_INSTANCES_TABLE}").fetchone()[0])
