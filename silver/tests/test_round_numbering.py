"""Round numbering rule: synthetic classes and HLTV ground truth.

Synthetic cases start from ``play`` (a clean map built from a winner sequence)
and change one thing. Expected values are the winner sequence the builder was
given, or HLTV data (final scores, per-round winners), never the repair output.
"""

from __future__ import annotations

import csv
import random
from collections import defaultdict
from dataclasses import replace
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import pytest

from silver.pipeline.round_numbering import (
    REASON_LAST_SCORE_NOT_FINAL,
    REASON_NO_USABLE_ROUND,
    REASON_WINNER_UNDETERMINED,
    SOURCE_SCORE_PROGRESSION,
    SOURCE_UNDETERMINED,
    TEAM_CT,
    TEAM_T,
    SourceRound,
    is_side_swap_round,
    legal_final_score,
    repair_map,
)

DATA = Path(__file__).parent / "data"

CLAN_A = "Alpha"
CLAN_B = "Bravo"


def sides_swapped(round_num: int) -> bool:
    """Team A plays T in this round (it starts on CT and swaps before 13, 28, 34, ...)."""
    return sum(1 for k in range(1, round_num + 1) if is_side_swap_round(k)) % 2 == 1


def a_side(round_num: int) -> int:
    return TEAM_T if sides_swapped(round_num) else TEAM_CT


def play(winners: str, clans: bool = True) -> List[SourceRound]:
    """Rows of a clean map. ``winners`` has one 'A' or 'B' per round; team A starts on CT.

    Score columns follow the sides (ct_score is the score of whoever is on CT).
    """
    rows: List[SourceRound] = []
    a = b = 0
    for number, who in enumerate(winners, start=1):
        a += who == "A"
        b += who == "B"
        swapped = sides_swapped(number)
        winner_code = a_side(number) if who == "A" else (TEAM_CT + TEAM_T - a_side(number))
        rows.append(
            SourceRound(
                round_num=number,
                start_tick=1000 * number,
                end_tick=1000 * number + 900,
                winner_team=winner_code,
                ct_score=b if swapped else a,
                t_score=a if swapped else b,
                ct_clan_name=(CLAN_B if swapped else CLAN_A) if clans else None,
                t_clan_name=(CLAN_A if swapped else CLAN_B) if clans else None,
            )
        )
    return rows


def mixed(a_wins: int, b_wins: int) -> str:
    """A winner sequence in which both teams win throughout (evenly spread)."""
    out, a, b = [], 0, 0
    while a < a_wins or b < b_wins:
        if b >= b_wins or (a < a_wins and a * b_wins <= b * a_wins):
            out.append("A")
            a += 1
        else:
            out.append("B")
            b += 1
    return "".join(out)


# 13-8 after 21 rounds (team A takes the 13th round), and a 22-19 map with three overtimes.
MAP_13_8 = mixed(12, 8) + "A"
# 12-12 after 24, three scored overtimes 3-3 each to 18-18, then A wins 4 of 5 (22-19, 41 rounds).
MAP_22_19 = mixed(12, 12) + "ABABAB" + "ABABAB" + "BAAAA"


def empty_row(round_num: int) -> SourceRound:
    return SourceRound(round_num, 1000 * round_num, 0, 0, 0, 0, CLAN_A, CLAN_B)


def with_phantom(winners: str, at: int) -> List[SourceRound]:
    """Clean map with an empty row inserted at old round ``at`` (later rounds shift by one)."""
    rows = play(winners)
    shifted = [replace(r, round_num=r.round_num + 1) if r.round_num >= at else r for r in rows]
    return sorted(shifted + [empty_row(at)], key=lambda r: r.round_num)


def with_empty_round(winners: str, at: int) -> List[SourceRound]:
    """Clean map whose round ``at`` was played but left an empty row (numbers unchanged)."""
    return [empty_row(r.round_num) if r.round_num == at else r for r in play(winners)]


def winner_codes(result) -> Dict[int, Optional[int]]:
    return {r.round_num: r.winner_team for r in result.rounds}


def expected_codes(winners: str) -> Dict[int, int]:
    return {row.round_num: row.winner_team for row in play(winners)}


def team_tally(result) -> Tuple[int, int]:
    """(team A, team B) rounds won, counted from the repaired winners and the side schedule."""
    a = b = 0
    for r in result.rounds:
        assert r.winner_team is not None, f"round {r.round_num} has no winner"
        if r.winner_team == a_side(r.round_num):
            a += 1
        else:
            b += 1
    return a, b


def test_builder_maps_are_what_they_claim():
    assert (MAP_13_8.count("A"), MAP_13_8.count("B")) == (13, 8)
    assert (MAP_22_19.count("A"), MAP_22_19.count("B")) == (22, 19)
    assert len(MAP_22_19) == 41


# ---------------------------------------------------------------------------
# Rule helpers
# ---------------------------------------------------------------------------


def test_side_swaps_before_13_28_34_40():
    assert [r for r in range(1, 46) if is_side_swap_round(r)] == [13, 28, 34, 40]


@pytest.mark.parametrize(
    "score",
    [(13, 0), (13, 11), (16, 14), (16, 12), (19, 17), (19, 15), (22, 19), (22, 18), (31, 29)],
)
def test_legal_final_scores(score):
    assert legal_final_score(*score)
    assert legal_final_score(*score[::-1])


@pytest.mark.parametrize(
    "score", [(12, 4), (12, 11), (13, 12), (14, 11), (16, 11), (15, 13), (16, 15), (19, 14), (0, 0), (9, 7)]
)
def test_illegal_final_scores(score):
    assert not legal_final_score(*score)


# ---------------------------------------------------------------------------
# Clean maps, overtime, input order
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("winners,final", [(MAP_13_8, (13, 8)), (MAP_22_19, (22, 19))])
def test_clean_map_is_unchanged(winners, final):
    result = repair_map(play(winners))
    assert result.usable and not result.incomplete
    assert result.dropped_round_nums == ()
    assert all(old == new for old, new in result.correction)
    assert result.final_score == final
    assert winner_codes(result) == expected_codes(winners)
    assert all(r.recorded and r.winner_source == SOURCE_SCORE_PROGRESSION for r in result.rounds)
    assert team_tally(result) == final


def test_input_order_does_not_matter():
    rows = with_phantom(MAP_13_8, 5)
    shuffled = list(rows)
    random.Random(7).shuffle(shuffled)
    assert repair_map(shuffled) == repair_map(rows)


def test_clan_names_are_not_needed_for_a_regular_map():
    rows = with_phantom(MAP_22_19, 9)
    no_clans = [replace(r, ct_clan_name=None, t_clan_name=None) for r in rows]
    assert winner_codes(repair_map(no_clans)) == expected_codes(MAP_22_19)


# ---------------------------------------------------------------------------
# Empty rows
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("at", [5, 13, 20])
def test_phantom_empty_row_is_removed_and_later_rounds_renumbered(at):
    rows = with_phantom(MAP_13_8, at)
    result = repair_map(rows)
    assert result.dropped_round_nums == (at,)
    assert not result.incomplete
    assert result.final_score == (13, 8)
    # later rows move down by one, the empty row takes the number of the round that follows
    correction = dict(result.correction)
    assert correction[at] == at
    assert all(correction[old] == old - 1 for old in range(at + 1, 23))
    assert all(r.recorded for r in result.rounds)
    assert winner_codes(result) == expected_codes(MAP_13_8)
    assert team_tally(result) == (13, 8)


@pytest.mark.parametrize("at", [5, 13, 20])
def test_empty_row_that_consumed_a_round_gets_its_winner_from_the_scores(at):
    result = repair_map(with_empty_round(MAP_13_8, at))
    assert result.dropped_round_nums == (at,)
    assert not result.incomplete
    missing = [r for r in result.rounds if r.round_num == at][0]
    assert not missing.recorded
    assert missing.source_round_num == at
    assert missing.winner_team == expected_codes(MAP_13_8)[at]
    # scores after the missing round are the builder's (side frame of that round)
    built = play(MAP_13_8)[at - 1]
    assert (missing.ct_score, missing.t_score) == (built.ct_score, built.t_score)
    assert all(old == new for old, new in result.correction)
    assert team_tally(result) == (13, 8)


def test_last_round_of_a_map_left_empty_is_trailing_and_gets_no_winner():
    rows = with_empty_round(MAP_13_8, 21)
    result = repair_map(rows)
    # the deciding round has no row after it: nothing determines its winner
    assert result.final_score == (12, 8)
    assert REASON_LAST_SCORE_NOT_FINAL in result.reasons
    assert 21 not in winner_codes(result)


def test_leading_empty_rows_with_one_winner_are_determined():
    winners = "AA" + mixed(11, 8)
    rows = [empty_row(1), empty_row(2)] + play(winners)[2:]
    result = repair_map(rows)
    assert not result.incomplete
    assert [r.recorded for r in result.rounds[:2]] == [False, False]
    assert winner_codes(result) == expected_codes(winners)
    assert team_tally(result) == (winners.count("A"), winners.count("B"))


def test_leading_empty_rows_with_both_winners_stay_undetermined():
    winners = "AB" + mixed(11, 8)
    rows = [empty_row(1), empty_row(2)] + play(winners)[2:]
    result = repair_map(rows)
    assert result.incomplete and REASON_WINNER_UNDETERMINED in result.reasons
    assert winner_codes(result)[1] is None and winner_codes(result)[2] is None
    assert winner_codes(result)[3] == expected_codes(winners)[3]


def test_trailing_empty_row_after_a_truncated_recording_flags_the_map():
    winners = mixed(12, 4)  # stops at 12-4 after 16 rounds
    rows = play(winners) + [empty_row(17)]
    result = repair_map(rows)
    assert result.final_score == (12, 4)
    assert result.incomplete and result.reasons == (REASON_LAST_SCORE_NOT_FINAL,)
    assert result.dropped_round_nums == (17,)
    # Decision: the rows of the unfinished round keep the last real round's number
    assert dict(result.correction)[17] == 16
    assert result.trailing_round_nums == (17,)
    assert 17 not in winner_codes(result)  # a started round that never ended has no winner


def test_trailing_empty_row_after_a_legal_final_does_not_flag_the_map():
    result = repair_map(play(MAP_13_8) + [empty_row(22)])
    assert result.dropped_round_nums == (22,)
    assert not result.incomplete
    assert result.final_score == (13, 8)


def test_map_with_only_empty_rows_has_no_usable_round():
    result = repair_map([empty_row(1), empty_row(2)])
    assert not result.usable and result.incomplete
    assert result.reasons == (REASON_NO_USABLE_ROUND,)
    assert result.rounds == ()


# ---------------------------------------------------------------------------
# Stale rows and winner conflicts
# ---------------------------------------------------------------------------


def test_stale_row_with_a_contradicting_score_is_dropped_and_its_round_reconstructed():
    rows = play(MAP_13_8)
    rows[7] = replace(rows[7], ct_score=8, t_score=0)  # an 8-0 state no neighbour agrees with
    result = repair_map(rows)
    assert result.dropped_round_nums == (8,)
    assert not result.incomplete
    missing = [r for r in result.rounds if r.round_num == 8][0]
    assert not missing.recorded
    assert missing.winner_team == expected_codes(MAP_13_8)[8]
    assert missing.recorded_winner_team == rows[7].winner_team  # kept as a diagnostic
    assert team_tally(result) == (13, 8)


def test_draw_row_with_zero_score_after_the_last_round_is_dropped():
    draw = SourceRound(22, 99000, 99500, 1, 0, 0, CLAN_A, CLAN_B)
    result = repair_map(play(MAP_13_8) + [draw])
    assert result.dropped_round_nums == (22,)
    assert result.final_score == (13, 8)
    assert not result.incomplete


def test_winner_column_conflict_follows_the_score_progression():
    rows = play(MAP_13_8)
    wrong = TEAM_CT + TEAM_T - rows[6].winner_team
    rows[6] = replace(rows[6], winner_team=wrong)
    result = repair_map(rows)
    round7 = [r for r in result.rounds if r.round_num == 7][0]
    assert round7.winner_team == expected_codes(MAP_13_8)[7]
    assert round7.recorded_winner_team == wrong
    assert round7.winner_source == SOURCE_SCORE_PROGRESSION
    assert team_tally(result) == (13, 8)


# ---------------------------------------------------------------------------
# Undetermined winners
# ---------------------------------------------------------------------------


def test_two_empty_rows_with_one_winner_are_determined_with_running_scores():
    winners = "ABAB" + "AA" + mixed(8, 6) + "A"  # 13-8
    rows = [empty_row(r.round_num) if r.round_num in (5, 6) else r for r in play(winners)]
    result = repair_map(rows)
    assert not result.incomplete
    built = play(winners)
    for number in (5, 6):
        r = [x for x in result.rounds if x.round_num == number][0]
        assert r.winner_team == expected_codes(winners)[number]
        assert (r.ct_score, r.t_score) == (built[number - 1].ct_score, built[number - 1].t_score)


def test_two_empty_rows_with_both_winners_flag_the_whole_map():
    winners = "ABAB" + "AB" + mixed(9, 5) + "A"  # 13-8
    rows = [empty_row(r.round_num) if r.round_num in (5, 6) else r for r in play(winners)]
    result = repair_map(rows)
    assert result.incomplete and result.reasons == (REASON_WINNER_UNDETERMINED,)
    for number in (5, 6):
        r = [x for x in result.rounds if x.round_num == number][0]
        assert r.winner_team is None and r.winner_source == SOURCE_UNDETERMINED
        assert r.ct_score is None and r.t_score is None
    # the tally still equals the server score: it comes from the last score row
    assert result.final_score == (winners.count("A"), winners.count("B"))
    assert winner_codes(result)[7] == expected_codes(winners)[7]


# ---------------------------------------------------------------------------
# Real maps: HLTV ground truth
# ---------------------------------------------------------------------------

# 9100022 m1: the recording ends at 9-7 after 16 rounds; HLTV has 13-9 over 22 rounds.
TRUNCATED_RECORDING = (9100022, 1)
# 9100011 m2: HLTV counts an aborted attempt and omits silver round 12; its
# per-round winners differ from the server score in four rounds, the final score agrees.
HLTV_ROUND_HISTORY_INCONSISTENT = (9100011, 2)


def _real_rounds() -> Dict[Tuple[int, int], List[SourceRound]]:
    grouped: Dict[Tuple[int, int], List[SourceRound]] = defaultdict(list)
    with open(DATA / "round_numbering_bronze_rounds.csv", newline="", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            grouped[(int(r["match_id"]), int(r["map_partition"]))].append(
                SourceRound(
                    round_num=int(r["round_num"]),
                    start_tick=int(r["start_tick"]),
                    end_tick=int(r["end_tick"]),
                    winner_team=int(r["winner_team"]),
                    ct_score=int(r["ct_score"]),
                    t_score=int(r["t_score"]),
                    ct_clan_name=r["ct_clan_name"] or None,
                    t_clan_name=r["t_clan_name"] or None,
                )
            )
    return grouped


def _hltv_finals() -> List[Dict[str, str]]:
    with open(DATA / "hltv_map_final_scores.csv", newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


REAL_ROUNDS = _real_rounds()


@pytest.mark.parametrize(
    "fixture",
    [f for f in _hltv_finals() if (int(f["match_id"]), int(f["map_partition"])) != TRUNCATED_RECORDING],
    ids=lambda f: f"{f['match_id']}-m{f['map_partition']}",
)
def test_real_map_final_score_and_rounds_equal_hltv(fixture):
    key = (int(fixture["match_id"]), int(fixture["map_partition"]))
    result = repair_map(REAL_ROUNDS[key])
    assert not result.incomplete
    assert result.final_score == (int(fixture["expected_final_high"]), int(fixture["expected_final_low"]))
    assert len(result.rounds) == int(fixture["expected_rounds_decided"])
    assert [r.round_num for r in result.rounds] == list(range(1, len(result.rounds) + 1))
    assert all(r.winner_team is not None for r in result.rounds)


def test_truncated_recording_is_flagged_instead_of_inferred():
    result = repair_map(REAL_ROUNDS[TRUNCATED_RECORDING])
    assert result.incomplete and result.reasons == (REASON_LAST_SCORE_NOT_FINAL,)
    assert result.final_score == (9, 7)  # HLTV: 13-9, the recording stops early
    assert result.dropped_round_nums == (17,)


def test_round_started_but_never_ended_is_flagged_incomplete():
    # 9100001 m3: round 17 never ended; 12-4 after 16 rounds is no legal final score.
    result = repair_map(REAL_ROUNDS[(9100001, 3)])
    assert result.incomplete and result.reasons == (REASON_LAST_SCORE_NOT_FINAL,)
    assert result.final_score == (12, 4)
    assert 17 not in winner_codes(result)


def test_real_map_empty_phantom_row_9100004_is_renumbered():
    # HLTV BO1 13-10 over 23 rounds; row 5 is an empty row, rounds after it are numbered one too high.
    result = repair_map(REAL_ROUNDS[(9100004, 1)])
    assert result.dropped_round_nums == (5,)
    assert dict(result.correction)[6] == 5
    assert dict(result.correction)[24] == 23
    assert result.final_score == (13, 10)


def _hltv_round_histories() -> Dict[Tuple[int, int], Dict[int, int]]:
    histories: Dict[Tuple[int, int], Dict[int, int]] = defaultdict(dict)
    with open(DATA / "hltv_round_histories.csv", newline="", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            histories[(int(r["match_id"]), int(r["map_partition"]))][int(r["round"])] = (
                TEAM_T if r["winner_side"] == "T" else TEAM_CT
            )
    return histories


HLTV_HISTORIES = _hltv_round_histories()


@pytest.mark.parametrize(
    "key",
    [k for k in HLTV_HISTORIES if k != HLTV_ROUND_HISTORY_INCONSISTENT],
    ids=lambda k: f"{k[0]}-m{k[1]}",
)
def test_real_map_round_winners_equal_hltv_round_history(key):
    result = repair_map(REAL_ROUNDS[key])
    assert winner_codes(result) == HLTV_HISTORIES[key]


def test_round_history_inconsistent_map_still_has_the_hltv_final_score():
    result = repair_map(REAL_ROUNDS[HLTV_ROUND_HISTORY_INCONSISTENT])
    assert result.final_score == (13, 8)
