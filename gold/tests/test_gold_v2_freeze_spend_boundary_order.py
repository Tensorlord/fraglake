"""A freeze start counts only at or before the freeze end (epic review B4, N13).

Silver writes a second ``freeze_time_start`` row at the ``round_end`` tick of the LAST round of
every map (the end-of-match freeze); its money is the round-end state, not a buy-phase state. The
exact freeze-start picks of ``int_team_round_state`` and ``int_player_round_state`` took the lowest
tick with no bound, so a last round without its own start rows picked that row: the start lay after
the freeze end and ``freeze_spend`` was a wrong, non-NULL value (real gold_v2: 1,183 team rows,
594 player rows, e.g. 2391712/2 round 20 start 204,647, end 195,482, spend -450).

Definition (user decision): the spend is the money at the freeze start minus the money
at the freeze end; NULL when a boundary is missing. A start row after the picked freeze end is not
a boundary of this round's buy phase, so the start is missing and the spend is NULL (spec
``fact_economy_round.md``: a missing boundary also gives a NULL ``buy_type``). The same defect sat
in the ``int_round_base`` freeze markers (MIN over every instance, no order), which anchor the
sampled picks: N13, rows ending before they start.

The REAL ``int_team_round_state.sql``, ``int_player_round_state.sql`` and ``int_round_base.sql`` are
rendered with jinja2 and run on a scratch in-memory DuckDB; the REAL ``fact_economy_round`` and
``fact_player_round`` entry points turn their output into the measure. Ticks and money follow the
real rows named in each test; expected values are written by hand from the definition.
"""

from __future__ import annotations

import duckdb
import pytest
from jinja2 import Environment
from window_macros import install_window, macro_source

from test_gold_v2_replayed_round_live_attempt import (
    ARCADE,
    CT,
    DECLARED,
    MATCH_DATE,
    MATCH_ID,
    MAP_PARTITION,
    MODELS_DIR,
    WINDOW,
    _create,
    _fact_economy_round,
    _fact_player_round_freeze_spend,
    _player_round_state,
    _state,
)
from test_gold_v2_team_round_state_live_instance import _event, _run, _team_row

# --------------------------------------------------------------------------
# int_team_round_state -> fact_economy_round
# --------------------------------------------------------------------------


def _economy(trs_rows: dict[tuple[int, int], dict], monkeypatch) -> dict[tuple[int, int], dict]:
    """Feed the REAL int_team_round_state output into the REAL fact_economy_round."""
    declared = set(DECLARED["int_team_round_state"])
    rows = [{k: v for k, v in r.items() if k in declared} for r in trs_rows.values()]
    return _fact_economy_round(trs=rows, ticks=[], monkeypatch=monkeypatch)


def _team_events(round_num: int, *rows: tuple) -> list[dict]:
    """CT events (event type, tick, money, equipment[, alive players]) of one round; ids follow the
    order. Without the fifth value the side has its full five players alive."""
    return [
        _event(
            i,
            etype,
            round_num,
            CT,
            "CT",
            ARCADE,
            tick,
            money=money,
            equipment_value=equipment,
            alive_players=alive[0] if alive else 5,
        )
        for i, (etype, tick, money, equipment, *alive) in enumerate(rows, start=1)
    ]


def test_last_round_without_start_rows_does_not_take_the_end_of_match_freeze_start(monkeypatch) -> None:
    """2391712/2 round 20: freeze end 195,482 (money 3,000); the only freeze_time_start row is the
    end-of-match one at round_end 204,647 (money 2,550). Before: start 204,647, spend -450."""
    events = _team_events(
        20,
        ("freeze_time_end", 195_482, 3_000, 4_000),
        ("round_end", 204_647, 2_550, 4_000),
        ("freeze_time_start", 204_647, 2_550, 4_000),
    )
    trs = _run(events=events, states=[])
    row = trs[(20, CT)]

    assert row["fs_exact_source"] == "team_event_states.missing"
    assert row["fs_exact_tick"] is None
    assert row["fs_exact_money"] is None
    assert (row["fe_exact_tick"], row["fe_exact_money"]) == (195_482, 3_000)

    fact = _economy(trs, monkeypatch)[(20, CT)]
    assert fact["start_state_tick"] is None
    assert fact["freeze_spend"] is None
    # spec fact_economy_round.md buy_type: capture exists but a boundary is missing -> NULL
    assert fact["buy_type"] is None


def test_a_normal_last_round_keeps_its_own_start_and_ignores_the_end_of_match_row(monkeypatch) -> None:
    events = _team_events(
        16,
        ("freeze_time_start", 110_954, 4_000, 4_500),
        ("round_start", 110_954, 4_000, 4_500),
        ("freeze_time_end", 112_235, 3_200, 4_500),
        ("round_end", 114_122, 4_900, 4_500),
        ("freeze_time_start", 114_122, 5_000, 4_500),
    )
    trs = _run(events=events, states=[])
    row = trs[(16, CT)]

    assert (row["fs_exact_source"], row["fs_exact_tick"]) == ("team_event_states.freeze_time_start", 110_954)
    fact = _economy(trs, monkeypatch)[(16, CT)]
    assert fact["freeze_spend"] == 800
    assert fact["start_state_tick"] < fact["end_state_tick"]
    assert fact["buy_type"] == "eco"


def test_round_one_restart_freeze_start_after_the_freeze_end_is_not_the_start(monkeypatch) -> None:
    """9100012/1 round 1: round_start 5,333, freeze end 6,047, round_end 7,113, then a
    restart-freeze freeze_time_start 7,114 with money 80,000. Before: spend 77,000."""
    events = _team_events(
        1,
        ("round_start", 5_333, 4_000, 800),
        ("freeze_time_end", 6_047, 3_000, 800),
        ("round_end", 7_113, 3_000, 800),
        ("freeze_time_start", 7_114, 80_000, 800),
        ("freeze_time_end", 7_245, 80_000, 800),
    )
    trs = _run(events=events, states=[])
    row = trs[(1, CT)]

    assert (row["fs_exact_source"], row["fs_exact_tick"]) == ("team_event_states.round_start_fallback", 5_333)
    assert row["fe_exact_tick"] == 6_047
    assert _economy(trs, monkeypatch)[(1, CT)]["freeze_spend"] == 1_000


def test_restored_round_reads_missing_when_only_the_aborted_attempt_has_start_rows(monkeypatch) -> None:
    """2396357/2 round 20: the live attempt has a freeze end and the end-of-match start only; the
    aborted attempt's start rows stay ignored. Before: spend -6,400."""
    events = [
        _event(1, "freeze_time_start", 20, CT, "CT", ARCADE, 210_000, aborted=True, money=5_000),
        _event(2, "freeze_time_end", 20, CT, "CT", ARCADE, 211_300, aborted=True, money=2_000),
        _event(3, "freeze_time_end", 20, CT, "CT", ARCADE, 217_523, money=1_000),
        _event(4, "round_end", 20, CT, "CT", ARCADE, 225_954, money=7_400),
        _event(5, "freeze_time_start", 20, CT, "CT", ARCADE, 225_954, money=7_400),
    ]
    trs = _run(events=events, states=[])
    row = trs[(20, CT)]

    assert row["fs_exact_source"] == "team_event_states.missing"
    assert row["fs_exact_tick"] is None
    assert row["fe_exact_tick"] == 217_523
    assert _economy(trs, monkeypatch)[(20, CT)]["freeze_spend"] is None


def test_a_start_row_without_any_freeze_end_is_missing() -> None:
    """2391712/2 style: only a freeze_time_start at 120,884, no freeze end, no round_start."""
    # identity comes from a team_states row: the exact identity pick needs a freeze_time_end row
    states = [_team_row(18, CT, "CT", ARCADE, 120_000)]
    row = _run(events=_team_events(18, ("freeze_time_start", 120_884, 400, 0)), states=states)[(18, CT)]

    assert row["fs_exact_source"] == "team_event_states.missing"
    assert row["fe_exact_source"] == "team_event_states.missing"


def test_a_later_round_with_only_a_round_start_before_the_freeze_end_uses_it_as_fallback(monkeypatch) -> None:
    """The round_start fallback is bounded too; on a later round the mart still yields no spend
    (an exact freeze start is required there), and the end-of-match row is not taken."""
    events = _team_events(
        9,
        ("round_start", 50_000, 4_000, 0),
        ("freeze_time_end", 51_000, 3_000, 0),
        ("round_end", 60_000, 3_500, 0),
        ("freeze_time_start", 60_000, 3_500, 0),
    )
    trs = _run(events=events, states=[])

    assert (trs[(9, CT)]["fs_exact_source"], trs[(9, CT)]["fs_exact_tick"]) == (
        "team_event_states.round_start_fallback",
        50_000,
    )
    assert _economy(trs, monkeypatch)[(9, CT)]["freeze_spend"] is None


def test_a_start_at_the_freeze_end_tick_is_still_a_boundary() -> None:
    """The bound is inclusive: a freeze_time_start written at the same tick as the freeze end."""
    events = _team_events(
        4,
        ("freeze_time_start", 7_000, 4_000, 0),
        ("freeze_time_end", 7_000, 3_000, 0),
    )
    row = _run(events=events, states=[])[(4, CT)]

    assert (row["fs_exact_source"], row["fs_exact_tick"]) == ("team_event_states.freeze_time_start", 7_000)


# --------------------------------------------------------------------------
# The team spend needs the same players at both boundaries
# --------------------------------------------------------------------------
# Spec data-quality-followups B: int_team_round_state carries the alive-player counts of the
# picked exact boundary rows (fs_exact_alive_players, fe_exact_alive_players); freeze_spend is
# NULL when either count is missing or the counts differ, in both directions. The team money is
# the sum over the players in the row, so a player missing at one boundary moves the spend by his
# whole money (real 2394352/1 round 9 team 2: 4 alive at the start with 6,350, 5 at the end with
# 13,100, spend -6,750). The mart schema and buy_type do not change.


def _counted_round(start_alive, end_alive, *, start_money=4_000, end_money=3_200, equipment=(400, 1_800)):
    events = _team_events(
        9,
        ("freeze_time_start", 50_000, start_money, equipment[0], start_alive),
        ("freeze_time_end", 51_280, end_money, equipment[1], end_alive),
    )
    return _run(events=events, states=[])


def test_the_state_carries_the_alive_players_of_the_picked_boundary_rows() -> None:
    events = _team_events(
        9,
        ("round_start", 49_990, 4_000, 400, 3),
        ("freeze_time_start", 50_000, 6_350, 400, 4),
        ("freeze_time_end", 51_280, 13_100, 1_800, 5),
        ("round_end", 60_000, 9_000, 1_800, 2),
    )
    row = _run(events=events, states=[])[(9, CT)]

    assert (row["fs_exact_source"], row["fs_exact_alive_players"]) == ("team_event_states.freeze_time_start", 4)
    assert (row["fe_exact_source"], row["fe_exact_alive_players"]) == ("team_event_states.freeze_time_end", 5)


def test_no_exact_boundary_row_gives_no_alive_count() -> None:
    states = [_team_row(18, CT, "CT", ARCADE, 120_000)]
    row = _run(events=_team_events(18, ("freeze_time_start", 120_884, 400, 0, 5)), states=states)[(18, CT)]

    assert row["fs_exact_alive_players"] is None
    assert row["fe_exact_alive_players"] is None


def test_a_player_missing_at_the_freeze_start_makes_the_spend_null(monkeypatch) -> None:
    """2394352/1 round 9 team 2: 4 -> 5 alive, 6,350 -> 13,100. Before: spend -6,750."""
    trs = _counted_round(4, 5, start_money=6_350, end_money=13_100)
    fact = _economy(trs, monkeypatch)[(9, CT)]

    assert (fact["freeze_start_money"], fact["freeze_end_money"]) == (6_350, 13_100)
    assert fact["freeze_spend"] is None
    # buy_type reads the carried equipment value, not the counts: 1,800 < 10,000 -> eco
    assert fact["buy_type"] == "eco"


def test_an_understated_spend_that_stays_positive_is_null_too(monkeypatch) -> None:
    """4 -> 5 with a positive difference: the silent understatement (1,442 rows, 135 negative)."""
    trs = _counted_round(4, 5, start_money=9_000, end_money=1_000)

    assert _economy(trs, monkeypatch)[(9, CT)]["freeze_spend"] is None


def test_a_player_gone_at_the_freeze_end_makes_the_spend_null(monkeypatch) -> None:
    """5 -> 4: a player left during the freeze; his money would count as spent (7 rows)."""
    trs = _counted_round(5, 4, start_money=4_000, end_money=600)

    assert _economy(trs, monkeypatch)[(9, CT)]["freeze_spend"] is None


def test_the_same_players_at_both_boundaries_keep_the_spend(monkeypatch) -> None:
    """Control: 5 -> 5, 4,000 -> 3,200 gives 800."""
    trs = _counted_round(5, 5)

    assert _economy(trs, monkeypatch)[(9, CT)]["freeze_spend"] == 800


def test_four_at_both_boundaries_keep_the_spend(monkeypatch) -> None:
    """Equal counts below five (a player disconnected before the round) still compare the same players."""
    trs = _counted_round(4, 4, start_money=3_200, end_money=400)

    assert _economy(trs, monkeypatch)[(9, CT)]["freeze_spend"] == 2_800


@pytest.mark.parametrize(("start_alive", "end_alive"), [(None, 5), (5, None), (None, None)])
def test_a_missing_alive_count_makes_the_spend_null(start_alive, end_alive, monkeypatch) -> None:
    trs = _counted_round(start_alive, end_alive)
    row = trs[(9, CT)]
    assert (row["fs_exact_alive_players"], row["fe_exact_alive_players"]) == (start_alive, end_alive)

    assert _economy(trs, monkeypatch)[(9, CT)]["freeze_spend"] is None


def test_round_one_fallback_start_with_a_missing_player_is_null(monkeypatch) -> None:
    """The round-1 round_start fallback follows the same count rule."""
    events = _team_events(
        1,
        ("round_start", 5_333, 3_200, 800, 4),
        ("freeze_time_end", 6_047, 1_000, 800, 5),
    )
    trs = _run(events=events, states=[])

    assert trs[(1, CT)]["fs_exact_source"] == "team_event_states.round_start_fallback"
    assert _economy(trs, monkeypatch)[(1, CT)]["freeze_spend"] is None


def test_a_start_recorded_after_purchases_gives_no_negative_spend(monkeypatch) -> None:
    """2397937/3 round 1 team 2 (probe 2026-12-03): the recording starts at tick 35 inside the
    buy phase, so the freeze_time_start row already holds the purchases (650 money, 4,350
    equipment, 5 alive); at the freeze end 352 one player's money is 50 higher (700). Before:
    spend -50. In the buy phase money only comes back as a refund of a purchase made after the
    start, so start money below end money means the start is no buy-phase start: NULL."""
    events = _team_events(
        1,
        ("freeze_time_start", 35, 650, 4_350, 5),
        ("round_start", 35, 650, 4_350, 5),
        ("freeze_time_end", 352, 700, 4_350, 5),
    )
    trs = _run(events=events, states=[])
    fact = _economy(trs, monkeypatch)[(1, CT)]

    assert (fact["freeze_start_money"], fact["freeze_end_money"]) == (650, 700)
    assert fact["freeze_spend"] is None
    assert fact["buy_type"] == "eco"


def test_an_unchanged_money_keeps_a_zero_spend(monkeypatch) -> None:
    """Boundary of the rule: start money equal to the end money is a spend of 0, not NULL."""
    events = _team_events(9, ("freeze_time_start", 50_000, 600, 4_200, 5), ("freeze_time_end", 51_280, 600, 4_200, 5))

    assert _economy(_run(events=events, states=[]), monkeypatch)[(9, CT)]["freeze_spend"] == 0


# --------------------------------------------------------------------------
# A round-1 freeze start recorded after the purchases
# --------------------------------------------------------------------------
# User decision 2 after wave 1 of the epic. Every player starts round 1 with the CS2 start money
# of 800 and only the default pistol; nobody can buy before the freeze starts. A demo whose
# recording begins inside round 1's buy phase has its first freeze_time_start / round_start
# row at that first tick, after some purchases, so start minus end money misses them. Rule:
# on round 1 a start money below 800 per alive player (team) or below 800 (player) is no
# buy-phase start and freeze_spend is NULL. Real silver (probe 2026-12-03): every other
# round-1 start holds exactly 800 per player; round 13 (money reset at the half) has none.


def test_round_one_start_recorded_after_purchases_has_no_spend(monkeypatch) -> None:
    """2397937/3 round 1 team 3: recording starts at tick 35 with 600 money and 4,200 equipment
    (purchases made), freeze end 352 with 600. Before: spend 0."""
    events = _team_events(1, ("freeze_time_start", 35, 600, 4_200, 5), ("freeze_time_end", 352, 600, 4_200, 5))
    fact = _economy(_run(events=events, states=[]), monkeypatch)[(1, CT)]

    assert (fact["freeze_start_money"], fact["freeze_end_money"]) == (600, 600)
    assert fact["freeze_spend"] is None
    # buy_type reads the freeze-end equipment, unaffected by the rule: 4,200 < 10,000
    assert fact["buy_type"] == "eco"


def test_round_one_late_start_with_a_positive_difference_has_no_spend(monkeypatch) -> None:
    """2395605/1 round 1 team 2: freeze_time_start 1,143 with 1,850 money (three players had
    bought), freeze end 2,805 with 700. Before: spend 1,150, understated."""
    events = _team_events(
        1, ("freeze_time_start", 1_143, 1_850, 2_950, 5), ("freeze_time_end", 2_805, 700, 4_300, 5)
    )

    assert _economy(_run(events=events, states=[]), monkeypatch)[(1, CT)]["freeze_spend"] is None


def test_round_one_round_start_fallback_after_a_purchase_has_no_spend(monkeypatch) -> None:
    """2394818/3 round 1 team 3: no freeze_time_start; the round_start row at 6,424 holds 3,700
    money with the default equipment 1,000 (one player at 500). Before: spend 3,100."""
    events = _team_events(1, ("round_start", 6_424, 3_700, 1_000, 5), ("freeze_time_end", 7_703, 600, 4_000, 5))
    trs = _run(events=events, states=[])

    assert trs[(1, CT)]["fs_exact_source"] == "team_event_states.round_start_fallback"
    assert _economy(trs, monkeypatch)[(1, CT)]["freeze_spend"] is None


def test_a_normal_round_one_keeps_its_spend(monkeypatch) -> None:
    """Control: five players at 800 and the default pistol (4,000 / 1,000), freeze end 600."""
    events = _team_events(
        1, ("freeze_time_start", 4_382, 4_000, 1_000, 5), ("freeze_time_end", 5_661, 600, 4_400, 5)
    )

    assert _economy(_run(events=events, states=[]), monkeypatch)[(1, CT)]["freeze_spend"] == 3_400


@pytest.mark.parametrize(
    ("alive", "start_money", "expected"),
    [(5, 4_000, 3_400), (5, 3_950, None), (4, 3_200, 2_600), (4, 3_150, None)],
    ids=["five_at_start_money", "five_50_below", "four_at_start_money", "four_50_below"],
)
def test_round_one_start_money_is_compared_per_alive_player(alive, start_money, expected, monkeypatch) -> None:
    """The bound is 800 per alive player at the start row, inclusive: a team of four that holds
    3,200 has spent nothing yet."""
    events = _team_events(
        1, ("freeze_time_start", 4_382, start_money, 200 * alive, alive), ("freeze_time_end", 5_661, 600, 4_400, alive)
    )

    assert _economy(_run(events=events, states=[]), monkeypatch)[(1, CT)]["freeze_spend"] == expected


def test_low_start_money_after_round_one_keeps_the_spend(monkeypatch) -> None:
    """After round 1 the start money is whatever the previous round left: no bound applies."""
    events = _team_events(2, ("freeze_time_start", 9_000, 1_850, 1_000, 5), ("freeze_time_end", 10_280, 700, 2_150, 5))

    assert _economy(_run(events=events, states=[]), monkeypatch)[(2, CT)]["freeze_spend"] == 1_150


def _player_spend(states: list[dict], round_num: int, monkeypatch) -> int | None:
    row = _player_round_state(states)[(round_num, states[0]["steam_id_64"])]
    boundary = {
        k: row[k] for k in ("freeze_start_money", "freeze_end_money", "freeze_start_event_id", "freeze_end_event_id")
    }
    return _fact_player_round_freeze_spend(boundary, monkeypatch, round_num=round_num)


def test_player_round_one_start_recorded_after_purchases_has_no_spend(monkeypatch) -> None:
    """2394683/3 round 1, 76561198990000007: start 35 with 150 money and 850 equipment, freeze
    end 349 with 200. Before: spend -50 (the case that prompted this test)."""
    states = [
        _state(1, "freeze_time_start", 1, 35, 150, equipment=850),
        _state(2, "round_start", 1, 35, 150, equipment=850),
        _state(3, "freeze_time_end", 1, 349, 200, equipment=850),
    ]

    assert _player_spend(states, 1, monkeypatch) is None


def test_player_round_one_late_start_without_a_change_has_no_spend(monkeypatch) -> None:
    """2397937/3 round 1, a player at 150 money and 850 equipment at both ends. Before: 0."""
    states = [_state(1, "freeze_time_start", 1, 35, 150, equipment=850), _state(2, "freeze_time_end", 1, 352, 150, equipment=850)]

    assert _player_spend(states, 1, monkeypatch) is None


def test_player_who_had_not_bought_yet_keeps_his_spend_in_a_late_demo(monkeypatch) -> None:
    """The rule is per player: in the same late demo a player still at 800 and the default pistol
    at tick 35 buys after it, and his spend is whole (800 -> 150)."""
    states = [_state(1, "freeze_time_start", 1, 35, 800, equipment=200), _state(2, "freeze_time_end", 1, 352, 150, equipment=850)]

    assert _player_spend(states, 1, monkeypatch) == 650


def test_player_round_one_round_start_fallback_below_the_start_money_has_no_spend(monkeypatch) -> None:
    """2394818/3 round 1, 76561198990000012: round_start 6,424 with 500 and the default pistol
    (a purchase already made), freeze end 7,703 with 0."""
    states = [_state(1, "round_start", 1, 6_424, 500, equipment=200), _state(2, "freeze_time_end", 1, 7_703, 0, equipment=400)]

    assert _player_spend(states, 1, monkeypatch) is None


def test_player_low_start_money_after_round_one_keeps_the_spend(monkeypatch) -> None:
    states = [_state(1, "freeze_time_start", 2, 9_000, 150, equipment=200), _state(2, "freeze_time_end", 2, 10_280, 150)]

    assert _player_spend(states, 2, monkeypatch) == 0


# --------------------------------------------------------------------------
# int_player_round_state -> fact_player_round
# --------------------------------------------------------------------------


def test_player_last_round_does_not_take_the_end_of_match_freeze_start(monkeypatch) -> None:
    """2396999/2 round 18: freeze end 113,421 (money 1,000), round_end 120,884, end-of-match
    freeze_time_start 120,884 (money 400). Before: start 120,884, spend -600."""
    states = [
        _state(1, "freeze_time_end", 18, 113_421, 1_000),
        _state(2, "round_end", 18, 120_884, 400),
        _state(3, "freeze_time_start", 18, 120_884, 400),
    ]
    row = _player_round_state(states)[(18, states[0]["steam_id_64"])]

    assert row["freeze_start_event_id"] is None
    assert row["freeze_start_tick"] is None
    assert row["freeze_start_money"] is None
    assert (row["freeze_end_tick"], row["freeze_end_money"]) == (113_421, 1_000)
    boundary = {
        k: row[k] for k in ("freeze_start_money", "freeze_end_money", "freeze_start_event_id", "freeze_end_event_id")
    }
    assert _fact_player_round_freeze_spend(boundary, monkeypatch) is None


def test_player_normal_round_is_unchanged_by_the_bound(monkeypatch) -> None:
    states = [
        _state(1, "freeze_time_start", 2, 112_141, 4_500),
        _state(2, "freeze_time_end", 2, 113_421, 1_000),
        _state(3, "freeze_time_start", 2, 120_884, 400),
    ]
    row = _player_round_state(states)[(2, states[0]["steam_id_64"])]

    assert (row["freeze_start_tick"], row["freeze_start_money"]) == (112_141, 4_500)
    boundary = {
        k: row[k] for k in ("freeze_start_money", "freeze_end_money", "freeze_start_event_id", "freeze_end_event_id")
    }
    assert _fact_player_round_freeze_spend(boundary, monkeypatch) == 3_500


def test_player_round_one_restart_freeze_start_does_not_replace_the_round_start() -> None:
    """Round 1: round_start 4,382 (800), freeze end 5,661 (150), a later freeze_time_start 6,247
    (800). The freeze start is the round_start row, the only candidate before the freeze end."""
    states = [
        _state(1, "round_start", 1, 4_382, 800),
        _state(2, "freeze_time_end", 1, 5_661, 150),
        _state(3, "freeze_time_start", 1, 6_247, 800),
    ]
    row = _player_round_state(states)[(1, states[0]["steam_id_64"])]

    assert (row["freeze_start_tick"], row["freeze_start_money"]) == (4_382, 800)
    assert (row["freeze_start_money"] - row["freeze_end_money"]) == 650


def test_player_start_row_without_a_freeze_end_is_missing() -> None:
    states = [_state(1, "freeze_time_start", 18, 100, 4_000), _state(2, "round_end", 18, 900, 3_000)]
    row = _player_round_state(states)[(18, states[0]["steam_id_64"])]

    assert row["freeze_start_event_id"] is None
    assert row["freeze_end_event_id"] is None
    assert row["end_state_tick"] == 900


# --------------------------------------------------------------------------
# int_round_base freeze markers (N13)
# --------------------------------------------------------------------------

ROUND_EVENTS_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "start_tick": "BIGINT",
    "end_tick": "BIGINT",
    "round_end_reason": "INTEGER",
    "round_end_reason_name": "VARCHAR",
    "round_duration_seconds": "DOUBLE",
    "ct_score": "INTEGER",
    "t_score": "INTEGER",
    "winner_team_id": "INTEGER",
    "winner_team": "VARCHAR",
    "winner_clan_name": "VARCHAR",
    "objective": "VARCHAR",
    "ct_clan_name": "VARCHAR",
    "t_clan_name": "VARCHAR",
}
MATCH_METADATA_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "match_date": "DATE",
    "match_key": "VARCHAR",
    "match_datetime": "TIMESTAMP",
    "map_name": "VARCHAR",
    "event_key": "VARCHAR",
    "event_name": "VARCHAR",
    "team1_key": "VARCHAR",
    "team2_key": "VARCHAR",
    "team1_name": "VARCHAR",
    "team2_name": "VARCHAR",
    "team1_hltv_id": "INTEGER",
    "team2_hltv_id": "INTEGER",
}
FREEZE_EVENTS_TYPES = {
    "match_id": "BIGINT",
    "map_partition": "BIGINT",
    "round_num": "INTEGER",
    "match_date": "DATE",
    "tick": "BIGINT",
    "old_is_freezetime": "BOOLEAN",
    "new_is_freezetime": "BOOLEAN",
    "is_aborted_instance": "BOOLEAN",
    "is_post_round": "BOOLEAN",
}


def _freeze_transition(round_num, kind, tick, *, aborted=False, post_round=False) -> dict:
    """kind 'start' = false -> true (freeze begins), 'end' = true -> false."""
    return {
        "match_id": MATCH_ID,
        "map_partition": MAP_PARTITION,
        "round_num": round_num,
        "match_date": MATCH_DATE,
        "tick": tick,
        "old_is_freezetime": kind == "end",
        "new_is_freezetime": kind == "start",
        "is_aborted_instance": aborted,
        "is_post_round": post_round,
    }


def _round_base_markers(rounds: dict[int, int], freezes: list[dict]) -> dict[int, tuple[int, int]]:
    """Run the REAL int_round_base SQL; rounds = {round_num: start_tick}; returns the markers."""
    macros = macro_source("gold_scope_predicate.sql")
    body = (MODELS_DIR / "int_round_base.sql").read_text(encoding="utf-8")
    env = Environment()
    env.globals["config"] = lambda **_kw: ""
    env.globals["source"] = lambda _schema, table: f"silver_{table}"
    env.globals["ref"] = lambda name: name
    env.globals["var"] = lambda name, default=None: WINDOW.get(name, default)
    install_window(env, WINDOW)
    sql = env.from_string(macros + "\n" + body).render()
    con = duckdb.connect(":memory:")
    try:
        _create(
            con,
            "silver_round_events",
            ROUND_EVENTS_TYPES,
            [
                {
                    "match_id": MATCH_ID,
                    "map_partition": MAP_PARTITION,
                    "round_num": n,
                    "match_date": MATCH_DATE,
                    "start_tick": start,
                    "end_tick": start + 100_000,
                }
                for n, start in rounds.items()
            ],
        )
        _create(
            con,
            "silver_match_metadata",
            MATCH_METADATA_TYPES,
            [{"match_id": MATCH_ID, "map_partition": MAP_PARTITION, "match_date": MATCH_DATE}],
        )
        _create(con, "silver_freeze_events", FREEZE_EVENTS_TYPES, freezes)
        _create(con, "int_rejected_map_keys", {"match_id": "BIGINT", "map_partition": "BIGINT"}, [])
        out = con.execute(sql).fetchall()
        names = [d[0] for d in con.description]
    finally:
        con.close()
    rows = [dict(zip(names, r)) for r in out]
    return {r["round_num"]: (r["freeze_start_tick"], r["freeze_end_tick"]) for r in rows}


def test_round_base_start_marker_ignores_the_end_of_match_freeze_start() -> None:
    """9100012-style last round: no start transition before the freeze end; the only one is at the
    round's end tick (270,712, after the end 262,515). The start falls back to the round start."""
    freezes = [
        _freeze_transition(18, "end", 262_515),
        _freeze_transition(18, "start", 270_712),
    ]
    assert _round_base_markers({18: 250_790}, freezes) == {18: (250_790, 262_515)}


def test_round_base_markers_read_the_live_instance_not_the_aborted_attempt() -> None:
    """2389470/3 round 18, a split demo: the live round starts at tick 31 and ends its freeze at
    1,383; the aborted attempt's start transition sits at 158,500."""
    freezes = [
        _freeze_transition(18, "end", 1_383),
        _freeze_transition(18, "start", 158_500, aborted=True),
        _freeze_transition(18, "end", 159_900, aborted=True),
    ]
    assert _round_base_markers({18: 31}, freezes) == {18: (31, 1_383)}


def test_round_base_end_marker_prefers_the_live_row_over_an_earlier_aborted_one() -> None:
    freezes = [
        _freeze_transition(3, "start", 400, aborted=True),
        _freeze_transition(3, "end", 500, aborted=True),
        _freeze_transition(3, "start", 1_000),
        _freeze_transition(3, "end", 2_000),
    ]
    assert _round_base_markers({3: 900}, freezes) == {3: (1_000, 2_000)}


def test_round_base_normal_round_is_unchanged_by_the_end_of_match_start() -> None:
    freezes = [
        _freeze_transition(30, "start", 1_000),
        _freeze_transition(30, "end", 2_000),
        _freeze_transition(30, "start", 9_000),
    ]
    assert _round_base_markers({30: 900}, freezes) == {30: (1_000, 2_000)}


def test_round_base_without_any_freeze_row_keeps_the_round_start_fallback() -> None:
    assert _round_base_markers({7: 500}, []) == {7: (500, 500)}


def test_round_base_round_with_only_aborted_freeze_rows_keeps_them_as_the_fallback() -> None:
    freezes = [_freeze_transition(8, "start", 100, aborted=True), _freeze_transition(8, "end", 200, aborted=True)]
    assert _round_base_markers({8: 50}, freezes) == {8: (100, 200)}


@pytest.mark.parametrize("flag", ["is_aborted_instance", "is_post_round"])
def test_round_base_null_instance_flags_count_as_live(flag: str) -> None:
    freezes = [
        {**_freeze_transition(2, "start", 100), flag: None},
        {**_freeze_transition(2, "end", 200), flag: None},
        _freeze_transition(2, "end", 150, aborted=True),
    ]
    assert _round_base_markers({2: 50}, freezes) == {2: (100, 200)}
