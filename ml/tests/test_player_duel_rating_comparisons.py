"""Comparison baselines and ranking-quality reports.

Part 1 tests the three external baselines and the team-rank lookup on small hand-built tables whose expected
values are worked out by hand in the comments.  Part 2 tests the ranking-quality reports on hand-built lists (the
fit and the ranking are replaced by lists written down in the test, so every count is known).  Part 3 runs
``evaluate`` on the synthetic world of ``test_player_duel_rating_evaluation`` and checks that every comparison is
in the report, that nothing dated after an as-of day reaches a baseline, and that no baseline reaches the model.
"""
from __future__ import annotations

import ast
import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Sequence

import numpy as np
import pyarrow as pa
import pytest

from test_player_duel_rating_evaluation import (  # noqa: E402
    DAYS, FIRST_AS_OF, LOCKBOX_END, LOCKBOX_START, START, World, build_world, comparison_sources,
    make_config, run_evaluation)
from test_player_duel_rating_extraction import _config, _rankings  # noqa: E402
from test_player_duel_rating_publication import server  # noqa: E402,F401  (the scratch Postgres fixture)

from player_duel_rating import comparison_baselines as cb  # noqa: E402
from player_duel_rating import duel_extraction as de  # noqa: E402
from player_duel_rating import evaluation as evaluation_module  # noqa: E402
from player_duel_rating import ranking_quality as rq  # noqa: E402
from player_duel_rating.duel_strength_fit import DuelTable  # noqa: E402
from player_duel_rating.evaluation import EvaluationReport, evaluate  # noqa: E402
from player_duel_rating.ranking import RankingEvidence  # noqa: E402

EPOCH = date(1970, 1, 1)


def day_of(value: date) -> int:
    return (value - EPOCH).days


D = date(2026, 3, 10)


def legacy_table(rows: list[tuple[Any, ...]]) -> pa.Table:
    """Rows are (steam, name, match date, datetime, dashboard, conservative, provisional)."""
    columns = list(zip(*rows)) if rows else [()] * len(cb.LEGACY_SCHEMA)
    return pa.table({f.name: pa.array(c, f.type) for f, c in zip(cb.LEGACY_SCHEMA, columns)})


def hltv_table(rows: list[tuple[Any, ...]]) -> pa.Table:
    """Rows are (match key, map order, player hltv id, team hltv id, match date, rating)."""
    columns = list(zip(*rows)) if rows else [()] * len(cb.HLTV_SCHEMA)
    return pa.table({f.name: pa.array(c, f.type) for f, c in zip(cb.HLTV_SCHEMA, columns)})


def legacy_row(steam: int, when: date, conservative: float, dashboard: float = 50.0, provisional: bool = False,
               hour: int = 12, name: str | None = None) -> tuple[Any, ...]:
    return (steam, name or f"p{steam}", when, datetime(when.year, when.month, when.day, hour), dashboard,
            conservative, provisional)


# ------------------------------------------------------------------ team ranks


RANKS = _rankings([
    (1, date(2026, 3, 1), 1, 5), (2, date(2026, 3, 10), 1, 3), (3, date(2026, 3, 10), 1, 4),  # two rows on 03-10
    (4, date(2026, 3, 5), 2, 20), (5, date(2026, 3, 5), 3, None)])


def ranks_at(lookup: cb.RankLookup, team: int, when: date) -> float:
    return float(lookup.rank_at(np.array([team]), np.array([day_of(when)]))[0])


def test_a_team_rank_is_the_latest_snapshot_strictly_before_the_day() -> None:
    lookup = cb.RankLookup(RANKS, day_of(date(2026, 12, 31)))

    assert math.isnan(ranks_at(lookup, 1, date(2026, 3, 1)))  # the snapshot of that very day is not yet known
    assert ranks_at(lookup, 1, date(2026, 3, 2)) == 5
    assert ranks_at(lookup, 1, date(2026, 3, 10)) == 5  # the 03-10 snapshot is not before 03-10
    assert ranks_at(lookup, 1, date(2026, 3, 11)) == 4  # two rows on 03-10: the higher ranking key wins
    assert ranks_at(lookup, 2, date(2026, 3, 6)) == 20
    assert math.isnan(ranks_at(lookup, 3, date(2026, 4, 1)))  # a snapshot without a rank says nothing
    assert math.isnan(ranks_at(lookup, 99, date(2026, 4, 1))) and math.isnan(ranks_at(lookup, -1, date(2026, 4, 1)))


def test_the_lowest_rank_and_the_unranked_fill_use_only_snapshots_before_the_day() -> None:
    lookup = cb.RankLookup(RANKS, day_of(date(2026, 12, 31)))

    assert lookup.lowest_rank_before(day_of(date(2026, 3, 1))) == 0
    assert lookup.lowest_rank_before(day_of(date(2026, 3, 2))) == 5
    assert lookup.lowest_rank_before(day_of(date(2026, 3, 6))) == 20
    assert lookup.lowest_rank_before(day_of(date(2026, 3, 11))) == 20
    filled = lookup.fill_unranked(np.array([3.0, np.nan]), day_of(date(2026, 3, 6)))
    assert filled.tolist() == [3.0, 21.0]  # one place below the lowest rank seen before the day


def test_ranks_dated_on_or_after_the_limit_never_enter_the_lookup() -> None:
    lookup = cb.RankLookup(RANKS, day_of(date(2026, 3, 10)))  # limit: the 03-10 snapshots are cut

    assert ranks_at(lookup, 1, date(2026, 6, 1)) == 5


# ------------------------------------------------------------------ player_strength_v1 as-of ratings


LEGACY_ROWS = [
    legacy_row(1, date(2026, 3, 1), 10.0, 60.0, provisional=True, name="One"),
    legacy_row(1, date(2026, 3, 5), 20.0, 70.0, hour=9),
    legacy_row(1, date(2026, 3, 5), 22.0, 72.0, hour=18),  # later the same day: the latest snapshot
    legacy_row(1, date(2026, 3, 20), 30.0, 80.0),
    legacy_row(2, date(2026, 3, 3), 25.0, 65.0, name="Two"),
    legacy_row(3, date(2026, 3, 2), 40.0, 90.0),
    legacy_row(4, date(2026, 3, 3), 25.0, 61.0),  # same conservative rating as player 2
]


def test_the_legacy_snapshot_is_the_latest_one_strictly_before_the_day() -> None:
    history = cb.LegacyHistory(legacy_table(LEGACY_ROWS), day_of(date(2026, 12, 31)))

    on_the_day = history.snapshot_before(day_of(date(2026, 3, 5)))
    assert dict(zip(on_the_day.steam_id.tolist(), on_the_day.conservative_rating.tolist())) == {
        1: 10.0, 2: 25.0, 3: 40.0, 4: 25.0}  # player 1's 03-05 snapshots are not yet known on 03-05
    next_day = history.snapshot_before(day_of(date(2026, 3, 6)))
    by_player = dict(zip(next_day.steam_id.tolist(), zip(next_day.conservative_rating.tolist(),
                                                         next_day.dashboard_rating.tolist(), next_day.name)))
    assert by_player[1] == (22.0, 72.0, "p1")
    assert by_player[2] == (25.0, 65.0, "Two")


def test_the_legacy_leaderboard_is_established_active_players_by_conservative_rating() -> None:
    history = cb.LegacyHistory(legacy_table(LEGACY_ROWS), day_of(date(2026, 12, 31)))

    # 03-06: player 1 (22, 1 day old), 2 (25, 3 days), 3 (40, 4 days), 4 (25, 3 days); ties by SteamID.
    assert history.ranked_before(day_of(date(2026, 3, 6)), 5).steam_id.tolist() == [3, 2, 4, 1]
    # Within 3 days player 3 (4 days old) is inactive.
    assert history.ranked_before(day_of(date(2026, 3, 6)), 3).steam_id.tolist() == [2, 4, 1]
    # 03-04: player 1's latest snapshot (03-01) is provisional, so it is left out.
    assert history.ranked_before(day_of(date(2026, 3, 4)), 5).steam_id.tolist() == [3, 2, 4]


def test_legacy_rows_on_or_after_the_limit_never_enter_the_history() -> None:
    cut = cb.LegacyHistory(legacy_table(LEGACY_ROWS), day_of(date(2026, 3, 5)))
    plain = cb.LegacyHistory(legacy_table([r for r in LEGACY_ROWS if r[2] < date(2026, 3, 5)]), day_of(date(2026, 12, 31)))

    late = day_of(date(2026, 6, 1))
    assert cut.snapshot_before(late).conservative_rating.tolist() == plain.snapshot_before(late).conservative_rating.tolist()
    assert cut.ranked_before(late, 10_000).steam_id.tolist() == plain.ranked_before(late, 10_000).steam_id.tolist()


# ------------------------------------------------------------------ HLTV Rating 3.0 weighted by opponent strength


HLTV_RANKS = _rankings([(1, date(2026, 3, 1), 20, 3), (2, date(2026, 3, 1), 30, 7)])
HLTV_ROWS = [
    # map A (03-02): team 10 (players 101, 102) beat team 20 (player 201)
    (1, 1, 101, 10, date(2026, 3, 2), 1.2), (1, 1, 102, 10, date(2026, 3, 2), 1.0), (1, 1, 201, 20, date(2026, 3, 2), 0.8),
    # map B (03-04): team 10 (player 101) against team 30 (player 301)
    (2, 1, 101, 10, date(2026, 3, 4), 1.4), (2, 1, 301, 30, date(2026, 3, 4), 1.0),
    # map C (03-06): player 101 against team 40, which has no rank
    (3, 1, 101, 10, date(2026, 3, 6), 1.6), (3, 1, 401, 40, date(2026, 3, 6), 1.1)]


def hltv_values(rows: list[tuple[Any, ...]], when: date, window: int, rankings: pa.Table = HLTV_RANKS,
                limit: date = date(2026, 12, 31)) -> dict[int, float]:
    ranks = cb.RankLookup(rankings, day_of(limit))
    players, values = cb.Hltv3History(hltv_table(rows), day_of(limit)).values_before(day_of(when), window, ranks)
    return dict(zip(players.tolist(), values.tolist()))


def test_hltv_rating3_is_the_mean_rating_weighted_by_the_opponents_rank() -> None:
    values = hltv_values(HLTV_ROWS[:5], date(2026, 3, 10), 30)  # maps A and B only

    # Weight 1 / log2(rank + 1): opponent rank 3 -> 1/2, rank 7 -> 1/3.  Player 101: (1.2/2 + 1.4/3) / (1/2 + 1/3) = 1.28.
    assert values[101] == pytest.approx(1.28)
    assert values[102] == pytest.approx(1.0) and values[201] == pytest.approx(0.8) and values[301] == pytest.approx(1.0)


def test_an_unranked_opponent_weighs_as_one_place_below_the_lowest_rank_before_the_day() -> None:
    values = hltv_values(HLTV_ROWS, date(2026, 3, 10), 30)

    # The lowest rank before 03-10 is 7, so the unranked team 40 counts as rank 8: weight 1 / log2(9).
    w_a, w_b, w_c = 1 / math.log2(4), 1 / math.log2(8), 1 / math.log2(9)
    assert values[101] == pytest.approx((1.2 * w_a + 1.4 * w_b + 1.6 * w_c) / (w_a + w_b + w_c))
    assert values[401] == pytest.approx(1.1)  # opponent team 10 has no rank either; one map: the weight cancels


def test_hltv_maps_older_than_the_window_do_not_count() -> None:
    values = hltv_values(HLTV_ROWS, date(2026, 3, 10), 5)  # 03-05 to 03-09: only map C

    assert values == {101: pytest.approx(1.6), 401: pytest.approx(1.1)}


def test_hltv_rows_and_ranks_dated_on_or_after_the_day_do_not_change_the_value() -> None:
    base = hltv_values(HLTV_ROWS, date(2026, 3, 10), 30)
    later_rows = HLTV_ROWS + [(9, 1, 101, 10, date(2026, 3, 10), 3.0), (9, 1, 901, 20, date(2026, 3, 10), 0.1),
                              (10, 1, 101, 10, date(2026, 3, 20), 3.0), (10, 1, 301, 30, date(2026, 3, 20), 0.1)]
    later_ranks = _rankings([(1, date(2026, 3, 1), 20, 3), (2, date(2026, 3, 1), 30, 7),
                             (3, date(2026, 3, 2), 20, 1), (4, date(2026, 3, 10), 30, 90)])  # rank changes on or after the map day

    assert hltv_values(later_rows, date(2026, 3, 10), 30, later_ranks) == {k: pytest.approx(v) for k, v in base.items()}
    # Positive control: the same rows one day earlier in time would count.
    moved = [(9, 1, 101, 10, date(2026, 3, 9), 3.0), (9, 1, 901, 20, date(2026, 3, 9), 0.1)]
    assert hltv_values(HLTV_ROWS + moved, date(2026, 3, 10), 30)[101] != pytest.approx(base[101])


def test_hltv_rows_after_the_evaluation_limit_never_enter_the_history() -> None:
    late = HLTV_ROWS + [(10, 1, 101, 10, date(2026, 3, 8), 3.0), (10, 1, 301, 30, date(2026, 3, 8), 0.1)]

    cut = hltv_values(late, date(2026, 6, 1), 400, limit=date(2026, 3, 8))
    plain = hltv_values(HLTV_ROWS, date(2026, 6, 1), 400, limit=date(2026, 3, 8))

    assert cut == {k: pytest.approx(v) for k, v in plain.items()}


# ------------------------------------------------------------------ map predictors


@dataclass(frozen=True)
class FakeMaps:
    row_map: np.ndarray
    row_player: np.ndarray
    row_slot: np.ndarray
    team_zero: np.ndarray
    team_one: np.ndarray


def three_maps() -> FakeMaps:
    """Map 0: team 10 (players 0-4) against team 20 (players 5-9); map 1: team 20 against unranked 30; map 2: 30 against 40."""
    players = np.tile(np.arange(10), 3)
    return FakeMaps(np.repeat(np.arange(3), 10), players, np.tile(np.repeat([0, 1], 5), 3),
                    np.array([10, 20, 30]), np.array([20, 30, 40]))


MAP_DAY = D
STEAM = np.arange(1001, 1011)
HLTV_IDS = np.arange(501, 511)
PREDICTOR_RANKS = _rankings([(1, date(2026, 2, 18), 10, 3), (2, date(2026, 2, 18), 20, 12)])


def predictors(legacy_rows: list[tuple[Any, ...]], hltv_rows: list[tuple[Any, ...]], limit: date = date(2026, 12, 31),
               rankings: pa.Table = PREDICTOR_RANKS) -> cb.ExternalBaselines:
    config = _config()
    return cb.ExternalBaselines(config, STEAM, HLTV_IDS, cb.LegacyHistory(legacy_table(legacy_rows), day_of(limit)),
                                cb.Hltv3History(hltv_table(hltv_rows), day_of(limit)),
                                cb.RankLookup(rankings, day_of(limit)))


# Players 1001-1005 (team A) hold 60, players 1006-1009 (team B) hold 50, player 1010 has no legacy rating.
PREDICTOR_LEGACY = ([legacy_row(1001 + i, date(2026, 3, 1), 40.0, 60.0) for i in range(5)]
                    + [legacy_row(1006 + i, date(2026, 3, 1), 30.0, 50.0) for i in range(4)])
# One map on 02-28: team A players rate 1.2 each, the four team B players with a rating 1.0 each; player 510 has none.
PREDICTOR_HLTV = ([(1, 1, 501 + i, 10, date(2026, 2, 28), 1.2) for i in range(5)]
                  + [(1, 1, 506 + i, 20, date(2026, 2, 28), 1.0) for i in range(4)])


def test_the_legacy_predictor_is_the_difference_of_mean_ratings_with_the_mean_for_a_missing_player() -> None:
    scores = predictors(PREDICTOR_LEGACY, PREDICTOR_HLTV).map_scores(three_maps(), day_of(MAP_DAY))[cb.LEGACY_BASELINE]

    # Team A mean 60.  Team B: four players at 50 and one without a rating, who counts as the mean of the nine
    # rated players, (5 * 60 + 4 * 50) / 9 = 55.555...: (200 + 55.555...) / 5 = 51.111...  Difference 8.888...
    assert scores[0] == pytest.approx(60.0 - (200.0 + 500.0 / 9.0) / 5.0)
    assert scores[0] == pytest.approx(8.8888889)


def test_the_hltv_predictor_is_the_difference_of_mean_weighted_ratings_with_the_mean_for_a_missing_player() -> None:
    scores = predictors(PREDICTOR_LEGACY, PREDICTOR_HLTV).map_scores(three_maps(), day_of(MAP_DAY))[cb.HLTV_BASELINE]

    # Team A mean 1.2.  Team B: 4 * 1.0 plus the mean over the nine rated players, (5 * 1.2 + 4 * 1.0) / 9 = 1.1111:
    # (4 + 1.1111) / 5 = 1.02222.  Difference 0.17778.  (One map per player, so the opponent weights cancel.)
    assert scores[0] == pytest.approx(1.2 - (4.0 + 10.0 / 9.0) / 5.0)
    assert scores[0] == pytest.approx(0.1777778, abs=1e-6)


def test_the_rank_predictor_picks_the_better_ranked_team_and_ties_two_unranked_teams() -> None:
    scores = predictors(PREDICTOR_LEGACY, PREDICTOR_HLTV).map_scores(three_maps(), day_of(MAP_DAY))[cb.RANK_BASELINE]

    # Map 0: rank 3 against rank 12 -> team 0 (slot 0) favoured: +1.  Map 1: rank 12 against an unranked team, which
    # counts as rank 13 -> +1.  Map 2: two unranked teams -> tie, 0.
    assert scores.tolist() == [1.0, 1.0, 0.0]
    flipped = _rankings([(1, date(2026, 2, 18), 10, 30), (2, date(2026, 2, 18), 20, 12)])
    assert predictors(PREDICTOR_LEGACY, PREDICTOR_HLTV, rankings=flipped).map_scores(
        three_maps(), day_of(MAP_DAY))[cb.RANK_BASELINE][0] == -1.0


def snapshot(scores: dict[str, np.ndarray]) -> dict[str, list[float]]:
    return {name: [float(v) for v in values] for name, values in scores.items()}


LATE_LEGACY = [legacy_row(1001 + i, date(2026, 3, 10), 99.0, 5.0) for i in range(5)] \
    + [legacy_row(1006, date(2026, 3, 25), 0.0, 99.0)]
LATE_HLTV = ([(7, 1, 501 + i, 10, date(2026, 3, 10), 0.1) for i in range(5)]
             + [(7, 1, 506 + i, 20, date(2026, 3, 10), 3.0) for i in range(4)]
             + [(8, 1, 501 + i, 10, date(2026, 3, 30), 0.1) for i in range(5)]
             + [(8, 1, 506 + i, 20, date(2026, 3, 30), 3.0) for i in range(4)])
LATE_RANKS = _rankings([(1, date(2026, 2, 18), 10, 3), (2, date(2026, 2, 18), 20, 12),
                        (3, date(2026, 3, 10), 10, 80), (4, date(2026, 3, 11), 20, 1)])


def test_no_baseline_changes_when_data_dated_on_or_after_the_as_of_day_is_added() -> None:
    day = day_of(MAP_DAY)
    plain = predictors(PREDICTOR_LEGACY, PREDICTOR_HLTV, rankings=PREDICTOR_RANKS).map_scores(three_maps(), day)

    with_late = predictors(PREDICTOR_LEGACY + LATE_LEGACY, PREDICTOR_HLTV + LATE_HLTV,
                           rankings=LATE_RANKS).map_scores(three_maps(), day)

    assert snapshot(with_late) == snapshot(plain)  # one assertion per baseline: all three scores are equal


@pytest.mark.parametrize("name, legacy, hltv, rankings", [
    (cb.LEGACY_BASELINE, [legacy_row(1001 + i, date(2026, 3, 9), 99.0, 5.0) for i in range(5)], [], PREDICTOR_RANKS),
    (cb.HLTV_BASELINE, [], [(7, 1, 501 + i, 10, date(2026, 3, 9), 0.1) for i in range(5)]
     + [(7, 1, 506 + i, 20, date(2026, 3, 9), 3.0) for i in range(4)], PREDICTOR_RANKS),
    (cb.RANK_BASELINE, [], [], _rankings([(1, date(2026, 2, 18), 10, 3), (2, date(2026, 2, 18), 20, 12),
                                         (3, date(2026, 3, 9), 10, 80)])),
])
def test_the_same_data_one_day_earlier_does_change_the_baseline(name: str, legacy: list[Any], hltv: list[Any],
                                                                  rankings: pa.Table) -> None:
    day = day_of(MAP_DAY)
    plain = predictors(PREDICTOR_LEGACY, PREDICTOR_HLTV).map_scores(three_maps(), day)[name]

    earlier = predictors(PREDICTOR_LEGACY + legacy, PREDICTOR_HLTV + hltv, rankings=rankings).map_scores(
        three_maps(), day)[name]

    assert earlier.tolist() != plain.tolist()  # the leakage test above can fail: data before the day is used


def test_the_evaluation_limit_cuts_every_baseline_source_before_any_date_is_asked() -> None:
    day = day_of(date(2026, 6, 1))  # asked far after the limit
    limit = date(2026, 3, 10)
    plain = predictors(PREDICTOR_LEGACY, PREDICTOR_HLTV, limit, PREDICTOR_RANKS).map_scores(three_maps(), day)

    with_late = predictors(PREDICTOR_LEGACY + LATE_LEGACY, PREDICTOR_HLTV + LATE_HLTV, limit, LATE_RANKS).map_scores(
        three_maps(), day)

    assert snapshot(with_late) == snapshot(plain)


# ------------------------------------------------------------------ ranking-quality reports on listed players


def quality_inputs(config_overrides: dict[str, Any], lists: dict[tuple[int, int, float], list[list[int]]] | None = None,
                   player_maps: Sequence[tuple[int, int, int | None]] | None = None, steam: list[int] | None = None,
                   unranked: list[bool] | None = None, legacy_rows: list[tuple[Any, ...]] | None = None,
                   rankings: pa.Table | None = None) -> rq.QualityInputs:
    config = _config(**config_overrides)
    steam_ids = np.array(steam if steam is not None else [11, 12, 13, 14, 15, 16], dtype=np.int64)
    maps = player_maps if player_maps is not None else []
    table = pa.table({"player_idx": pa.array([m[0] for m in maps], pa.int32()),
                      "day": pa.array([m[1] for m in maps], pa.int32()),
                      "team_hltv_id": pa.array([m[2] for m in maps], pa.int64())})
    duels = DuelTable(np.zeros(3, dtype=np.int32), np.ones(3, dtype=np.int32), np.zeros((3, 0), dtype=np.float32), (),
                      np.array([1, 2, 3]), np.full(len(steam_ids), np.nan))
    empty = np.zeros(0, dtype=np.int32)
    evidence = RankingEvidence(empty, empty, empty, empty, empty, pa.array(steam_ids), pa.array([0] * len(steam_ids)),
                               pa.array(["x"] * len(steam_ids)))
    limit = date(2026, 12, 31)
    return rq.QualityInputs(
        config, duels, evidence, steam_ids, np.array(unranked if unranked is not None else [False] * len(steam_ids)),
        rq.PlayerTeams(table, len(steam_ids)), cb.LegacyHistory(legacy_table(legacy_rows or []), day_of(limit)),
        cb.RankLookup(rankings if rankings is not None else _rankings([]), day_of(limit)))


CONFIGURED_HALF_LIFE = 90


class StubModel:
    """Replaces ``fit`` and ``rank_players`` inside ``ranking_quality`` by lists written down in the test.

    ``lists`` maps (half-life, as-of day) to the ordered SteamIDs (a variant without an entry ranks like the
    configured model); the stub fit returns the configuration it was given, so the stub ranking knows which
    variant it ranks.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch, lists: dict[tuple[int, int], list[int]]) -> None:
        self.fits: list[tuple[int, int]] = []
        self.lists = lists
        monkeypatch.setattr(rq, "fit", self.fit)
        monkeypatch.setattr(rq, "rank_players", self.rank)

    def fit(self, history: Any, config: Any, as_of: int, warm_start: Any = None) -> Any:
        self.fits.append((config.model.half_life_days, as_of))
        return config

    def rank(self, result: Any, evidence: Any, config: Any, as_of: int) -> pa.Table:
        steam = self.lists.get((result.model.half_life_days, as_of), self.lists[(CONFIGURED_HALF_LIFE, as_of)])
        return pa.table({"steam_id": pa.array(steam, pa.int64())})


DAY_ONE, DAY_TWO = day_of(date(2026, 3, 10)), day_of(date(2026, 3, 17))
TEAM_MAPS = [
    (0, DAY_ONE - 10, 100), (1, DAY_ONE - 10, 100), (2, DAY_ONE - 10, 100),  # players 11, 12, 13: team 100
    (3, DAY_ONE - 10, 200), (4, DAY_ONE - 10, 200),  # players 14, 15: team 200
    (5, DAY_ONE - 30, 100), (5, DAY_ONE - 5, 300),  # player 16 left team 100 for team 300 before the date
    (1, DAY_ONE, 200),  # player 12 moves to team 200 on the date itself: not yet known on that day
]
TEAM_RANKS = _rankings([(1, date(2026, 1, 1), 100, 5), (2, date(2026, 1, 1), 200, 31),
                        (3, date(2026, 3, 10), 200, 1)])  # team 200 jumps to rank 1 on the date: not yet known
NEW_ORDER = [11, 14, 12, 15, 13, 16]


def test_top_players_from_top_teams_use_the_team_of_the_last_map_and_the_rank_before_the_day(
        monkeypatch: pytest.MonkeyPatch) -> None:
    StubModel(monkeypatch, {(90, DAY_ONE): NEW_ORDER})
    legacy = [legacy_row(16, date(2026, 3, 1), 50.0), legacy_row(11, date(2026, 3, 1), 40.0),
              legacy_row(14, date(2026, 3, 1), 30.0)]
    inputs = quality_inputs({"comparison.legacy_top_n": 3}, player_maps=TEAM_MAPS, legacy_rows=legacy,
                            rankings=TEAM_RANKS)

    report = rq.ranking_quality(inputs, [DAY_ONE])["top_players_from_top_teams"]

    # Teams on the date: 11, 12, 13 -> team 100 (rank 5, a top team; player 12's map on the date does not count);
    # 14, 15 -> team 200 (rank 31 before the date: not a top team); 16 -> team 300 (no rank).
    (row,) = report["per_date"]
    assert row["new"]["top20"] == {"listed": 6, "from_top_teams": 3, "team_unknown": 0}
    assert row["new"]["top50"] == {"listed": 6, "from_top_teams": 3, "team_unknown": 0}
    # Legacy list 16, 11, 14: only player 11 comes from a top team.
    assert row["legacy"]["top20"] == {"listed": 3, "from_top_teams": 1, "team_unknown": 0}
    assert report["summary"]["new"]["top20"] == {"min": 3.0, "mean": 3.0, "last": 3.0}
    assert rq.top20_from_top_teams({"top_players_from_top_teams": report}) == 3


def test_a_player_without_a_known_team_is_counted_as_not_from_a_top_team(monkeypatch: pytest.MonkeyPatch) -> None:
    StubModel(monkeypatch, {(90, DAY_ONE): [11, 99]})  # SteamID 99 is not a known player
    inputs = quality_inputs({}, player_maps=TEAM_MAPS, rankings=TEAM_RANKS)

    (row,) = rq.ranking_quality(inputs, [DAY_ONE])["top_players_from_top_teams"]["per_date"]

    assert row["new"]["top20"] == {"listed": 2, "from_top_teams": 1, "team_unknown": 1}


def test_tier_2_3_players_high_in_the_legacy_list_are_listed_with_their_new_positions(
        monkeypatch: pytest.MonkeyPatch) -> None:
    StubModel(monkeypatch, {(90, DAY_ONE): NEW_ORDER})
    # Legacy order 16, 99, 11, 14, 12: top 4 are 16, 99, 11, 14.  Outside the top-30 teams: 16 (unranked team 300),
    # 99 (unknown player) and 14 (team 200, rank 31).
    legacy = [legacy_row(16, date(2026, 3, 1), 50.0, name="Sixteen"), legacy_row(99, date(2026, 3, 1), 45.0),
              legacy_row(11, date(2026, 3, 1), 40.0), legacy_row(14, date(2026, 3, 1), 30.0, name="Fourteen"),
              legacy_row(12, date(2026, 3, 1), 20.0)]
    inputs = quality_inputs({"comparison.legacy_top_n": 4}, player_maps=TEAM_MAPS, legacy_rows=legacy,
                            rankings=TEAM_RANKS)

    report = rq.ranking_quality(inputs, [DAY_ONE])["legacy_high_players"]

    assert report["legacy_top_n"] == 4
    (row,) = report["per_date"]
    # New positions (list 11, 14, 12, 15, 13, 16): 16 -> 6, 99 -> not listed, 14 -> 2.  In the new top 4: only 14.
    assert row == {"as_of": "2026-03-10", "legacy_listed": 5, "legacy_top_n": 4, "outside_top_teams": 3,
                   "in_new_top_n": 1, "not_in_new_list": 1}
    assert [(e["legacy_position"], e["steam_id"], e["name"], e["team_hltv_id"], e["team_rank"], e["new_position"])
            for e in report["entries"]] == [
        (1, "16", "Sixteen", 300, None, 6), (2, "99", "p99", None, None, None), (4, "14", "Fourteen", 200, 31, 2)]


def test_week_to_week_movement_counts_who_stays_in_the_top_50_and_how_far_they_move(
        monkeypatch: pytest.MonkeyPatch) -> None:
    StubModel(monkeypatch, {(90, DAY_ONE): [11, 12, 13, 14, 15, 16], (90, DAY_TWO): [12, 11, 13, 16, 14, 17]})
    inputs = quality_inputs({}, player_maps=TEAM_MAPS)

    movement = rq.ranking_quality(inputs, [DAY_ONE, DAY_TWO])["rank_movement"]

    # Retained: 12, 11, 13, 16, 14 (17 entered, 15 left).  Rank changes: 12: 2->1, 11: 1->2, 13: 3->3, 16: 6->4,
    # 14: 4->5, i.e. 1, 1, 0, 2, 1: mean 1.0, largest 2.
    (step,) = movement["transitions"]
    assert step == {"from": "2026-03-10", "to": "2026-03-17", "days": 7, "retained": 5, "entered": 1, "left": 1,
                    "mean_abs_rank_change": 1.0, "max_abs_rank_change": 2}
    assert movement["list_size"] == 50 and movement["mean_retained"] == 5.0 and movement["mean_abs_rank_change"] == 1.0


def test_movement_is_measured_on_the_top_50_only(monkeypatch: pytest.MonkeyPatch) -> None:
    first = list(range(1, 61))
    second = list(range(1, 51)) + list(range(51, 61))
    second[49], second[50] = second[50], second[49]  # player 51 enters the top 50 at 50, player 50 drops to 51
    StubModel(monkeypatch, {(90, DAY_ONE): first, (90, DAY_TWO): second})
    inputs = quality_inputs({}, steam=list(range(1, 61)))

    (step,) = rq.ranking_quality(inputs, [DAY_ONE, DAY_TWO])["rank_movement"]["transitions"]

    assert (step["retained"], step["entered"], step["left"]) == (49, 1, 1)
    assert step["mean_abs_rank_change"] == 0.0 and step["max_abs_rank_change"] == 0


def test_sensitivity_reports_the_overlap_of_the_top_20_for_every_grid_variant(monkeypatch: pytest.MonkeyPatch) -> None:
    base = list(range(1, 26))
    swapped = [2, 1] + list(range(3, 26))  # same top 20 as a set
    shifted = list(range(1, 16)) + list(range(26, 36))  # top 20: 1-15 and 26-30
    lists = {(90, DAY_ONE): base, (90, DAY_TWO): base, (60, DAY_ONE): shifted, (60, DAY_TWO): shifted,
             (120, DAY_ONE): swapped, (120, DAY_TWO): base}
    stub = StubModel(monkeypatch, lists)
    inputs = quality_inputs({"comparison.sensitivity.half_life_days": [60, 90, 120],
                             "comparison.sensitivity.prior_strength": [1.0]},
                            steam=list(range(1, 36)),
                            player_maps=[(i, DAY_ONE - 5, 100) for i in range(35)],
                            rankings=_rankings([(1, date(2026, 1, 1), 100, 5)]))

    report = rq.ranking_quality(inputs, [DAY_ONE, DAY_TWO])["top20_sensitivity"]

    by_half_life = {row["half_life_days"]: row for row in report["variants"]}
    assert report["list_size"] == 20 and report["dates"] == ["2026-03-10", "2026-03-17"]
    assert (by_half_life[90]["is_configured"], by_half_life[60]["is_configured"]) == (True, False)
    assert by_half_life[90]["overlap_per_date"] == [20, 20]
    assert by_half_life[60]["overlap_per_date"] == [15, 15]
    assert by_half_life[60]["overlap"] == {"min": 15.0, "mean": 15.0, "last": 15.0}
    assert by_half_life[120]["overlap_per_date"] == [20, 20]
    assert by_half_life[60]["from_top_teams_per_date"] == [20, 20]  # every player is on the ranked team 100
    # The configured model is not refitted for its own variant: two dates for the base chain, two per other variant.
    assert sorted(stub.fits) == sorted([(90, DAY_ONE), (90, DAY_TWO), (60, DAY_ONE), (60, DAY_TWO),
                                        (120, DAY_ONE), (120, DAY_TWO)])


def test_the_unranked_prior_report_counts_listed_players_whose_prior_is_the_constant_u(
        monkeypatch: pytest.MonkeyPatch) -> None:
    StubModel(monkeypatch, {(90, DAY_ONE): NEW_ORDER})
    # Players 14 and 16 had no ranked team at their first match.
    inputs = quality_inputs({}, unranked=[False, False, False, True, False, True])

    report = rq.ranking_quality(inputs, [DAY_ONE])["unranked_prior"]

    (row,) = report["per_date"]
    assert (row["listed"], row["listed_using_u"], row["top20_using_u"], row["top50_using_u"]) == (6, 2, 2, 2)
    assert report["top20_using_u"]["mean"] == 2.0


def test_team_of_a_player_is_taken_from_maps_before_the_day_only() -> None:
    inputs = quality_inputs({}, player_maps=TEAM_MAPS)

    before = inputs.teams.at(DAY_ONE)
    after = inputs.teams.at(DAY_ONE + 1)

    assert before.tolist() == [100, 100, 100, 200, 200, 300]  # player 12 (index 1) is still on team 100
    assert after[1] == 200  # the day after, the map on DAY_ONE counts


# ------------------------------------------------------------------ evaluate: every comparison, as-of semantics


@pytest.fixture(scope="module")
def world() -> World:
    return build_world()


@pytest.fixture(scope="module")
def reports(world: World, tmp_path_factory: pytest.TempPathFactory) -> EvaluationReport:
    return run_evaluation(world, tmp_path_factory.mktemp("comparisons"), lockbox=True)


def test_every_listed_comparison_appears_in_both_sections_of_the_report(reports: EvaluationReport) -> None:
    for section in (reports.document["walk_forward"], reports.document["lockbox"]["results"]):
        predictors_ = section["baselines"]["predictors"]
        assert set(predictors_) == {"rating", cb.LEGACY_BASELINE, cb.RANK_BASELINE, cb.HLTV_BASELINE}
        assert all(m["auc"] is not None and m["log_loss"] is not None for m in predictors_.values())
        quality = section["ranking_quality"]
        assert set(quality) == {"dates", "top_players_from_top_teams", "legacy_high_players", "rank_movement",
                                "top20_sensitivity", "unranked_prior"}
        assert quality["top_players_from_top_teams"]["summary"]["legacy"]["top20"]["min"] is not None
    markdown = reports.markdown
    for heading in ("Baselines on map outcome", "Players from top-30 teams", "Tier-2/3 players",
                    "Week-to-week movement", "sensitivity", "HLTV year-end Top 20 comparison: not applicable"):
        assert heading in markdown
    assert reports.document["hltv_top_20"]["status"] == "not applicable"
    assert reports.document["hltv_top_20"]["coverage_days"] == DAYS


def test_ranking_quality_dates_follow_the_ranking_settings_in_each_section(reports: EvaluationReport) -> None:
    walk = reports.document["walk_forward"]["ranking_quality"]["dates"]
    box = reports.document["lockbox"]["results"]["ranking_quality"]["dates"]

    assert walk == [FIRST_AS_OF.isoformat()]  # first_as_of == last_as_of in the world's configuration
    assert box == [(LOCKBOX_START + timedelta(days=7 * k)).isoformat() for k in range(5)]
    assert LOCKBOX_START + timedelta(days=28) <= LOCKBOX_END


def test_the_rating_planted_from_the_truth_is_matched_by_a_legacy_rating_planted_the_same_way(
        reports: EvaluationReport) -> None:
    predictors_ = reports.document["walk_forward"]["baselines"]["predictors"]

    assert predictors_["rating"]["auc"] > 0.7
    assert predictors_[cb.LEGACY_BASELINE]["auc"] == pytest.approx(predictors_["rating"]["auc"], abs=0.05)
    assert predictors_[cb.HLTV_BASELINE]["auc"] == pytest.approx(predictors_["rating"]["auc"], abs=0.05)
    assert reports.document["walk_forward"]["baselines"]["maps_scored"] == 180


def test_top_players_from_top_teams_follow_the_hltv_rank_of_each_team(world: World, tmp_path: Path) -> None:
    # Teams 1000 and 2000 are ranked 1 and 2, teams 3000 and 4000 are ranked 40 and 50: half of the 20 players.
    rankings = _rankings([(1, START - timedelta(days=10), 1000, 1), (2, START - timedelta(days=10), 2000, 2),
                          (3, START - timedelta(days=10), 3000, 40), (4, START - timedelta(days=10), 4000, 50)])
    custom = de.DuelSources(world.silver.connection, lambda: {t: "1" for t in de.SILVER_TABLES}, lambda: rankings)

    report = evaluate(make_config(tmp_path), custom, comparison_sources(world))

    summary = report.document["walk_forward"]["ranking_quality"]["top_players_from_top_teams"]["summary"]
    assert summary["new"]["top20"]["min"] == 10 and summary["new"]["top50"]["min"] == 10
    assert summary["legacy"]["top20"]["min"] == 10  # the legacy list holds the same twenty players
    (check,) = [c for c in report.document["acceptance"]["checks"] if c["threshold"] == "min_top20_from_top30_teams"]
    assert (check["value"], check["limit"], check["passed"]) == (10, 16, False)
    assert report.passed is False
    relaxed = evaluate(make_config(tmp_path, **{"evaluation.min_top20_from_top30_teams": 10}), custom,
                       comparison_sources(world))
    (check,) = [c for c in relaxed.document["acceptance"]["checks"] if c["threshold"] == "min_top20_from_top30_teams"]
    assert check["passed"] is True and relaxed.passed is True
    high = report.document["walk_forward"]["ranking_quality"]["legacy_high_players"]
    assert high["per_date"][0]["legacy_top_n"] == 10  # comparison.legacy_top_n of the test configuration
    assert high["per_date"][0]["outside_top_teams"] == len(high["entries"])


def test_the_top_20_threshold_is_judged_per_section_on_the_worst_date(reports: EvaluationReport) -> None:
    checks = [c for c in reports.document["acceptance"]["checks"] if c["threshold"] == "min_top20_from_top30_teams"]

    assert [c["section"] for c in checks] == ["walk_forward", "lockbox"]
    assert all(c["value"] == 20 and c["limit"] == 16 and c["passed"] for c in checks)
    assert "judged_on" in checks[0]


@pytest.mark.parametrize("side", ["legacy", "hltv"])
def test_comparison_data_in_the_lockbox_period_does_not_change_the_walk_forward_section(
        world: World, reports: EvaluationReport, tmp_path: Path, side: str) -> None:
    clean = comparison_sources(world)
    lockbox_day = (LOCKBOX_START - START).days

    def poisoned() -> cb.ComparisonSources:
        legacy, hltv = clean.player_strength_history(), clean.hltv_map_ratings()
        late_legacy = legacy.filter(np.array([d >= LOCKBOX_START for d in legacy.column("match_date").to_pylist()]))
        late_hltv = hltv.filter(np.array([d >= LOCKBOX_START for d in hltv.column("match_date").to_pylist()]))
        bad_legacy = late_legacy.set_column(late_legacy.schema.get_field_index("dashboard_rating"), "dashboard_rating",
                                            pa.array([-999.0] * late_legacy.num_rows))
        bad_hltv = late_hltv.set_column(late_hltv.schema.get_field_index("rating"), "rating",
                                        pa.array([-999.0] * late_hltv.num_rows))
        return cb.ComparisonSources(
            (lambda: pa.concat_tables([legacy, bad_legacy])) if side == "legacy" else clean.player_strength_history,
            (lambda: pa.concat_tables([hltv, bad_hltv])) if side == "hltv" else clean.hltv_map_ratings)

    assert lockbox_day == 120
    report = run_evaluation(world, tmp_path, comparison=poisoned())

    plain = run_evaluation(world, tmp_path / "plain")
    assert report.document["walk_forward"] == plain.document["walk_forward"]


def hltv_rows_changed(sources_: cb.ComparisonSources, predicate: Any, rating: float) -> cb.ComparisonSources:
    table = sources_.hltv_map_ratings()
    flags = np.array([predicate(d) for d in table.column("match_date").to_pylist()])
    new = np.where(flags, rating, table.column("rating").to_numpy())
    changed = table.set_column(table.schema.get_field_index("rating"), "rating", pa.array(new))
    return cb.ComparisonSources(sources_.player_strength_history, lambda: changed)


def test_hltv_maps_from_the_last_as_of_day_onward_do_not_change_the_baseline_but_earlier_ones_do(
        world: World, reports: EvaluationReport, tmp_path: Path) -> None:
    clean = comparison_sources(world)
    last_as_of = START + timedelta(days=90)  # the second walk-forward date
    plain = reports.document["walk_forward"]["baselines"]["predictors"][cb.HLTV_BASELINE]

    after = run_evaluation(world, tmp_path / "after", comparison=hltv_rows_changed(clean, lambda d: d >= last_as_of, 0.01))
    inside = run_evaluation(world, tmp_path / "inside", comparison=hltv_rows_changed(
        clean, lambda d: START + timedelta(days=60) <= d < last_as_of, 0.01))

    assert after.document["walk_forward"]["baselines"]["predictors"][cb.HLTV_BASELINE] == plain
    changed = inside.document["walk_forward"]["baselines"]["predictors"][cb.HLTV_BASELINE]
    assert changed != plain  # rows before the second as-of day are used by it: the test has power


def test_the_hltv_and_legacy_baselines_never_reach_the_model(world: World, tmp_path: Path) -> None:
    clean = comparison_sources(world)
    empty = cb.ComparisonSources(lambda: legacy_table([]), lambda: hltv_table([]))
    garbage = hltv_rows_changed(clean, lambda d: True, 9.0)

    with_everything = run_evaluation(world, tmp_path / "a", comparison=clean)
    with_nothing = run_evaluation(world, tmp_path / "b", comparison=empty)
    with_garbage = run_evaluation(world, tmp_path / "c", comparison=garbage)

    for other in (with_nothing, with_garbage):
        for section in ("walk_forward",):
            a, b = with_everything.document[section], other.document[section]
            assert a["duel"] == b["duel"]
            assert a["map"] == b["map"]
            assert a["context_weights"] == b["context_weights"]
            assert [r["fit"] for r in a["per_date"]] == [r["fit"] for r in b["per_date"]]
            assert a["ranking_quality"]["top_players_from_top_teams"]["summary"]["new"] == \
                b["ranking_quality"]["top_players_from_top_teams"]["summary"]["new"]
    # The baselines themselves do notice (positive control).
    assert with_nothing.document["walk_forward"]["baselines"]["predictors"][cb.HLTV_BASELINE] != \
        with_everything.document["walk_forward"]["baselines"]["predictors"][cb.HLTV_BASELINE]


MODEL_MODULES = ("config", "duel_extraction", "duel_strength_fit", "ranking", "pipeline", "publication")
COMPARISON_MODULES = {"comparison_baselines", "ranking_quality"}


@pytest.mark.parametrize("module", MODEL_MODULES)
def test_no_model_module_imports_the_comparison_modules(module: str) -> None:
    source = (Path(cb.__file__).parent / f"{module}.py").read_text(encoding="utf-8")
    imported: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0] if node.level == 0 else (node.module or ""))
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[-1] for alias in node.names)

    assert not imported & COMPARISON_MODULES


def test_the_extraction_hash_does_not_depend_on_the_comparison_settings() -> None:
    from player_duel_rating.duel_extraction import extraction_hash
    base = _config()
    other = _config(**{"comparison.legacy_top_n": 3, "comparison.hltv_ratings.matches_table": "other"})

    assert base.config_hash != other.config_hash  # the report is tagged with every setting ...
    assert extraction_hash(base) == extraction_hash(other)  # ... but the duel table cache is not invalidated


def test_the_walk_forward_numbers_of_the_model_do_not_depend_on_the_comparison_grid(world: World, tmp_path: Path) -> None:
    narrow = run_evaluation(world, tmp_path / "a", {"comparison.sensitivity.half_life_days": [60],
                                                    "comparison.sensitivity.prior_strength": [0.5]})
    wide = run_evaluation(world, tmp_path / "b")

    assert narrow.document["walk_forward"]["duel"] == wide.document["walk_forward"]["duel"]
    assert [r["fit"] for r in narrow.document["walk_forward"]["per_date"]] == \
        [r["fit"] for r in wide.document["walk_forward"]["per_date"]]
    assert len(narrow.document["walk_forward"]["ranking_quality"]["top20_sensitivity"]["variants"]) == 1
    assert len(wide.document["walk_forward"]["ranking_quality"]["top20_sensitivity"]["variants"]) == 4


def test_hltv_top_20_is_not_built_when_the_demos_cover_a_year(world: World, tmp_path: Path) -> None:
    @dataclass
    class Span:
        all_day: np.ndarray

    short = evaluation_module._hltv_top20_comparison(Span(np.array([0, 100])))  # type: ignore[arg-type]
    full = evaluation_module._hltv_top20_comparison(Span(np.array([0, 364])))  # type: ignore[arg-type]
    none = evaluation_module._hltv_top20_comparison(Span(np.array([], dtype=np.int64)))  # type: ignore[arg-type]

    assert short["status"] == "not applicable" and short["coverage_days"] == 101
    assert full["status"] == "not built" and full["coverage_days"] == 365
    assert none["status"] == "not applicable" and none["coverage_days"] is None


# ------------------------------------------------------------------ the production readers, on a scratch Postgres


def test_the_database_sources_read_the_overall_legacy_rows_and_the_rating3_maps(
        request: pytest.FixtureRequest) -> None:
    import uuid

    scratch: dict[str, Any] = request.getfixturevalue("server")

    import psycopg

    schema = f"cmp_{uuid.uuid4().hex[:10]}"
    config = _config(**{"data.team_rankings.host": scratch["host"], "data.team_rankings.port": scratch["port"],
                        "data.team_rankings.database": scratch["dbname"],
                        "comparison.player_strength.schema": schema, "comparison.player_strength.relation": "legacy",
                        "comparison.hltv_ratings.schema": schema, "comparison.hltv_ratings.performances_table": "perf",
                        "comparison.hltv_ratings.matches_table": "matches"})
    credentials = de.DatabaseCredentials(scratch["user"], scratch["password"])
    with psycopg.connect(**scratch, autocommit=True) as connection:
        try:
            connection.execute(f'CREATE SCHEMA "{schema}"')
            connection.execute(
                f'CREATE TABLE "{schema}".legacy (component text, player_steam_id text, player_name text, '
                "match_date date, match_datetime timestamptz, dashboard_rating double precision, "
                "conservative_rating double precision, is_provisional boolean)")
            connection.execute(
                f'INSERT INTO "{schema}".legacy VALUES '
                "('overall', '76561198000000001', 'One', '2026-03-05', '2026-03-05 18:30:00+02', 72.5, 61.25, false), "
                "('overall', '76561198000000002', NULL, '2026-03-06', '2026-03-06 09:00:00+00', 50, 40, true), "
                "('combat', '76561198000000001', 'One', '2026-03-05', '2026-03-05 18:30:00+02', 99, 99, false), "
                "('overall', NULL, 'Nobody', '2026-03-05', '2026-03-05 18:30:00+00', 1, 1, false)")
            connection.execute(f'CREATE TABLE "{schema}".matches (match_key bigint, match_datetime timestamp)')
            connection.execute(
                f'CREATE TABLE "{schema}".perf (match_key bigint, map_order smallint, player_hltv_id int, team_hltv_id int, '
                "rating_version varchar, rating numeric(5,3))")
            connection.execute(f'INSERT INTO "{schema}".matches VALUES (1, \'2026-03-02 15:00:00\'), (2, \'2026-03-04 10:00:00\')')
            connection.execute(
                f'INSERT INTO "{schema}".perf VALUES (1, 1, 101, 10, \'3.0\', 1.234), (1, 1, 201, 20, \'3.0\', 0.8), '
                "(1, 1, 301, 20, '2.0', 0.9), (2, 1, 101, 10, '3.0', NULL), (2, 1, NULL, 10, '3.0', 1.0), "
                "(2, 2, 102, NULL, '3.0', 1.0)")

            reader = cb.database_comparison_sources(config, credentials)
            legacy = reader.player_strength_history().to_pylist()
            hltv = reader.hltv_map_ratings().to_pylist()
        finally:
            connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')

    assert sorted((r["player_steam_id"], r["player_name"], r["match_date"], r["dashboard_rating"],
                   r["conservative_rating"], r["is_provisional"]) for r in legacy) == [
        (76561198000000001, "One", date(2026, 3, 5), 72.5, 61.25, False),
        (76561198000000002, None, date(2026, 3, 6), 50.0, 40.0, True)]
    assert {r["match_datetime"] for r in legacy} == {datetime(2026, 3, 5, 16, 30), datetime(2026, 3, 6, 9, 0)}  # UTC
    assert sorted((r["match_key"], r["map_order"], r["player_hltv_id"], r["team_hltv_id"], r["match_date"], r["rating"])
                  for r in hltv) == [(1, 1, 101, 10, date(2026, 3, 2), 1.234), (1, 1, 201, 20, date(2026, 3, 2), 0.8)]
