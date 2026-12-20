"""Pre-match features on a tiny built history: formulas, the strictly-before-the-day rule, same-day matches,
unranked strength, expected lineup and its roster flag, active pool, map results.

Expected values are computed by hand from the spec's definitions and the research formulas listed in the
``map_features`` docstring (for example ``mapwr = (wins + 2) / (maps + 4)``), not with the code under test.
Ratings, Elo and duel strengths are given as built histories, so the feature formulas are checked on their own.
"""
from __future__ import annotations

from bisect import bisect_right
from datetime import date
from math import log
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

ML_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ML_ROOT))

from player_duel_rating.strength_history import PlayerStrength, StrengthsAsOf  # noqa: E402
from prematch_features.map_features import (FeatureInputs, FeatureSettings, active_pool, build_features,  # noqa: E402
                                            played_map_rows, pool_map_rows)
from prematch_features.map_results import map_results  # noqa: E402
from team_rating import EloHistory, RatingHistory  # noqa: E402

D1, D2, D3 = (pd.Timestamp(f"2026-03-0{d}") for d in (1, 2, 3))
OTHER = "<other>"
S11A, S11B, S31 = 7001, 7002, 7031


def match(key, hltv, start, t1, t2, best_of, winner, s1, s2, maps):
    start = pd.Timestamp(start)
    return dict(match_key=key, hltv_match_id=hltv, start_time=start, day=start.normalize(), hltv_event_id=1,
                event_name="Cup", best_of=best_of, team1_hltv_id=t1, team2_hltv_id=t2, winner_team_hltv_id=winner,
                team1_score=s1, team2_score=s2, maps=tuple(maps))


def matches() -> pd.DataFrame:
    rows = [match(1, 101, "2026-03-01 10:00", 1, 2, 3, 1, 2, 0, ["mirage", "dust"]),
            match(2, 102, "2026-03-02 10:00", 2, 3, 1, 3, 0, 1, ["nuke"]),
            match(3, 103, "2026-03-03 09:00", 1, 3, 3, 3, 1, 2, ["mirage", "nuke", "cobble"]),
            match(4, 104, "2026-03-03 18:00", 3, 1, 1, 1, 0, 1, ["dust"])]
    frame = pd.DataFrame(rows)
    for c in ("best_of", "team1_hltv_id", "team2_hltv_id", "winner_team_hltv_id", "team1_score", "team2_score",
              "hltv_event_id"):
        frame[c] = frame[c].astype("Int64")
    return frame


def map_outcomes() -> pd.DataFrame:
    # M3 mirage has a demo with team 3 as team A: team 3 won 13-7, so team1 (team 1) lost it.
    return pd.DataFrame({"hltv_match_id": [103], "map_name": ["mirage"], "day": [D3], "team_a_hltv_id": [3],
                         "team_b_hltv_id": [1], "a_won_map": [True], "a_final_rounds": [13], "b_final_rounds": [7]})


def vetoes() -> pd.DataFrame:
    rows = [(1, 1, 1, "REMOVED", "nuke"), (1, 2, 2, "REMOVED", "inferno"), (1, 3, 1, "PICKED", "mirage"),
            (1, 4, 2, "PICKED", "dust"), (1, 5, 2, "LEFT_OVER", "ancient"),
            (3, 1, 1, "REMOVED", "anubis")]  # day 03-03: must not count as of 03-03
    return pd.DataFrame(rows, columns=["match_key", "veto_sequence_number", "hltv_team_id", "action_type",
                                       "map_name"])


def player_maps() -> pd.DataFrame:
    rows = [(1, 1, 1, 11), (1, 1, 1, 12), (1, 2, 1, 13), (1, 1, 2, 21),  # player 13 only on M1's second map
            (2, 1, 2, 21), (2, 1, 3, 31),
            (3, 1, 1, 11), (3, 1, 3, 39)]  # M3 (03-03): must not be anyone's expected lineup on 03-03
    return pd.DataFrame(rows, columns=["match_key", "map_order", "team_hltv_id", "player_hltv_id"])


def identities() -> pd.DataFrame:
    # Player 11 has two SteamIDs: the first row wins. Player 12 has none.
    return pd.DataFrame({"hltv_player_id": [11, 11, 31], "steam_id_64": [S11A, S11B, S31]})


def rosters() -> pd.DataFrame:
    rows = [(1, 11, "2026-01-01", None), (1, 12, "2026-01-01", None), (1, 14, "2026-01-01", "2026-03-02"),
            (1, 15, "2026-03-03", None), (3, 31, "2026-01-01", None), (3, 32, "2026-01-01", None)]
    frame = pd.DataFrame(rows, columns=["hltv_team_id", "hltv_player_id", "start_date", "end_date"])
    frame["start_date"] = pd.to_datetime(frame.start_date)
    frame["end_date"] = pd.to_datetime(frame.end_date)
    return frame


def rankings() -> pd.DataFrame:
    return pd.DataFrame({"snapshot_date": [D2, D3], "hltv_team_id": [1, 1], "hltv_world_rank": [10, 2],
                         "hltv_points": pd.array([100, 900], dtype="Int64")})


def ratings() -> RatingHistory:
    r = pd.DataFrame({"day": [D3, D3, D3], "team": [1, 2, 3], "rating": [0.5, 0.1, -0.2], "var": [0.1, 0.4, 0.2],
                      "prior_mean": 0.0, "n_eff": [2.0, 1.5, 1.0]})
    o = pd.DataFrame({"day": [D3] * 4, "team": [1, 3, 1, 3], "map": ["mirage", "mirage", OTHER, OTHER],
                      "offset": [0.05, -0.01, 0.3, -0.3]})
    return RatingHistory(r, o)


def elo() -> EloHistory:
    r = pd.DataFrame({"day": [D3, D3], "team": [1, 3], "rating": [0.4, -0.1], "n_maps": [2, 1]})
    o = pd.DataFrame({"day": [D3, D3], "team": [1, 3], "map": ["mirage", OTHER], "offset": [0.02, 0.07]})
    return EloHistory(r, o)


class Strengths:
    """Strength history with one as-of date (03-02): S11A 1.0, S11B 9.0 (more duels), S31 not rated; u = -0.5."""

    def __init__(self, first=date(2026, 3, 2)):
        self.dates = [first]
        self.rows = {S11A: (1.0, 10), S11B: (9.0, 500)}

    def strengths(self, steam_ids, day):
        i = bisect_right(self.dates, day)
        if i == 0:
            return None
        players = tuple(PlayerStrength(s, self.rows[s][0], 0.1, self.rows[s][1], False, True) if s in self.rows
                        else PlayerStrength(s, -0.5, None, None, None, False) for s in steam_ids)
        return StrengthsAsOf(self.dates[i - 1], -0.5, players)


SETTINGS = FeatureSettings(rank_snapshot="strictly_before", unranked_rank=400.0, map_win_prior_wins=2.0,
                           map_win_prior_maps=4.0, veto_share_prior_count=0.5, veto_share_prior_total=3.0,
                           active_pool_min_share=0.05, active_pool_window_days=30,
                           offset_maps=("mirage", "dust", "nuke"))


def inputs(**change) -> FeatureInputs:
    m = matches()
    base = dict(matches=m, vetoes=vetoes(), rankings=rankings(), player_maps=player_maps(), identities=identities(),
                rosters=rosters(), results=map_results(m, map_outcomes()), ratings=ratings(), elo=elo(),
                strengths=Strengths())
    base.update(change)
    return FeatureInputs(**base)


def fixtures(extra=()) -> pd.DataFrame:
    f = matches()[["hltv_match_id", "start_time", "day", "team1_hltv_id", "team2_hltv_id", "best_of"]].copy()
    for row in extra:
        f = pd.concat([f.astype(object), pd.DataFrame([row]).astype(object)], ignore_index=True)
    f["as_of"] = f.pop("as_of") if "as_of" in f else f.day
    f["as_of"] = pd.to_datetime(f.as_of).fillna(pd.to_datetime(f.day))
    f["day"] = pd.to_datetime(f.day)
    f["start_time"] = pd.to_datetime(f.start_time)
    for c in ("team1_hltv_id", "team2_hltv_id", "best_of"):
        f[c] = f[c].astype("Int64")
    return f


def build(extra=(), maps=None, **change):
    inp = inputs(**change)
    fx = fixtures(extra)
    rows = played_map_rows(fx, inp.results) if maps is None else maps
    return build_features(fx, rows, inp, SETTINGS)


def row(frame, hltv, map_name=None):
    sel = frame.hltv_match_id == hltv
    if map_name is not None:
        sel &= frame.map_name == map_name
    assert sel.sum() == 1
    return frame[sel].iloc[0]


# --------------------------------------------------------------------------- map results


def test_map_results_winner_from_demo_or_series():
    res = map_results(matches(), map_outcomes()).set_index(["hltv_match_id", "map_name"])
    assert res.loc[(101, "mirage")].map_won == 1.0 and res.loc[(101, "mirage")].winner_source == "sweep"
    assert res.loc[(102, "nuke")].map_won == 0.0  # Bo1 won by team2
    demo = res.loc[(103, "mirage")]
    assert (demo.map_won, demo.rounds1, demo.rounds2, demo.has_demo) == (0.0, 7.0, 13.0, 1)
    assert np.isnan(res.loc[(103, "nuke")].map_won)  # Bo3 1-2: not a sweep, no demo
    assert res.loc[(103, "cobble")].map_order == 3


# --------------------------------------------------------------------------- formulas


def test_bt_map_uses_listed_map_offsets_only_and_x_var():
    out = build().map
    mirage = row(out, 103, "mirage")
    assert mirage.bt_map == pytest.approx((0.5 + 0.05) - (-0.2 - 0.01), abs=1e-15)
    assert mirage.bt == pytest.approx(0.7, abs=1e-15) and mirage.bt_var == pytest.approx(0.3, abs=1e-15)
    assert mirage.x_var == pytest.approx(0.76 * 0.3 * 10, abs=1e-15)
    nuke = row(out, 103, "nuke")  # listed map, pair never played: offsets 0
    assert nuke.bt_map == pytest.approx(0.7, abs=1e-15)
    cobble = row(out, 103, "cobble")  # not listed: the shared "other" BT offset is not used ...
    assert cobble.bt_map == pytest.approx(0.7, abs=1e-15)
    # ... while Elo uses the offset of the map's rating label (research elo_pass)
    assert cobble.elo_map == pytest.approx((0.4 + 0.0) - (-0.1 + 0.07), abs=1e-15)
    assert mirage.elo_map == pytest.approx((0.4 + 0.02) - (-0.1), abs=1e-15)


def test_map_history_and_veto_shares():
    out = build().map
    mirage = row(out, 103, "mirage")
    # team 1 played mirage once before 03-03 and won (M1 sweep); team 3 never played it.
    assert mirage.mapn == pytest.approx(log(2.0) - log(1.0), abs=1e-15)
    assert mirage.mapwr == pytest.approx((1 + 2) / (1 + 4) - (0 + 2) / (0 + 4), abs=1e-15)
    # team 1's actions before 03-03: ban nuke, pick mirage (total 2); team 3 none.
    assert mirage.pickshare == pytest.approx((1 + 0.5) / (2 + 3) - 0.5 / 3, abs=1e-15)
    assert mirage.banshare == pytest.approx(0.5 / 5 - 0.5 / 3, abs=1e-15)
    nuke = row(out, 103, "nuke")
    assert nuke.banshare == pytest.approx(1.5 / 5 - 0.5 / 3, abs=1e-15)


def test_rank_features_and_unranked_rule():
    m = build().match
    r = row(m, 103)  # as of 03-03: snapshot of 03-02 (strictly before): team 1 rank 10, team 3 unranked
    assert (r.rank1, np.isnan(r.rank2), r.unranked1, r.unranked2) == (10.0, True, 0, 1)
    assert r.lrd == pytest.approx(log(400.0) - log(10.0), abs=1e-15)
    assert r.unr == 1


def test_duel_strengths_of_the_expected_lineup():
    r = row(build().match, 103)
    # team 1's expected lineup on 03-03: first map of M1 -> (11, 12); 11 uses his first SteamID (1.0), 12 has none.
    assert r.lineup1 == (11, 12)
    assert (r.duel_mean1, r.duel_max1) == (pytest.approx(0.25), 1.0)
    # team 3: M2 lineup (31,), not rated on 03-02 -> unranked strength.
    assert r.lineup2 == (31,)
    assert (r.duel_mean2, r.duel_max2) == (-0.5, -0.5)
    assert r.duel_mean == pytest.approx(0.75) and r.duel_max == pytest.approx(1.5) and r.duel_mean_na == 0
    # Players with a strength of their own: 11 (rated); 12 has no SteamID, 31 is not rated.
    assert (r.strength_players1, r.strength_players2) == (1, 0)


def test_missing_lineup_or_no_strength_date_gives_missing_duel_values():
    m = build().match
    first = row(m, 101)  # no earlier match: no expected lineup for either side
    assert np.isnan(first.duel_mean1) and np.isnan(first.duel_mean2) and first.duel_mean_na == 0
    second = row(m, 102)  # team 2 has M1's lineup, team 3 has none
    assert second.lineup1 == (21,) and second.lineup2 is None
    assert second.duel_mean1 == -0.5 and np.isnan(second.duel_mean) and second.duel_mean_na == -1
    late = row(build(strengths=Strengths(first=date(2026, 3, 4))).match, 103)  # 03-03 precedes the first date
    assert np.isnan(late.duel_mean1) and np.isnan(late.duel_mean2)
    assert (first.strength_players1, late.strength_players1) == (0, 0)


def test_roster_flag():
    r = row(build().match, 103)
    # team 1 on 03-03: members 11, 12 (14 left on 03-02, 15 joins on 03-03) = lineup -> False
    assert not pd.isna(r.roster_differs1) and not r.roster_differs1
    # team 3: roster {31, 32} vs lineup (31,) -> True
    assert not pd.isna(r.roster_differs2) and r.roster_differs2
    assert pd.isna(row(build().match, 102).roster_differs1)  # team 2 has no roster rows


# --------------------------------------------------------------------------- as-of rule


def test_same_day_matches_see_the_same_team_values():
    m = build().match
    a, b = row(m, 103), row(m, 104)  # both on 03-03, teams swapped
    assert (a.lineup1, a.duel_mean1, a.rating1, a.rank1) == (b.lineup2, b.duel_mean2, b.rating2, b.rank2)
    assert (a.lineup2, a.duel_mean2) == (b.lineup1, b.duel_mean1)
    dust = row(build().map, 104, "dust")  # M3 (same day) neither counts for map history nor vetoes
    assert dust.mapwr == pytest.approx(0.5 - 0.6, abs=1e-15)
    assert dust.banshare == pytest.approx(0.5 / 3 - 0.5 / 5, abs=1e-15)


def test_nothing_from_the_as_of_day_or_later_changes_a_feature():
    base = build()
    # a later result on 03-03 (M3 now a 2-0 sweep by team 1) and more vetoes, pmap rows and rankings dated 03-03
    m = matches()
    m.loc[m.hltv_match_id == 103, ["winner_team_hltv_id", "team1_score", "team2_score"]] = [1, 2, 0]
    v = pd.concat([vetoes(), pd.DataFrame([(4, 1, 3, "PICKED", "dust")], columns=vetoes().columns)])
    p = pd.concat([player_maps(), pd.DataFrame([(4, 1, 3, 38)], columns=player_maps().columns)])
    changed = build(matches=m, results=map_results(m, map_outcomes()), vetoes=v, player_maps=p)
    for hltv in (103, 104):
        for c in ("lrd", "duel_mean", "duel_max", "bt", "elo"):
            assert row(changed.match, hltv)[c] == row(base.match, hltv)[c] or (
                np.isnan(row(changed.match, hltv)[c]) and np.isnan(row(base.match, hltv)[c]))
    pd.testing.assert_frame_equal(changed.map[changed.map.hltv_match_id.isin([103, 104])].reset_index(drop=True),
                                  base.map[base.map.hltv_match_id.isin([103, 104])].reset_index(drop=True))


def test_scheduled_fixture_uses_its_as_of_day():
    extra = [dict(hltv_match_id=105, start_time=pd.Timestamp("2026-03-05 12:00"), day=pd.Timestamp("2026-03-05"),
                  team1_hltv_id=1, team2_hltv_id=3, best_of=3, as_of=D3)]
    out = build(extra=extra, maps=pd.DataFrame({"hltv_match_id": [105], "as_of": [D3], "map_name": ["mirage"]}))
    m103 = build().map
    assert row(out.map, 105, "mirage")[["bt_map", "mapwr", "banshare", "duel_mean"]].tolist() == \
        row(m103, 103, "mirage")[["bt_map", "mapwr", "banshare", "duel_mean"]].tolist()


def test_unknown_team_gets_missing_values_not_an_error():
    extra = [dict(hltv_match_id=106, start_time=pd.Timestamp("2026-03-03 20:00"), day=D3,
                  team1_hltv_id=1, team2_hltv_id=pd.NA, best_of=1)]
    out = build(extra=extra, maps=pd.DataFrame({"hltv_match_id": [106], "as_of": [D3], "map_name": ["mirage"]}))
    r = row(out.match, 106)
    assert r.rating1 == 0.5 and np.isnan(r.bt) and np.isnan(r.duel_mean2)
    assert np.isnan(row(out.map, 106, "mirage").bt_map)


def test_fixture_after_its_as_of_only():
    extra = [dict(hltv_match_id=107, start_time=pd.Timestamp("2026-03-01 12:00"), day=D1, team1_hltv_id=1,
                  team2_hltv_id=2, best_of=1, as_of=D2)]
    with pytest.raises(ValueError):
        build(extra=extra)


# --------------------------------------------------------------------------- active pool


def test_active_pool_window_and_share():
    m = pd.DataFrame({"match_key": [1, 2, 3], "day": pd.to_datetime(["2026-02-07", "2026-02-08", "2026-03-10"])})
    v = pd.DataFrame({"match_key": [1, 2, 2, 2, 2, 3], "map_name": ["nuke", "mirage", "mirage", "mirage", "dust",
                                                                    "inferno"],
                      "action_type": ["REMOVED", "PICKED", "REMOVED", "LEFT_OVER", "REMOVED", "PICKED"]})
    pool = active_pool(m, v, [pd.Timestamp("2026-03-10")], min_share=0.25, window_days=30)
    # window [02-08, 03-10): mirage 3/4, dust 1/4 (kept: share >= min_share); nuke (02-07), inferno (03-10) outside
    assert pool[["map_name", "share"]].values.tolist() == [["mirage", 0.75], ["dust", 0.25]]
    fx = pd.DataFrame({"hltv_match_id": [9], "as_of": [pd.Timestamp("2026-03-10")]})
    assert pool_map_rows(fx, pool).map_name.tolist() == ["mirage", "dust"]
    assert active_pool(m, v, [pd.Timestamp("2026-01-01")], min_share=0.25, window_days=30).empty
