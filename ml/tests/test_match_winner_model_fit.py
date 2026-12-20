"""Fit of one match winner model version and its predictions (spec "Predictions").

Synthetic history built in the test: teams with a hidden strength play Bo1/Bo3/Bo5 matches on days before and after
the cut. Expected behaviour comes from the spec: rows on or after the cut and rows without an outcome are not
trained on; a match without an active pool gets the B4_RE fallback with its flag; swapping the teams gives 1 - p;
a team without an Elo rating gets no Elo reference.
"""
import datetime as dt
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from match_winner_model.model import FALLBACK_FLAG, MatchWinnerModel, ModelSettings, fit_model

CUT = dt.date(2026, 4, 1)
SETTINGS = ModelSettings(map_features=("bt_map", "duel_mean"), pool_map_features=("bt_map",),
                         map_free_features=("bt", "duel_mean"), C=1.0, train_start=dt.date(2026, 2, 15),
                         gauss_hermite_nodes=15)
MAPS = ("anubis", "dust2", "inferno", "mirage", "nuke")


def history(n_matches=900, seed=1):
    """(map_rows, match_rows, pool_rows): matches from 2026-02-01 to 2026-04-30, maps played to the series win."""
    rng = np.random.default_rng(seed)
    strength = rng.normal(0, 1, 40)
    map_skill = rng.normal(0, 0.4, (40, len(MAPS)))
    days = pd.Timestamp("2026-02-01") + pd.to_timedelta(rng.integers(0, 89, n_matches), unit="D")
    maps, matches, pool = [], [], []
    for i in range(n_matches):
        t1, t2 = rng.choice(40, 2, replace=False)
        match_id = 1000 + i
        bo = int(rng.choice([1, 3, 5], p=[0.3, 0.6, 0.1]))
        bt = strength[t1] - strength[t2] + rng.normal(0, 0.2)
        duel = 0.5 * (strength[t1] - strength[t2]) + rng.normal(0, 0.3)
        eps = rng.normal(0, 0.5)
        order = rng.permutation(len(MAPS))
        w1 = w2 = k = 0
        while max(w1, w2) < bo // 2 + 1:
            m = order[k]
            bt_map = bt + map_skill[t1, m] - map_skill[t2, m]
            won = float(rng.random() < 1 / (1 + np.exp(-(bt_map + eps))))
            w1, w2 = w1 + won, w2 + (1 - won)
            maps.append(dict(hltv_match_id=match_id, day=days[i], map_name=MAPS[m], team1_won=won,
                             winner_from_demo=bool(rng.random() < 0.9), bt_map=bt_map, bt=bt, duel_mean=duel,
                             lrd=0.8 * (strength[t1] - strength[t2]), unr=0.0,
                             elo_map=0.9 * bt_map + rng.normal(0, 0.2)))
            k += 1
        elo = 0.9 * bt + rng.normal(0, 0.2)
        matches.append(dict(hltv_match_id=match_id, day=days[i], best_of=bo, team1_won=float(w1 > w2), bt=bt,
                            duel_mean=duel, lrd=0.8 * (strength[t1] - strength[t2]), unr=0.0, elo=elo))
        for m in range(len(MAPS) - 1):  # active pool: the first four maps
            pool.append(dict(hltv_match_id=match_id, map_name=MAPS[m], bt_map=bt + map_skill[t1, m] - map_skill[t2, m]))
    return pd.DataFrame(maps), pd.DataFrame(matches), pd.DataFrame(pool)


@pytest.fixture(scope="module")
def data():
    return history()


@pytest.fixture(scope="module")
def model(data):
    return fit_model(*data, CUT, SETTINGS)


def test_rows_on_or_after_the_cut_are_not_trained_on(data, model):
    mp, mt, pool = (d.copy() for d in data)
    late_p, late_m = mp.day >= pd.Timestamp(CUT), mt.day >= pd.Timestamp(CUT)
    assert late_p.any() and late_m.any()
    mp.loc[late_p, "team1_won"] = 1 - mp.loc[late_p, "team1_won"]
    mp.loc[late_p, "bt_map"] *= -3
    mt.loc[late_m, "team1_won"] = 1 - mt.loc[late_m, "team1_won"]
    pool.loc[pool.hltv_match_id.isin(mt.hltv_match_id[late_m]), "bt_map"] = 99.0
    assert fit_model(mp, mt, pool, CUT, SETTINGS).to_dict() == model.to_dict()


def test_rows_before_train_start_are_not_trained_on(data, model):
    mp, mt, pool = (d.copy() for d in data)
    early_p, early_m = mp.day < pd.Timestamp(SETTINGS.train_start), mt.day < pd.Timestamp(SETTINGS.train_start)
    assert early_p.any()
    mp.loc[early_p, "team1_won"] = 1 - mp.loc[early_p, "team1_won"]
    mt.loc[early_m, "team1_won"] = 1 - mt.loc[early_m, "team1_won"]
    assert fit_model(mp, mt, pool, CUT, SETTINGS).to_dict() == model.to_dict()


def test_rows_without_an_outcome_are_not_trained_on(data):
    """Rows failing the sufficiency rule reach the fit with a missing outcome; their features do not matter."""
    mp, mt, pool = (d.copy() for d in data)
    drop = mp.hltv_match_id.isin(mt.hltv_match_id.iloc[:50])
    mp.loc[drop, "team1_won"] = np.nan
    mt.loc[mt.index[:50], "team1_won"] = np.nan
    base = fit_model(mp, mt, pool, CUT, SETTINGS)
    mp.loc[drop, ["bt_map", "bt", "duel_mean", "elo_map"]] = np.nan
    mt.loc[mt.index[:50], ["bt", "duel_mean", "elo"]] = np.nan
    assert fit_model(mp, mt, pool, CUT, SETTINGS).to_dict() == base.to_dict()


def test_a_trainable_row_with_a_missing_feature_is_an_error(data):
    mp, mt, pool = (d.copy() for d in data)
    trainable = (mp.day >= pd.Timestamp(SETTINGS.train_start)) & (mp.day < pd.Timestamp(CUT))
    mp.loc[mp.index[trainable][0], "duel_mean"] = np.nan
    with pytest.raises(ValueError, match="duel_mean"):
        fit_model(mp, mt, pool, CUT, SETTINGS)


def test_random_effects_are_fitted_only_on_complete_demo_series(data, model):
    mp, _, _ = data
    in_window = (mp.day >= pd.Timestamp(SETTINGS.train_start)) & (mp.day < pd.Timestamp(CUT))
    complete = mp.groupby("hltv_match_id").winner_from_demo.transform("all")
    assert model.training["map_free_series_maps"] == int((in_window & complete).sum())
    assert model.training["map_free_series"] == mp[in_window & complete].hltv_match_id.nunique()
    assert model.training["map_rows"] == int(in_window.sum())


def test_a_match_without_active_pool_gets_the_fallback_and_its_flag(data, model):
    mp, mt, pool = data
    late = mt[mt.day >= pd.Timestamp(CUT)].head(6)
    no_pool = late.hltv_match_id.iloc[:2]
    out = model.predict_series(late, pool[~pool.hltv_match_id.isin(no_pool)])
    flagged = late.hltv_match_id.isin(no_pool).to_numpy()
    assert out[FALLBACK_FLAG].to_numpy().tolist() == flagged.tolist()
    q = model.quadrature
    assert np.array_equal(out["model"].to_numpy()[flagged], model.map_free_series.predict(late, q)[flagged])
    assert np.array_equal(out["model"].to_numpy()[~flagged], model.pool_series.predict(late, pool, q)[~flagged])
    assert not np.isnan(out["model"]).any()


def test_a_match_with_a_missing_pool_feature_gets_no_series_prediction_and_no_fallback(data, model):
    _, mt, pool = data
    late = mt[mt.day >= pd.Timestamp(CUT)].head(3)
    pool = pool.copy()
    pool.loc[pool.index[pool.hltv_match_id == late.hltv_match_id.iloc[0]][0], "bt_map"] = np.nan
    out = model.predict_series(late, pool)
    assert np.isnan(out["model"].iloc[0]) and not out[FALLBACK_FLAG].iloc[0]
    assert not np.isnan(out["model"].iloc[1:]).any()


def swapped(rows):
    """The same rows seen from the other team: every difference feature changes sign."""
    out = rows.copy()
    for c in ("bt_map", "bt", "duel_mean", "lrd", "unr", "elo_map", "elo"):
        if c in out:
            out[c] = -out[c]
    return out


def test_swapping_the_teams_gives_one_minus_p_for_every_predictor(data, model):
    mp, mt, pool = data
    late_p, late_m = mp[mp.day >= pd.Timestamp(CUT)], mt[mt.day >= pd.Timestamp(CUT)]
    pm, pm_swap = model.predict_maps(late_p), model.predict_maps(swapped(late_p))
    assert np.max(np.abs(pm.to_numpy() + pm_swap.to_numpy() - 1)) < 1e-12
    cols = ["model", "rank", "elo"]
    no_pool = late_m.hltv_match_id.iloc[:5]
    for pool_used in (pool, pool[~pool.hltv_match_id.isin(no_pool)]):
        ps = model.predict_series(late_m, pool_used)[cols].to_numpy()
        ps_swap = model.predict_series(swapped(late_m), swapped(pool_used))[cols].to_numpy()
        assert np.max(np.abs(ps + ps_swap - 1)) < 1e-12


def test_a_team_without_an_elo_rating_gets_no_elo_reference(data, model):
    mp, mt, pool = data
    late_p = mp[mp.day >= pd.Timestamp(CUT)].head(4).copy()
    late_m = mt[mt.day >= pd.Timestamp(CUT)].head(4).copy()
    late_p.loc[late_p.index[0], "elo_map"] = np.nan
    late_m.loc[late_m.index[0], "elo"] = np.nan
    pm, ps = model.predict_maps(late_p), model.predict_series(late_m, pool)
    assert np.isnan(pm["elo"].iloc[0]) and np.isnan(ps["elo"].iloc[0])
    assert not pm[["model", "rank"]].isna().any().any() and not ps[["model", "rank"]].isna().any().any()
    assert not np.isnan(pm["elo"].iloc[1:]).any() and not np.isnan(ps["elo"].iloc[1:]).any()


def test_series_references_use_the_format_interactions(data, model):
    """Rank series reference: lrd, unr, lrd*[Bo1], unr*[Bo1]; Elo: elo, elo*[Bo1], elo*[Bo5]."""
    _, mt, pool = data
    row = mt[mt.day >= pd.Timestamp(CUT)].head(1)
    rank, elo = model.references.series_models["rank"], model.references.series_models["elo"]
    assert rank.features == ("lrd", "unr", "lrd_bo1", "unr_bo1")
    assert elo.features == ("elo", "elo_bo1", "elo_bo5")
    for bo in (1, 3, 5):
        r = row.assign(best_of=bo)
        x_rank = np.array([r.lrd.iloc[0], r.unr.iloc[0], r.lrd.iloc[0] * (bo == 1), r.unr.iloc[0] * (bo == 1)])
        x_elo = np.array([r.elo.iloc[0], r.elo.iloc[0] * (bo == 1), r.elo.iloc[0] * (bo == 5)])
        out = model.predict_series(r, pool)
        for p, m, x in ((out["rank"].iloc[0], rank, x_rank), (out["elo"].iloc[0], elo, x_elo)):
            z = (x / np.array(m.scale)) @ np.array(m.coef)
            assert p == pytest.approx(1 / (1 + np.exp(-z)), abs=1e-14)


def test_model_beats_a_coin_on_later_matches(data, model):
    """Sanity: the synthetic signal is learnt (log loss well below log 2 for maps and series)."""
    mp, mt, pool = data
    late_p, late_m = mp[mp.day >= pd.Timestamp(CUT)], mt[mt.day >= pd.Timestamp(CUT)]

    def ll(y, p):
        return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))

    assert ll(late_p.team1_won.to_numpy(), model.predict_maps(late_p)["model"].to_numpy()) < 0.6
    assert ll(late_m.team1_won.to_numpy(), model.predict_series(late_m, pool)["model"].to_numpy()) < 0.6


def test_model_round_trips_through_json_and_predicts_bit_for_bit(data, model):
    mp, mt, pool = data
    again = MatchWinnerModel.from_dict(json.loads(json.dumps(model.to_dict())))
    assert again.to_dict() == model.to_dict()
    assert again.predict_maps(mp).equals(model.predict_maps(mp))
    assert again.predict_series(mt, pool).equals(model.predict_series(mt, pool))


def test_fit_is_deterministic(data, model):
    assert fit_model(*data, CUT, SETTINGS).to_dict() == model.to_dict()


def test_a_cut_not_after_train_start_is_an_error(data):
    with pytest.raises(ValueError, match="after train_start"):
        fit_model(*data, SETTINGS.train_start, SETTINGS)


def test_an_unknown_format_is_an_error(data, model):
    _, mt, pool = data
    with pytest.raises(ValueError, match="best_of"):
        model.predict_series(mt.head(2).assign(best_of=[3, 2]), pool)
