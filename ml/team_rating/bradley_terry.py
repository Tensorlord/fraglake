"""Time-decayed Bradley-Terry team rating on rounds won, refit as of every requested day, optionally with map offsets.

Model: ``P(team a wins a round against team b on map m) = sigmoid((s_a + u_am) - (s_b + u_bm))``; a game contributes
a binomial likelihood of the rounds each side won, weighted ``0.5 ** (age_days / half_life)``. The prior (ridge) of a
rating is ``s_i ~ N(Z_i . beta, 1 / ridge)``, ``Z_i = [1, features_i]``, with ``beta`` fitted jointly. The map
offsets ``u_im`` exist only in ``fit_history_with_offsets``; their prior is ``u_im ~ N(0, 1 / lam_map)``.
Posterior variance of ``s_i`` is the Laplace diagonal ``1 / (data Hessian_ii + ridge)``.

As-of rule. The fit for day ``D`` uses the games with ``day < D`` (strictly before the calendar day), exactly the
teams that appear in those games and, with offsets, exactly the (team, map) pairs that appear in them. A team, map
or pair first seen on or after ``D`` is not in the fit, so it cannot move any rating or offset of day ``D``. The
output of a day is a function of the games before that day only. A pair absent from the output has offset 0: with
no game its only term is the ridge, whose minimum is 0, so leaving it out changes nothing else in the fit.

Gauge. The model depends on rating differences and on ``beta[0]`` only through ``s - Z . beta``, so a common shift of
all ratings (with the intercept) leaves the objective unchanged. The level is pinned by ``sum(s) == 0`` over the
teams of that fit. Reason: it needs no reference team (a fixed anchor team may be absent from early fits or may
leave), it is defined by the fit's own team set, and it is the same constraint at every day. The level therefore
means "relative to the average team observed so far" and is not comparable as an absolute across days.

Offsets need no pin: the ridge identifies them. The data see only ``s_a + u_am - s_b - u_bm``, so moving a team's
rating against all its offsets, or all offsets of one map together, leaves the likelihood unchanged, but the
ridge ``lam_map / 2 * |u|^2`` is strictly convex in ``u`` and charges every such move. The only direction the
objective cannot see is the common shift of the ratings above, which does not touch ``u``. Offsets are therefore
not re-centred (a team's offsets need not sum to zero); they are the ridge-shrunk values at the optimum. The offsets
of one map do sum to zero over the teams that played it, as a consequence of the ridge: each game adds ``+g`` and
``-g`` to two pairs of the same map, so the stationarity condition summed over a map gives ``lam_map * sum(u) = 0``.

Reproducibility. Every day is fitted from a cold start on a canonically ordered copy of the games, so the result
does not depend on row order, on the other days requested, or on a previous fit.
"""
from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import NamedTuple

import numpy as np
import numpy.typing as npt
import pandas as pd
from scipy import linalg

GAMES_COLUMNS = ("day", "team_a", "team_b", "rounds_a", "rounds_b")
MAP_COLUMN = "map"
RATINGS_COLUMNS = ("day", "team", "rating", "var", "prior_mean", "n_eff")
OFFSETS_COLUMNS = ("day", "team", "map", "offset")

MAX_ITERATIONS = 100  # Newton iterations; quadratic convergence needs about 10
MIN_RECIPROCAL_CONDITION = 1e-12  # below this the Hessian has a second flat direction
DECREMENT_TOLERANCE = 1e-10  # Newton decrement / 2 (objective gap, log-likelihood units) accepted as converged

PriorFeatures = Callable[[pd.Timestamp, npt.NDArray], npt.NDArray[np.floating]]


class RatingHistory(NamedTuple):
    """Ratings per (day, team) (``RATINGS_COLUMNS``) and map offsets per (day, team, map) (``OFFSETS_COLUMNS``)."""

    ratings: pd.DataFrame
    offsets: pd.DataFrame


class _Pairs(NamedTuple):
    """The (team, map) pairs of one fit, ordered by map then team, and each game's two pair indices."""

    team: npt.NDArray[np.intp]
    map: npt.NDArray[np.intp]
    maps: npt.NDArray
    blocks: list[slice]  # pair indices of each map, contiguous
    a: npt.NDArray[np.intp]
    b: npt.NDArray[np.intp]
    game_blocks: list[npt.NDArray[np.intp]]  # games played on each map


def _prepare(games: pd.DataFrame, columns: tuple[str, ...]) -> pd.DataFrame:
    """Validate, normalise to calendar days and put the rows in a canonical order and orientation."""
    missing = [c for c in columns if c not in games.columns]
    if missing:
        raise ValueError(f"games lacks columns {missing}")
    g = games.loc[:, list(columns)]
    if g.isna().any().any():
        raise ValueError("games has missing values")
    if (g.team_a == g.team_b).any():
        raise ValueError("a game has the same team on both sides")
    if (g.rounds_a < 0).any() or (g.rounds_b < 0).any():
        raise ValueError("rounds must be non-negative")
    swap = (g.team_a > g.team_b).to_numpy()
    out = pd.DataFrame({
        "day": pd.to_datetime(g.day).dt.normalize(),
        "team_a": np.where(swap, g.team_b, g.team_a),
        "team_b": np.where(swap, g.team_a, g.team_b),
        "rounds_a": np.where(swap, g.rounds_b, g.rounds_a).astype(float),
        "rounds_b": np.where(swap, g.rounds_a, g.rounds_b).astype(float),
    })
    if MAP_COLUMN in columns:
        out[MAP_COLUMN] = g[MAP_COLUMN].to_numpy()
    return out.sort_values(list(columns), kind="stable", ignore_index=True)


def _pairs(past: pd.DataFrame, a: npt.NDArray, b: npt.NDArray, count: int) -> _Pairs:
    maps = np.unique(past[MAP_COLUMN].to_numpy())
    game_map = np.searchsorted(maps, past[MAP_COLUMN].to_numpy())
    code_a, code_b = game_map * count + a, game_map * count + b
    codes = np.unique(np.concatenate([code_a, code_b]))
    pair_map = codes // count
    edges = np.searchsorted(pair_map, np.arange(len(maps) + 1))
    return _Pairs(team=codes % count, map=pair_map, maps=maps,
                  blocks=[slice(edges[j], edges[j + 1]) for j in range(len(maps))],
                  a=np.searchsorted(codes, code_a), b=np.searchsorted(codes, code_b),
                  game_blocks=[np.flatnonzero(game_map == j) for j in range(len(maps))])


def _fit_day(day: pd.Timestamp, past: pd.DataFrame, *, half_life: float, ridge: float,
             prior_features: PriorFeatures | None, lam_map: float | None
             ) -> tuple[pd.DataFrame, pd.DataFrame | None]:
    teams = np.unique(np.concatenate([past.team_a.to_numpy(), past.team_b.to_numpy()]))
    count = len(teams)
    a = np.searchsorted(teams, past.team_a.to_numpy())
    b = np.searchsorted(teams, past.team_b.to_numpy())
    wins = past.rounds_a.to_numpy()
    total = wins + past.rounds_b.to_numpy()
    age = (day - past.day).dt.days.to_numpy(float)
    weight = 0.5 ** (age / half_life)
    pairs = _pairs(past, a, b, count) if lam_map is not None else None
    width = len(pairs.team) if pairs is not None else 0

    z = np.ones((count, 1))
    if prior_features is not None:
        features = np.asarray(prior_features(day, teams), dtype=float)
        if features.ndim != 2 or features.shape[0] != count or not np.isfinite(features).all():
            raise ValueError(f"prior_features must return a finite ({count}, p) array for the fitted teams")
        z = np.column_stack([z, features])

    # The prior is profiled over beta: min_beta |s - Z beta|^2 = s' M s with M = I - Z Z^+ (a projector that
    # annihilates the constants, because Z has the intercept). Objective in x = (s, u):
    #   F(s, u) = nll(s, u) + ridge / 2 * s' M s + lam_map / 2 * u' u,   minimised on the plane sum(s) == 0.
    projector = np.eye(count) - z @ np.linalg.pinv(z)

    def differences(x: npt.NDArray) -> npt.NDArray:
        d = x[a] - x[b]
        if pairs is not None:
            u = x[count:]
            d = d + (u[pairs.a] - u[pairs.b])
        return d

    def evaluate(x: npt.NDArray) -> tuple[float, npt.NDArray, npt.NDArray]:
        s = x[:count]
        d = differences(x)
        p = 0.5 * (1.0 + np.tanh(0.5 * d))
        value = (weight * (total * np.logaddexp(0.0, d) - wins * d)).sum() + 0.5 * ridge * s @ projector @ s
        g_d = weight * (total * p - wins)
        grad = np.bincount(a, g_d, count) - np.bincount(b, g_d, count) + ridge * (projector @ s)
        if pairs is not None:
            u = x[count:]
            value += 0.5 * lam_map * u @ u
            grad = np.concatenate([grad, np.bincount(pairs.a, g_d, width) - np.bincount(pairs.b, g_d, width)
                                   + lam_map * u])
        return value, grad, weight * total * p * (1.0 - p)

    def solve_ratings(hessian: npt.NDArray, rhs: npt.NDArray) -> npt.NDArray:
        """Solve ``hessian @ step = -rhs`` on the zero-sum plane (``hessian`` has the constants in its kernel)."""
        gauge = np.trace(hessian) / count ** 2
        try:
            factor = linalg.cho_factor(hessian + gauge, check_finite=False)  # + gauge * 1 1': lifts the constants only
            norm = np.abs(hessian + gauge).sum(axis=0).max()
            if linalg.lapack.dpocon(factor[0], norm)[0] > MIN_RECIPROCAL_CONDITION:
                return -linalg.cho_solve(factor, rhs, check_finite=False)
        except linalg.LinAlgError:
            pass
        # Another flat direction (a prior covariate constant on every connected group of teams cannot be told
        # apart from the data): minimum-norm Newton step, so the fit is still defined and deterministic.
        values, vectors = np.linalg.eigh(hessian)
        keep = values > values[-1] * count * np.finfo(float).eps
        return -(vectors[:, keep] @ ((vectors.T @ rhs)[keep] / values[keep]))

    def newton_step(grad: npt.NDArray, h: npt.NDArray) -> npt.NDArray:
        pair = np.bincount(a * count + b, h, count * count).reshape(count, count)
        pair = pair + pair.T
        hessian = np.diag(pair.sum(axis=1)) - pair + ridge * projector
        if pairs is None:
            return solve_ratings(hessian, grad)
        # Offsets are eliminated map by map (Schur complement). The offset block of the Hessian is block-diagonal
        # by map: per map, the Laplacian of that map's games plus lam_map * I, positive definite. A game (a, b, m)
        # couples rating a with offsets (a, m) and (b, m) through e_ab e_pq' * h.
        g_s, g_u = grad[:count], grad[count:]
        rhs = g_s.copy()
        solved = []  # per map: (factor, coupling T x n_m, H_uu^-1 g_u)
        for block, games in zip(pairs.blocks, pairs.game_blocks):
            n = block.stop - block.start
            ga, gb = a[games], b[games]
            pa, pb = pairs.a[games] - block.start, pairs.b[games] - block.start
            hh = h[games]
            local = np.bincount(np.concatenate([pa * n + pa, pb * n + pb, pa * n + pb, pb * n + pa]),
                                np.concatenate([hh, hh, -hh, -hh]), n * n).reshape(n, n)
            local[np.diag_indices(n)] += lam_map
            coupling = np.bincount(np.concatenate([ga * n + pa, gb * n + pb, ga * n + pb, gb * n + pa]),
                                   np.concatenate([hh, hh, -hh, -hh]), count * n).reshape(count, n)
            factor = linalg.cho_factor(local, check_finite=False)
            inverse_coupling = linalg.cho_solve(factor, coupling.T, check_finite=False)  # n x T
            inverse_grad = linalg.cho_solve(factor, g_u[block], check_finite=False)
            hessian = hessian - coupling @ inverse_coupling
            rhs = rhs - coupling @ inverse_grad
            solved.append((inverse_coupling, inverse_grad))
        hessian = 0.5 * (hessian + hessian.T)
        step_s = solve_ratings(hessian, rhs - rhs.mean())
        step_u = np.concatenate([-(inverse_grad + inverse_coupling @ step_s)
                                 for inverse_coupling, inverse_grad in solved])
        return np.concatenate([step_s, step_u])

    def centred(grad: npt.NDArray) -> npt.NDArray:
        out = grad.copy()
        out[:count] -= out[:count].mean()
        return out

    x = np.zeros(count + width)
    value, grad, h = evaluate(x)
    for _ in range(MAX_ITERATIONS):
        step = newton_step(centred(grad), h)
        decrement = -(grad @ step)  # Newton decrement: twice the objective gap still to gain, in log-likelihood units
        scale = 1.0
        while True:
            candidate = x + scale * step
            new_value, new_grad, new_h = evaluate(candidate)
            slack = 8 * np.finfo(float).eps * (1.0 + abs(value))
            if new_value <= value - 1e-4 * scale * decrement + slack:
                break
            scale *= 0.5
            if scale < 1e-12:
                raise RuntimeError(f"rating fit for {day.date()} did not converge: no descent step")
        x, value, grad, h = candidate, new_value, new_grad, new_h
        if decrement < 2 * DECREMENT_TOLERANCE and scale == 1.0:
            break  # the full Newton step just taken, from a point within the tolerance, is converged
    else:
        raise RuntimeError(f"rating fit for {day.date()} did not converge in {MAX_ITERATIONS} iterations")
    x[:count] -= x[:count].mean()
    s = x[:count]
    prior_mean = z @ np.linalg.lstsq(z, s, rcond=None)[0]
    d = differences(x)
    p = 0.5 * (1.0 + np.tanh(0.5 * d))
    h = weight * total * p * (1.0 - p)
    hessian = np.bincount(a, h, count) + np.bincount(b, h, count)
    n_eff = np.bincount(a, weight, count) + np.bincount(b, weight, count)
    ratings = pd.DataFrame({"day": day, "team": teams, "rating": s, "var": 1.0 / (hessian + ridge),
                            "prior_mean": prior_mean, "n_eff": n_eff})
    if pairs is None:
        return ratings, None
    order = np.lexsort((pairs.map, pairs.team))  # by team, then map
    offsets = pd.DataFrame({"day": day, "team": teams[pairs.team[order]], "map": pairs.maps[pairs.map[order]],
                            "offset": x[count:][order]})
    return ratings, offsets


def _history(games: pd.DataFrame, fit_days: Iterable, *, half_life: float, ridge: float,
             prior_features: PriorFeatures | None, lam_map: float | None) -> RatingHistory:
    if not half_life > 0 or not ridge > 0:
        raise ValueError("half_life and ridge must be positive")
    if lam_map is not None and not lam_map > 0:
        raise ValueError("lam_map must be positive")
    g = _prepare(games, GAMES_COLUMNS + ((MAP_COLUMN,) if lam_map is not None else ()))
    ratings, offsets = [], []
    for fit_day in sorted({pd.Timestamp(d).normalize() for d in fit_days}):
        past = g[g.day < fit_day]
        if len(past):
            day_ratings, day_offsets = _fit_day(fit_day, past, half_life=half_life, ridge=ridge,
                                                prior_features=prior_features, lam_map=lam_map)
            ratings.append(day_ratings)
            offsets.append(day_offsets)

    def frame(parts: list, columns: tuple[str, ...]) -> pd.DataFrame:
        return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame({c: [] for c in columns})

    return RatingHistory(frame(ratings, RATINGS_COLUMNS),
                         frame(offsets, OFFSETS_COLUMNS) if lam_map is not None else frame([], OFFSETS_COLUMNS))


def fit_history(games: pd.DataFrame, fit_days: Iterable, *, half_life: float, ridge: float,
                prior_features: PriorFeatures | None = None) -> pd.DataFrame:
    """Ratings as of each day in ``fit_days``: one row per (day, team observed before that day).

    games: one row per game with ``day`` (date or timestamp), ``team_a``, ``team_b`` (comparable ids) and
        ``rounds_a``, ``rounds_b`` (rounds won by each side; pseudo-rounds for games known only by winner are the
        caller's choice).
    half_life: days after which a game's weight halves. ridge: precision of the prior of a rating.
    prior_features: optional ``f(day, teams) -> (len(teams), p)`` covariates of the prior mean (for example the
        log of the latest world rank strictly before ``day``); called once per day with the teams of that fit
        only. The intercept is always included.

    Returns columns ``RATINGS_COLUMNS``: ``rating`` (sum zero within a day), ``var`` (Laplace), ``prior_mean``,
    ``n_eff`` (weight sum of the team's games). A day with no earlier game has no rows.
    """
    return _history(games, fit_days, half_life=half_life, ridge=ridge, prior_features=prior_features,
                    lam_map=None).ratings


def fit_history_with_offsets(games: pd.DataFrame, fit_days: Iterable, *, half_life: float, ridge: float,
                             lam_map: float, prior_features: PriorFeatures | None = None) -> RatingHistory:
    """Ratings and team x map offsets as of each day in ``fit_days``, fitted jointly.

    games: as for ``fit_history`` plus ``map`` (comparable label; the caller decides which maps share a label, for
        example one label for every map outside the pool). lam_map: precision of the offsets' prior around 0.
    Other arguments as for ``fit_history``.

    Returns ``RatingHistory``: ``ratings`` as ``fit_history`` (the rating is the map-independent part of the
    strength) and ``offsets`` with one row per (day, team, map) for the pairs that played before the day; a pair
    without a row has offset 0. The strength of team a on map m is ``rating + offset``.
    """
    return _history(games, fit_days, half_life=half_life, ridge=ridge, prior_features=prior_features,
                    lam_map=lam_map)
