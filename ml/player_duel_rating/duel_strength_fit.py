"""Fit a time-weighted player duel model from in-memory columnar arrays.

Days are integer days on a common epoch, including ``as_of``. Context columns
are from the killer's perspective: an oriented feature must change sign when
winner and loser are swapped. Players are indexed by row in ``team_rank``.
Unseen players do not contribute to fitting the prior, and have NaN results.
The strength origin is the mean of observed players; ranking can re-anchor it.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import numpy.typing as npt
import torch
from torch.nn import functional

from .config import DuelRatingConfig

SIDE_MAP_PREFIX = "side_map:"


def _validate_context_names(names: tuple[str, ...], features: tuple[str, ...]) -> None:
    """Require ordered feature groups; side_map may expand to distinct named maps."""
    index = 0
    used: set[str] = set()
    for feature in features:
        start = index
        if index < len(names) and names[index] == feature:
            index += 1
        elif feature == "side_map":
            while (index < len(names) and names[index].startswith(SIDE_MAP_PREFIX)
                   and len(names[index]) > len(SIDE_MAP_PREFIX)):
                if names[index] in used:
                    raise ValueError(f"duplicate context column {names[index]!r}")
                used.add(names[index])
                index += 1
        if index == start:
            column = names[index] if index < len(names) else "<end>"
            raise ValueError(f"missing or out-of-order feature {feature!r} at column {column!r}")
    if index != len(names):
        raise ValueError(f"unexpected or out-of-order context column {names[index]!r}")


@dataclass(frozen=True)
class DuelTable:
    killer: npt.NDArray[np.integer]
    victim: npt.NDArray[np.integer]
    context: npt.NDArray[np.float32]
    context_names: tuple[str, ...]
    day: npt.NDArray[np.integer]
    team_rank: npt.NDArray[np.floating]


@dataclass(frozen=True)
class ContextOnlyFit:
    """Context weights of the model with every strength fixed at zero."""

    context_weights: npt.NDArray[np.float64]
    iterations: int
    converged: bool
    context_names: tuple[str, ...]
    as_of: int


@dataclass(frozen=True)
class FitResult:
    strengths: npt.NDArray[np.float64]
    uncertainties: npt.NDArray[np.float64]
    context_weights: npt.NDArray[np.float64]
    a: float
    b: float
    u: float
    iterations: int
    converged: bool
    context_names: tuple[str, ...]
    as_of: int


def fit(duels: DuelTable, config: DuelRatingConfig, as_of: int,
        warm_start: FitResult | None = None) -> FitResult:
    """Fit all duels with day < as_of; report optimizer iterations and convergence.

    ``prior_strength`` is Gaussian precision; ``context_ridge`` is the context
    coefficient precision. Uncertainty is the inverse square root of the
    strength's diagonal Hessian entry, not the diagonal of an inverse Hessian.
    Warm starts require stable player row indices (new players may be appended)
    and the same context names; a future fit cannot be used as a warm start.
    """
    if config.optimizer.device == "cuda" and not torch.cuda.is_available():
        raise RuntimeError("CUDA is configured but PyTorch CUDA is unavailable")
    _validate_context_names(duels.context_names, config.model.context_features)
    n = len(duels.day)
    p = len(duels.team_rank)
    k = len(duels.context_names)
    if (duels.context.shape != (n, k) or duels.killer.shape != (n,)
            or duels.victim.shape != (n,) or duels.team_rank.shape != (p,)):
        raise ValueError("duel columns have incompatible shapes")
    if (not np.issubdtype(duels.killer.dtype, np.integer)
            or not np.issubdtype(duels.victim.dtype, np.integer)
            or not np.issubdtype(duels.day.dtype, np.integer)):
        raise ValueError("player indices and days must be integers")
    mask = duels.day < as_of
    killer = duels.killer[mask]
    victim = duels.victim[mask]
    x = duels.context[mask]
    if (len(killer) == 0 or np.any(killer < 0) or np.any(victim < 0)
            or np.any(killer >= p) or np.any(victim >= p) or np.any(killer == victim)):
        raise ValueError("historical duels must contain distinct valid player indices")
    if not np.isfinite(x).all():
        raise ValueError("historical context must be finite")
    rank = duels.team_rank
    if np.any(np.isinf(rank)) or np.any(rank[np.isfinite(rank)] <= 0):
        raise ValueError("team ranks must be positive or NaN")
    device = torch.device(config.optimizer.device)
    dtype = getattr(torch, config.optimizer.dtype)
    def tensor(value: npt.NDArray, kind: torch.dtype = dtype) -> torch.Tensor:
        return torch.as_tensor(value, dtype=kind, device=device)

    ki, vi = tensor(killer.astype(np.int64), torch.long), tensor(victim.astype(np.int64), torch.long)
    xt = tensor(x)
    ages = tensor((as_of - duels.day[mask]).astype(np.float64))
    weights = torch.exp2(-ages / config.model.half_life_days)
    counts = torch.bincount(torch.cat((ki, vi)), minlength=p)
    seen = counts > 0
    seen_np = seen.cpu().numpy()
    ranked = np.isfinite(rank) & seen_np
    # The design is tiny (players x 3). Its pseudoinverse also handles absent
    # categories and identical ranks without inventing rank coefficients.
    design = np.column_stack((ranked.astype(float),
                              np.where(ranked, np.log(np.where(ranked, rank, 1)), 0),
                              (seen_np & ~ranked).astype(float)))
    design_t = tensor(design)
    projection = tensor(np.linalg.pinv(design))
    precision = config.model.prior_strength
    ridge = config.model.context_ridge
    diagonal = torch.zeros(p, dtype=dtype, device=device)
    diagonal.scatter_add_(0, ki, weights / 4)
    diagonal.scatter_add_(0, vi, weights / 4)
    diagonal += precision
    context_diag = (xt.square().T @ weights) / 4 + ridge
    scale = torch.rsqrt(torch.cat((diagonal, context_diag)))
    initial = np.zeros(p + k)
    if warm_start is not None:
        if warm_start.as_of > as_of:
            raise ValueError("warm start cannot come from a future as_of")
        if warm_start.context_names != duels.context_names:
            raise ValueError(f"warm start context columns {warm_start.context_names!r} "
                             f"do not match {duels.context_names!r}")
        if len(warm_start.strengths) > p or len(warm_start.context_weights) != k:
            raise ValueError("warm start must match players and context columns")
        initial[:len(warm_start.strengths)] = np.nan_to_num(warm_start.strengths, nan=0.0)
        initial[p:] = warm_start.context_weights
    theta = (tensor(initial) / scale).detach().requires_grad_(True)
    # A block is long enough for LBFGS history to develop between rank checks.
    block = 20
    optimizer = torch.optim.LBFGS([theta], max_iter=block, history_size=20,
                                  tolerance_grad=0, tolerance_change=0,
                                  line_search_fn="strong_wolfe")
    def closure() -> torch.Tensor:
        optimizer.zero_grad()
        values = theta * scale
        strength, beta = values[:p], values[p:]
        z = strength[ki] - strength[vi] + xt @ beta
        residual = (strength - design_t @ (projection @ strength)) * seen
        loss = (weights * functional.softplus(-z)).sum()
        loss = loss + precision * residual.square().sum() / 2 + ridge * beta.square().sum() / 2
        loss.backward()
        return loss

    iterations = 0
    converged = False
    while iterations < config.optimizer.iterations:
        before = (theta.detach() * scale)[:p][seen].clone()
        optimizer.param_groups[0]["max_iter"] = min(block, config.optimizer.iterations - iterations)
        previous = optimizer.state[theta].get("n_iter", 0)
        optimizer.step(closure)
        step_count = optimizer.state[theta]["n_iter"] - previous
        iterations += step_count
        after = (theta.detach() * scale)[:p][seen]
        old_order = torch.argsort(torch.argsort(before))
        new_order = torch.argsort(torch.argsort(after))
        size = len(after)
        rank_error = (6 * (old_order - new_order).to(dtype).square().sum()
                      / (size * (size * size - 1))) if size > 1 else torch.zeros((), device=device)
        change = (after - before).abs().max()
        # A stalled line search is not convergence if the diagonal-scaled
        # gradient still predicts a material parameter correction.
        assert theta.grad is not None  # The optimizer closure always computes it.
        correction = (theta.grad.detach() * scale).abs().max()
        if (rank_error <= config.optimizer.tolerance
                and change <= config.optimizer.tolerance ** 0.5
                and correction <= config.optimizer.tolerance ** 0.5):
            converged = True
            break
        if step_count == 0:
            break
    with torch.no_grad():
        values = theta * scale
        strength, beta = values[:p], values[p:]
        offset = strength[seen].mean()
        strength = strength - offset
        prior = projection @ strength
        z = strength[ki] - strength[vi] + xt @ beta
        probability = torch.sigmoid(z)
        curvature = weights * probability * (1 - probability)
        hessian = torch.zeros(p, dtype=dtype, device=device)
        hessian.scatter_add_(0, ki, curvature)
        hessian.scatter_add_(0, vi, curvature)
        uncertainty = torch.rsqrt(hessian + precision)
        strength[~seen] = float("nan")
        uncertainty[~seen] = float("nan")
        return FitResult(strength.cpu().numpy(), uncertainty.cpu().numpy(), beta.cpu().numpy(),
                         float(prior[0]), float(prior[1]), float(prior[2]), iterations,
                         converged, duels.context_names, as_of)


def fit_context_only(duels: DuelTable, config: DuelRatingConfig, as_of: int) -> ContextOnlyFit:
    """Fit the context weights alone: ``P(kill) = sigmoid(x . beta)``, all strengths fixed at zero.

    Same data, time weights and context ridge as ``fit``, so the comparison with the full model isolates
    what the strengths add.  The problem has one weight per context column, so it is solved by Newton's
    method on the configured device.
    """
    if config.optimizer.device == "cuda" and not torch.cuda.is_available():
        raise RuntimeError("CUDA is configured but PyTorch CUDA is unavailable")
    _validate_context_names(duels.context_names, config.model.context_features)
    mask = duels.day < as_of
    if not mask.any():
        raise ValueError("no duels before the as-of day")
    device = torch.device(config.optimizer.device)
    dtype = getattr(torch, config.optimizer.dtype)
    x = torch.as_tensor(duels.context[mask], dtype=dtype, device=device)
    if not bool(torch.isfinite(x).all()):
        raise ValueError("historical context must be finite")
    ages = torch.as_tensor((as_of - duels.day[mask]).astype(np.float64), dtype=dtype, device=device)
    weights = torch.exp2(-ages / config.model.half_life_days)
    ridge = config.model.context_ridge
    k = x.shape[1]
    beta = torch.zeros(k, dtype=dtype, device=device)
    iterations, converged = 0, False
    identity = torch.eye(k, dtype=dtype, device=device)
    while iterations < config.optimizer.iterations:
        z = x @ beta
        gradient = -(x.T @ (weights * torch.sigmoid(-z))) + ridge * beta
        curvature = weights * torch.sigmoid(z) * torch.sigmoid(-z)
        hessian = (x.T * curvature) @ x + ridge * identity
        step = torch.linalg.solve(hessian, gradient)
        beta = beta - step
        iterations += 1
        if float(step.abs().max()) <= config.optimizer.tolerance:
            converged = True
            break
    return ContextOnlyFit(beta.cpu().numpy(), iterations, converged, duels.context_names, as_of)
