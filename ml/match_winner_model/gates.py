"""The fail-closed gates of the jobs and the gate report (spec "Gates"; thresholds in ``gates`` of the config).

| Gate | Fails when | Effect |
|---|---|---|
| ``staleness`` | the latest played-match day in the inputs is more than ``max_data_age_days`` before the as-of day | fixture predictions withheld; ratings and history still published (spec Q11) |
| ``row_count_drop`` | input matches, maps or veto rows are fewer than the previous stored run's by more than ``max_row_drop_share`` | nothing published, exit 3 |
| ``missing_share`` | share of fixtures with ``unknown_team`` above ``max_unknown_team_share``, or share of expected-lineup players of the fixtures without a strength above ``max_missing_strength_share`` | nothing published, exit 3 |
| ``sanity`` | a probability outside [0, 1] or missing on a predicted row, ``p(team1) + p(team2) != 1`` beyond ``SANITY_TOLERANCE``, or a repeated (as-of day, match, map, predictor) | nothing published, exit 3 |
| ``code_parity`` | production predictions on the frozen research slice differ from the reference by more than ``max_abs_prob_diff`` or in log loss by more than ``max_log_loss_diff``, or the scored rows differ | exit 3 (``parity``) |
| ``not_worse`` | the candidate's log loss on the evaluation month exceeds production's by more than ``not_worse_tolerance`` (map or series) | no promotion (``fit-monthly`` exit 3) |

``p(team2)`` is computed independently: the same model on the swapped orientation (every team1 - team2 feature
negated), so the sanity gate checks the antisymmetry of what is published.
"""
from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import numpy as np
import pandas as pd

STALENESS = "staleness"
ROW_COUNT_DROP = "row_count_drop"
MISSING_SHARE = "missing_share"
SANITY = "sanity"
CODE_PARITY = "code_parity"
NOT_WORSE = "not_worse"

SANITY_TOLERANCE = 1e-12  # spec: p(team1) + p(team2) = 1 within 1e-12
ROW_COUNT_TABLES = ("matches", "maps", "vetoes")


@dataclass(frozen=True)
class GateResult:
    name: str
    passed: bool
    detail: Mapping[str, Any] = field(default_factory=dict)  # JSON-safe

    def to_document(self) -> dict[str, Any]:
        return {"passed": self.passed, **dict(self.detail)}


@dataclass(frozen=True)
class GateReport:
    gates: tuple[GateResult, ...]

    @property
    def passed(self) -> bool:
        return all(gate.passed for gate in self.gates)

    def failed(self) -> tuple[str, ...]:
        return tuple(gate.name for gate in self.gates if not gate.passed)

    def get(self, name: str) -> GateResult | None:
        return next((gate for gate in self.gates if gate.name == name), None)

    def to_document(self) -> dict[str, Any]:
        return {"passed": self.passed, "gates": {gate.name: gate.to_document() for gate in self.gates}}


def staleness(data_day: date | None, as_of: date, max_age_days: int) -> GateResult:
    age = None if data_day is None else (as_of - data_day).days
    passed = age is not None and age <= max_age_days
    return GateResult(STALENESS, passed, {"data_day": None if data_day is None else data_day.isoformat(),
                                          "age_days": age, "max_data_age_days": max_age_days,
                                          "action": None if passed else "fixture_predictions_withheld"})


def row_count_drop(current: Mapping[str, int], previous: Mapping[str, int] | None, max_share: float) -> GateResult:
    """Each table of ``ROW_COUNT_TABLES`` against the previous stored run (none: passes, nothing to compare)."""
    if previous is None:
        return GateResult(ROW_COUNT_DROP, True, {"current": dict(current), "previous": None})
    dropped = {}
    for table in ROW_COUNT_TABLES:
        before, now = int(previous[table]), int(current[table])
        if before > 0 and (before - now) / before > max_share:
            dropped[table] = {"previous": before, "current": now}
    return GateResult(ROW_COUNT_DROP, not dropped, {"current": dict(current), "previous": dict(previous),
                                                    "max_row_drop_share": max_share, "dropped": dropped})


def missing_share(fixtures: pd.DataFrame, max_unknown_team_share: float,
                  max_missing_strength_share: float) -> GateResult:
    """Over the fixtures of the as-of day: ``team1_hltv_id``, ``team2_hltv_id``, ``lineup1``, ``lineup2``
    (tuples or None), ``strength_players1``, ``strength_players2``. No fixture: passes."""
    count = len(fixtures)
    unknown = int((fixtures.team1_hltv_id.isna() | fixtures.team2_hltv_id.isna()).sum()) if count else 0
    players = rated = 0
    for side in (1, 2):
        for lineup, strong in zip(fixtures[f"lineup{side}"], fixtures[f"strength_players{side}"]):
            if isinstance(lineup, (tuple, list)):
                players += len(lineup)
                rated += int(strong)
    unknown_share = unknown / count if count else 0.0
    missing = (players - rated) / players if players else 0.0
    passed = unknown_share <= max_unknown_team_share and missing <= max_missing_strength_share
    return GateResult(MISSING_SHARE, passed, {
        "fixtures": count, "unknown_team": unknown, "unknown_team_share": unknown_share,
        "max_unknown_team_share": max_unknown_team_share, "lineup_players": players,
        "lineup_players_without_strength": players - rated, "missing_strength_share": missing,
        "max_missing_strength_share": max_missing_strength_share})


def _sanity_problems(rows: pd.DataFrame, key: Sequence[str]) -> dict[str, int]:
    predicted = (rows.status == "predicted").to_numpy()
    p1 = rows.p_team1_win.astype(float).to_numpy()
    p2 = rows.p_team2_win.astype(float).to_numpy()
    with np.errstate(invalid="ignore"):
        outside = predicted & ~((p1 >= 0) & (p1 <= 1) & (p2 >= 0) & (p2 <= 1))
        not_one = predicted & ~(np.abs(p1 + p2 - 1) <= SANITY_TOLERANCE)
    return {"probability_outside_unit_interval_or_missing": int(outside.sum()),
            "team_probabilities_not_summing_to_one": int((not_one & ~outside).sum()),
            "repeated_keys": int(rows.duplicated(list(key)).sum())}


def sanity(match_rows: pd.DataFrame, map_rows: pd.DataFrame) -> GateResult:
    """Prediction rows (``status``, ``p_team1_win``, ``p_team2_win`` and their keys) of both levels."""
    problems = {"series": _sanity_problems(match_rows, ("as_of_day", "hltv_match_id", "predictor")),
                "map": _sanity_problems(map_rows, ("as_of_day", "hltv_match_id", "map_name", "predictor"))}
    passed = not any(n for level in problems.values() for n in level.values())
    return GateResult(SANITY, passed, {"tolerance": SANITY_TOLERANCE, "problems": problems})


def code_parity(comparisons: Mapping[str, Mapping[str, Any]], max_abs_prob_diff: float,
                max_log_loss_diff: float) -> GateResult:
    """``comparisons``: per ``<window>:<level>:<predictor>`` the counts ``only_production``, ``only_reference``,
    and ``max_abs_prob_diff``, ``log_loss_diff`` on the common rows."""
    failing = sorted(name for name, c in comparisons.items()
                     if c["only_production"] or c["only_reference"] or not c["rows"]
                     or not c["max_abs_prob_diff"] <= max_abs_prob_diff
                     or not abs(c["log_loss_diff"]) <= max_log_loss_diff)
    return GateResult(CODE_PARITY, not failing, {"max_abs_prob_diff": max_abs_prob_diff,
                                                 "max_log_loss_diff": max_log_loss_diff, "failing": failing,
                                                 "comparisons": {k: dict(v) for k, v in comparisons.items()}})


def not_worse(candidate: Mapping[str, float], production: Mapping[str, float] | None,
              tolerance: float) -> GateResult:
    """Log losses per level (``series``, ``map``); no production model: passes (nothing to be worse than)."""
    if production is None:
        return GateResult(NOT_WORSE, True, {"candidate": dict(candidate), "production": None,
                                            "tolerance": tolerance})
    worse = sorted(level for level in candidate
                   if not (math.isfinite(candidate[level]) and math.isfinite(production[level])
                           and candidate[level] <= production[level] + tolerance))
    return GateResult(NOT_WORSE, not worse, {"candidate": dict(candidate), "production": dict(production),
                                             "tolerance": tolerance, "worse": worse})
