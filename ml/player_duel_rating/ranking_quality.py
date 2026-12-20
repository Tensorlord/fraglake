"""Ranking-quality reports: does the ranking look right, and is it stable?

Each report is computed on ranked lists (``ranking.rank_players`` of fits at a series of as-of days),
never on outcomes.  For an as-of day ``D`` a list is what the pipeline would publish on ``D``: fit
on the duels strictly before ``D``, eligible players, ordered by conservative score.

Reports (``ranking_quality`` returns them as one JSON-ready dict)
-----------------------------------------------------------------
* ``top_players_from_top_teams``: how many of the top 20 and the top 50 come from a top-30 team,
  for the new rating and for ``player_strength_v1``.  A player's team at ``D`` is the team of their
  last map before ``D``; that team is a top team when its HLTV rank on the snapshot before ``D`` is
  ``TOP_TEAMS`` or better.  A player with no known team, or a team without a rank, is counted as
  not from a top team (and the unknown teams are counted separately).  The legacy list is the
  published leaderboard (non-provisional players, ordered by conservative rating) restricted to
  players whose last snapshot is at most ``ranking.max_days_since_match`` days old.
* ``legacy_high_players``: the players among the top ``comparison.legacy_top_n`` of
  ``player_strength_v1`` that do not come from a top-30 team, with their position in the new list
  (``null`` when the new list does not include them), at every date; the entries are listed for the
  last date, the counts for all.
* ``rank_movement``: from one date to the next, how many of the top 50 stay in the top 50 and how
  far the stayers move.
* ``top20_sensitivity``: the top 20 refitted for every combination of ``comparison.sensitivity``
  half-lives and prior strengths (each variant a warm-started chain over the dates, from a cold
  first fit), as overlap with the top 20 of the configured model and the count from top-30 teams.
* ``unranked_prior``: how many of the top 20 and top 50 are players whose team had no rank at their
  first match, so their prior is the fitted constant ``u``.  Varying ``u`` on its own would change
  the model (it is fitted), so its influence is shown by this share, not by a refit.

Nothing here changes the model: it only calls ``fit`` and ``rank_players`` the way the pipeline does.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Mapping, Sequence

import numpy as np
import numpy.typing as npt
import pyarrow as pa

from .comparison_baselines import LegacyHistory, RankLookup, epoch_days, last_per_group
from .config import DuelRatingConfig, expand_grid
from .duel_strength_fit import DuelTable, FitResult, fit
from .pipeline import EPOCH
from .ranking import RankingEvidence, rank_players

Array = npt.NDArray[Any]

TOP_TEAMS = 30
LIST_SIZES = (20, 50)
MOVEMENT_LIST_SIZE = 50
SENSITIVITY_LIST_SIZE = 20
NO_TEAM = -1


def _iso(day: int) -> str:
    return (EPOCH + timedelta(days=int(day))).isoformat()


def cut_evidence(evidence: RankingEvidence, limit_day: int) -> RankingEvidence:
    """The evidence restricted to duels and maps before ``limit_day`` (nothing later can reach a list)."""
    duel = evidence.duel_day < limit_day
    played = evidence.map_day < limit_day
    return RankingEvidence(evidence.duel_killer[duel], evidence.duel_victim[duel], evidence.duel_day[duel],
                           evidence.map_player[played], evidence.map_day[played], evidence.steam_id,
                           evidence.hltv_id, evidence.name)


class PlayerTeams:
    """The HLTV team of each player as of a day: the team of their last map before it."""

    def __init__(self, player_maps: pa.Table, player_count: int):
        player = player_maps.column("player_idx").to_numpy().astype(np.int64)
        day = epoch_days(player_maps.column("day"))
        team = np.asarray(player_maps.column("team_hltv_id").fill_null(NO_TEAM).to_numpy(zero_copy_only=False),
                          dtype=np.int64)
        known = team != NO_TEAM
        player, day, team = player[known], day[known], team[known]
        order = np.lexsort((team, day, player))
        self._player, self._day, self._team = player[order], day[order], team[order]
        self._count = player_count

    def at(self, day: int) -> Array:
        """Team id per player index (``NO_TEAM`` for a player with no map before ``day``)."""
        rows = np.flatnonzero(self._day < day)
        last = rows[last_per_group(self._player[rows])]
        result = np.full(self._count, NO_TEAM, dtype=np.int64)
        result[self._player[last]] = self._team[last]
        return result


@dataclass(frozen=True)
class QualityInputs:
    """Everything the reports read, fixed for one evaluation section.

    ``table`` is day-sorted and already cut at the evaluation limit; ``player_steam`` is the SteamID
    of every player index in ascending order; ``unranked_at_first_match`` flags the players whose
    prior is the constant ``u``.
    """

    config: DuelRatingConfig
    table: DuelTable
    evidence: RankingEvidence
    player_steam: Array
    unranked_at_first_match: Array
    teams: PlayerTeams
    legacy: LegacyHistory
    ranks: RankLookup


@dataclass(frozen=True)
class _List:
    """Ranked list at one day: SteamIDs best first."""

    as_of: int
    steam: Array


def _fit_lists(inputs: QualityInputs, config: DuelRatingConfig, dates: Sequence[int]) -> list[_List]:
    """Warm-started chain over ``dates`` (cold first fit) and the ranked list of each."""
    lists: list[_List] = []
    previous: FitResult | None = None
    for as_of in dates:
        high = int(np.searchsorted(inputs.table.day, as_of, side="left"))
        history = DuelTable(inputs.table.killer[:high], inputs.table.victim[:high], inputs.table.context[:high],
                            inputs.table.context_names, inputs.table.day[:high], inputs.table.team_rank)
        result = fit(history, config, as_of, warm_start=previous)
        ranking = rank_players(result, inputs.evidence, config.ranking, as_of)
        lists.append(_List(as_of, np.asarray(ranking.column("steam_id").to_pylist(), dtype=np.int64)))
        previous = result
    return lists


def _team_report(inputs: QualityInputs, steam: Array, day: int) -> dict[str, Any]:
    """Team facts of ``steam`` players as of ``day``: team id, rank and whether it is a top team."""
    position = np.minimum(np.searchsorted(inputs.player_steam, steam), max(len(inputs.player_steam) - 1, 0))
    known = (len(inputs.player_steam) > 0) & (inputs.player_steam[position] == steam) if len(steam) else \
        np.zeros(0, dtype=bool)
    teams = np.where(known, inputs.teams.at(day)[position], NO_TEAM) if len(steam) else np.zeros(0, dtype=np.int64)
    ranks = inputs.ranks.rank_at(teams, np.full(len(teams), day))
    return {"team": teams, "rank": ranks, "top_team": ranks <= TOP_TEAMS}


def _top_counts(inputs: QualityInputs, steam: Array, day: int) -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {}
    for size in LIST_SIZES:
        chosen = steam[:size]
        facts = _team_report(inputs, chosen, day)
        result[f"top{size}"] = {"listed": len(chosen), "from_top_teams": int(facts["top_team"].sum()),
                                "team_unknown": int((facts["team"] == NO_TEAM).sum())}
    return result


def _summary(values: Sequence[float]) -> dict[str, float | None]:
    return {"min": float(min(values)) if values else None, "mean": float(np.mean(values)) if values else None,
            "last": float(values[-1]) if values else None}


def _top_players_from_top_teams(inputs: QualityInputs, lists: Sequence[_List],
                                legacy_lists: Sequence[_List]) -> dict[str, Any]:
    per_date: list[dict[str, Any]] = [
        {"as_of": _iso(new.as_of), "new": _top_counts(inputs, new.steam, new.as_of),
         "legacy": _top_counts(inputs, old.steam, old.as_of)} for new, old in zip(lists, legacy_lists)]
    summary = {system: {f"top{size}": _summary([row[system][f"top{size}"]["from_top_teams"] for row in per_date])
                        for size in LIST_SIZES} for system in ("new", "legacy")}
    return {"top_teams": TOP_TEAMS, "list_sizes": list(LIST_SIZES), "per_date": per_date, "summary": summary}


def _legacy_high_players(inputs: QualityInputs, lists: Sequence[_List]) -> dict[str, Any]:
    top_n = inputs.config.comparison.legacy_top_n
    max_days = inputs.config.ranking.max_days_since_match
    per_date: list[dict[str, Any]] = []
    entries: list[dict[str, Any]] = []
    for new in lists:
        legacy = inputs.legacy.ranked_before(new.as_of, max_days)
        high = legacy.steam_id[:top_n]
        facts = _team_report(inputs, high, new.as_of)
        outside = np.flatnonzero(~facts["top_team"])
        position = {int(steam): index + 1 for index, steam in enumerate(new.steam)}
        new_positions = [position.get(int(high[i])) for i in outside]
        per_date.append({"as_of": _iso(new.as_of), "legacy_listed": len(legacy.steam_id), "legacy_top_n": len(high),
                         "outside_top_teams": len(outside),
                         "in_new_top_n": sum(1 for p in new_positions if p is not None and p <= top_n),
                         "not_in_new_list": sum(1 for p in new_positions if p is None)})
        entries = [{"steam_id": str(int(high[i])), "name": legacy.name[i],
                    "team_hltv_id": None if facts["team"][i] == NO_TEAM else int(facts["team"][i]),
                    "team_rank": None if np.isnan(facts["rank"][i]) else int(facts["rank"][i]),
                    "legacy_position": int(i) + 1,
                    "legacy_conservative_rating": float(legacy.conservative_rating[i]),
                    "new_position": position.get(int(high[i]))} for i in outside]
    return {"legacy_top_n": top_n, "top_teams": TOP_TEAMS, "per_date": per_date,
            "entries_as_of": per_date[-1]["as_of"] if per_date else None, "entries": entries}


def _rank_movement(lists: Sequence[_List]) -> dict[str, Any]:
    transitions: list[dict[str, Any]] = []
    for before, after in zip(lists, lists[1:]):
        earlier = {int(s): i + 1 for i, s in enumerate(before.steam[:MOVEMENT_LIST_SIZE])}
        later = {int(s): i + 1 for i, s in enumerate(after.steam[:MOVEMENT_LIST_SIZE])}
        stayers = [s for s in later if s in earlier]
        change = [abs(later[s] - earlier[s]) for s in stayers]
        transitions.append({
            "from": _iso(before.as_of), "to": _iso(after.as_of), "days": after.as_of - before.as_of,
            "retained": len(stayers), "entered": len(later) - len(stayers), "left": len(earlier) - len(stayers),
            "mean_abs_rank_change": float(np.mean(change)) if change else None,
            "max_abs_rank_change": int(max(change)) if change else None})
    changes = [t["mean_abs_rank_change"] for t in transitions if t["mean_abs_rank_change"] is not None]
    return {"list_size": MOVEMENT_LIST_SIZE, "transitions": transitions,
            "mean_retained": float(np.mean([t["retained"] for t in transitions])) if transitions else None,
            "mean_abs_rank_change": float(np.mean(changes)) if changes else None}


def _sensitivity(inputs: QualityInputs, dates: Sequence[int], base: Sequence[_List]) -> dict[str, Any]:
    config = inputs.config
    grid = config.comparison.sensitivity
    variants = expand_grid(config, {"model.half_life_days": list(grid.half_life_days),
                                    "model.prior_strength": list(grid.prior_strength)})
    base_top = [set(map(int, item.steam[:SENSITIVITY_LIST_SIZE])) for item in base]
    rows: list[dict[str, Any]] = []
    for variant in variants:
        is_base = (variant.model.half_life_days, variant.model.prior_strength) == (
            config.model.half_life_days, config.model.prior_strength)
        lists = list(base) if is_base else _fit_lists(inputs, variant, dates)
        overlap = [len(base_top[i] & set(map(int, item.steam[:SENSITIVITY_LIST_SIZE])))
                   for i, item in enumerate(lists)]
        from_top = [_top_counts(inputs, item.steam, item.as_of)["top20"]["from_top_teams"] for item in lists]
        rows.append({"half_life_days": variant.model.half_life_days, "prior_strength": variant.model.prior_strength,
                     "is_configured": is_base, "overlap_per_date": overlap, "overlap": _summary(overlap),
                     "from_top_teams_per_date": from_top, "from_top_teams": _summary(from_top)})
    return {"list_size": SENSITIVITY_LIST_SIZE, "dates": [_iso(d) for d in dates], "variants": rows}


def _unranked_prior(inputs: QualityInputs, lists: Sequence[_List]) -> dict[str, Any]:
    per_date: list[dict[str, Any]] = []
    for item in lists:
        row: dict[str, Any] = {"as_of": _iso(item.as_of)}
        position = np.minimum(np.searchsorted(inputs.player_steam, item.steam), max(len(inputs.player_steam) - 1, 0))
        flag = (inputs.unranked_at_first_match[position] if len(item.steam) else np.zeros(0, dtype=bool))
        row["listed"] = len(item.steam)
        row["listed_using_u"] = int(flag.sum())
        for size in LIST_SIZES:
            row[f"top{size}_using_u"] = int(flag[:size].sum())
        per_date.append(row)
    return {"per_date": per_date,
            "top20_using_u": _summary([r["top20_using_u"] for r in per_date]),
            "top50_using_u": _summary([r["top50_using_u"] for r in per_date])}


def ranking_quality(inputs: QualityInputs, dates: Sequence[int]) -> dict[str, Any]:
    """All ranking-quality reports for the as-of ``dates`` (days, ascending)."""
    lists = _fit_lists(inputs, inputs.config, dates)
    max_days = inputs.config.ranking.max_days_since_match
    legacy_lists = [_List(d, inputs.legacy.ranked_before(d, max_days).steam_id) for d in dates]
    return {
        "dates": [_iso(d) for d in dates],
        "top_players_from_top_teams": _top_players_from_top_teams(inputs, lists, legacy_lists),
        "legacy_high_players": _legacy_high_players(inputs, lists),
        "rank_movement": _rank_movement(lists),
        "top20_sensitivity": _sensitivity(inputs, dates, lists),
        "unranked_prior": _unranked_prior(inputs, lists),
    }


def top20_from_top_teams(report: Mapping[str, Any]) -> int | None:
    """The worst (smallest) count of top-20 players from top-30 teams over the dates, for the acceptance check."""
    value = report["top_players_from_top_teams"]["summary"]["new"]["top20"]["min"]
    return None if value is None else int(value)
