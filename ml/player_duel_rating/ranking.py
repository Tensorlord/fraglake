"""Ranking: from one fit to the ordered list of eligible players.

The fit rates every player it has seen; the published list is a different object. For an as-of
day this module decides who is listed (eligibility), re-anchors the scale on the listed players,
orders them by the conservative score and attaches identity and evidence counts.

Eligibility, all measured on matches strictly before the as-of day (the fit never sees later ones):
a player is listed when the fit rated them, they played at least ``ranking.min_maps`` maps within
the last ``ranking.map_window_days`` days and their last map is at most
``ranking.max_days_since_match`` days old.

Scores of a listed player:

* ``strength``: the fitted strength minus the mean strength of the listed players, so the mean of
  the list is 0 on every date.
* ``conservative_score``: ``strength - ranking.k * uncertainty``.
* ``display_score``: the conservative score mapped linearly onto
  ``[ranking.display_min, ranking.display_max]``, the lowest listed player at the minimum and the
  highest at the maximum (the midpoint when all listed scores are equal).  The scale is relative
  to the list of that day, so display scores of different dates are not comparable; the strengths
  and conservative scores are on one fitted scale per date.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np
import numpy.typing as npt
import pyarrow as pa

from .config import RankingConfig

if TYPE_CHECKING:
    from .duel_extraction import DuelExtraction
    from .duel_strength_fit import FitResult

RANKING_SCHEMA = pa.schema([
    ("as_of", pa.date32()), ("rank", pa.int32()), ("steam_id", pa.int64()), ("hltv_id", pa.int32()),
    ("name", pa.string()), ("strength", pa.float64()), ("uncertainty", pa.float64()),
    ("conservative_score", pa.float64()), ("display_score", pa.float64()), ("duel_count", pa.int64()),
    ("map_count", pa.int64()), ("maps_in_window", pa.int64()), ("last_match_date", pa.date32())])


@dataclass(frozen=True)
class RankingEvidence:
    """Columnar evidence behind a ranking: who dueled and played when, and who the players are.

    Row ``i`` of every per-player array is player index ``i`` of the duel table the fit used.
    ``duel_*`` hold one row per duel, ``map_*`` one row per player-map.  Arrays are never modified.
    """

    duel_killer: npt.NDArray[np.integer]
    duel_victim: npt.NDArray[np.integer]
    duel_day: npt.NDArray[np.integer]
    map_player: npt.NDArray[np.integer]
    map_day: npt.NDArray[np.integer]
    steam_id: pa.Array
    hltv_id: pa.Array
    name: pa.Array

    @classmethod
    def from_extraction(cls, extraction: DuelExtraction) -> RankingEvidence:
        duels, maps, players = extraction.duels, extraction.player_maps, extraction.players
        return cls(duels.column("killer_idx").to_numpy(), duels.column("victim_idx").to_numpy(),
                   duels.column("day").to_numpy(), maps.column("player_idx").to_numpy(),
                   maps.column("day").to_numpy(), players.column("steam_id").combine_chunks(),
                   players.column("hltv_id").combine_chunks(), players.column("name").combine_chunks())


def _dates(days: npt.NDArray[np.integer]) -> pa.Array:
    return pa.array(days.astype(np.int32), pa.int32()).cast(pa.date32())


def rank_players(result: FitResult, evidence: RankingEvidence, config: RankingConfig, as_of: int) -> pa.Table:
    """The eligible players of ``result`` ordered by conservative score, as a ``RANKING_SCHEMA`` table."""
    players = len(result.strengths)
    before = evidence.duel_day < as_of
    duels = (np.bincount(evidence.duel_killer[before], minlength=players)
             + np.bincount(evidence.duel_victim[before], minlength=players))
    played = evidence.map_day < as_of
    map_player, map_day = evidence.map_player[played], evidence.map_day[played]
    maps = np.bincount(map_player, minlength=players)
    in_window = as_of - map_day <= config.map_window_days
    recent = np.bincount(map_player[in_window], minlength=players)
    last_day = np.full(players, np.iinfo(np.int64).min, dtype=np.int64)
    np.maximum.at(last_day, map_player, map_day.astype(np.int64))

    rated = np.isfinite(result.strengths)
    eligible = (rated & (recent >= config.min_maps) & (maps > 0)
                & (as_of - last_day <= config.max_days_since_match))
    chosen = np.flatnonzero(eligible)
    if len(chosen) == 0:
        return RANKING_SCHEMA.empty_table()

    strength = result.strengths[chosen] - result.strengths[chosen].mean()
    uncertainty = result.uncertainties[chosen]
    conservative = strength - config.k * uncertainty
    low, high = conservative.min(), conservative.max()
    span = config.display_max - config.display_min
    display = (config.display_min + (conservative - low) / (high - low) * span if high > low
               else np.full(len(chosen), config.display_min + span / 2))
    steam = evidence.steam_id.take(pa.array(chosen))
    # Equal scores are ordered by SteamID so a rerun lists the same order.
    order = np.lexsort((steam.to_numpy(), -conservative))
    chosen = chosen[order]
    strength, uncertainty, conservative, display = (
        value[order] for value in (strength, uncertainty, conservative, display))
    take = pa.array(chosen)
    return pa.table({
        "as_of": _dates(np.full(len(chosen), as_of)),
        "rank": pa.array(np.arange(1, len(chosen) + 1, dtype=np.int32)),
        "steam_id": evidence.steam_id.take(take),
        "hltv_id": evidence.hltv_id.take(take),
        "name": evidence.name.take(take),
        "strength": pa.array(strength), "uncertainty": pa.array(uncertainty),
        "conservative_score": pa.array(conservative), "display_score": pa.array(display),
        "duel_count": pa.array(duels[chosen].astype(np.int64)),
        "map_count": pa.array(maps[chosen].astype(np.int64)),
        "maps_in_window": pa.array(recent[chosen].astype(np.int64)),
        "last_match_date": _dates(last_day[chosen]),
    }, schema=RANKING_SCHEMA)
