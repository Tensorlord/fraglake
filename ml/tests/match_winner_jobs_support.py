"""Builders shared by the match winner job tests: a tiny synthetic history, fakes of the job services.

``SyntheticHistory`` is a small HLTV-like world (12 teams of five players, Bo1/Bo3 matches with vetoes, demo
outcomes, weekly rankings) from 2026-01-12 to 2026-05-09. Each team has a hidden strength that decides its maps,
so a fitted model beats a coin. ``frames(cut)`` and ``fixtures(as_of)`` give what the platform database would give
on that day; ``changes`` let one test alter one thing (fewer rows, an unknown team, stale data).
"""
from __future__ import annotations

import hashlib
import io
from bisect import bisect_right
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, BinaryIO

import numpy as np
import pandas as pd
import yaml

from cs_platform_common.artifact_store import ArtifactStore
from player_duel_rating.strength_history import PlayerStrength, StrengthsAsOf
from prematch_features.sources import FIXTURE_COLUMNS, SourceFrames, fixtures_from_matches

from match_winner_model.config import MatchWinnerConfig, load_config
from match_winner_model.jobs import JobContext
from match_winner_model.publication import PublicationContent, PublicationResult

EXAMPLE_CONFIG = (Path(__file__).resolve().parents[1] / "match_winner_model" / "config"
                  / "match_winner.example.yaml")
FIRST_DAY = date(2026, 1, 12)
LAST_DAY = date(2026, 5, 9)
TEAMS = tuple(range(1, 13))
MAP_POOL = ("ancient", "anubis", "dust2", "inferno", "mirage", "nuke", "train")
MATCHES_PER_DAY = 3
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
GIT_COMMIT = "a" * 40
STEAM_BASE = 76561190000000000


def players(team: int) -> tuple[int, ...]:
    return tuple(100 * team + k for k in range(1, 6))


def steam(player: int) -> int:
    return STEAM_BASE + player


def _days(first: date, last: date) -> list[date]:
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def _veto(rng, t1: int, t2: int, best_of: int) -> tuple[list[tuple[int, str, str]], list[str]]:
    order = list(rng.permutation(MAP_POOL))
    actions = (["REMOVED"] * 6 if best_of == 1
               else ["REMOVED", "REMOVED", "PICKED", "PICKED", "REMOVED", "REMOVED"])
    steps = [(t1 if i % 2 == 0 else t2, action, order[i]) for i, action in enumerate(actions)]
    steps.append((t1, "LEFT_OVER", order[6]))
    played = [order[6]] if best_of == 1 else [order[2], order[3], order[6]]
    return steps, played


@dataclass
class SyntheticHistory:
    seed: int = 7
    matches: pd.DataFrame = field(init=False)
    vetoes: pd.DataFrame = field(init=False)
    player_maps: pd.DataFrame = field(init=False)
    map_outcomes: pd.DataFrame = field(init=False)
    rankings: pd.DataFrame = field(init=False)
    strength: dict[int, float] = field(init=False)

    def __post_init__(self) -> None:
        rng = np.random.default_rng(self.seed)
        self.strength = {t: float(s) for t, s in zip(TEAMS, rng.normal(0, 1.0, len(TEAMS)))}
        skill = {(t, m): float(rng.normal(0, 0.4)) for t in TEAMS for m in MAP_POOL}
        matches, vetoes, pmaps, outcomes = [], [], [], []
        key = 0
        for day in _days(FIRST_DAY, LAST_DAY):
            for slot in range(MATCHES_PER_DAY):
                key += 1
                t1, t2 = (int(t) for t in rng.choice(TEAMS, 2, replace=False))
                best_of = int(rng.choice([1, 3], p=[0.4, 0.6]))
                steps, order = _veto(rng, t1, t2, best_of)
                w1 = w2 = 0
                played = []
                for name in order:
                    if max(w1, w2) == best_of // 2 + 1:
                        break
                    logit = self.strength[t1] - self.strength[t2] + skill[(t1, name)] - skill[(t2, name)]
                    won = bool(rng.random() < 1 / (1 + np.exp(-logit)))
                    w1, w2 = w1 + won, w2 + (not won)
                    played.append(name)
                    outcomes.append(dict(hltv_match_id=10_000 + key, map_name=name, day=pd.Timestamp(day),
                                         team_a_hltv_id=t1, team_b_hltv_id=t2, a_won_map=won,
                                         a_final_rounds=13 if won else int(rng.integers(3, 12)),
                                         b_final_rounds=int(rng.integers(3, 12)) if won else 13))
                    for team in (t1, t2):
                        for player in players(team):
                            pmaps.append(dict(match_key=key, map_order=len(played), team_hltv_id=team,
                                              player_hltv_id=player))
                start = pd.Timestamp(day) + pd.Timedelta(hours=12 + 3 * slot)
                matches.append(dict(match_key=key, hltv_match_id=10_000 + key, start_time=start,
                                    day=pd.Timestamp(day), hltv_event_id=1 + key // 60,
                                    event_name=f"Synthetic Cup {1 + key // 60}", best_of=best_of, team1_hltv_id=t1,
                                    team2_hltv_id=t2, winner_team_hltv_id=t1 if w1 > w2 else t2, team1_score=w1,
                                    team2_score=w2, maps=tuple(played)))
                vetoes.extend(dict(match_key=key, veto_sequence_number=i + 1, hltv_team_id=team, action_type=action,
                                   map_name=name) for i, (team, action, name) in enumerate(steps))
        frame = pd.DataFrame(matches)
        for column in ("hltv_event_id", "best_of", "team1_hltv_id", "team2_hltv_id", "winner_team_hltv_id",
                       "team1_score", "team2_score"):
            frame[column] = frame[column].astype("Int64")
        self.matches = frame
        self.vetoes = pd.DataFrame(vetoes)
        self.player_maps = pd.DataFrame(pmaps)
        self.map_outcomes = pd.DataFrame(outcomes)
        snapshots = []
        for monday in _days(date(2026, 1, 5), LAST_DAY)[::7]:
            noisy = {t: s + float(rng.normal(0, 0.3)) for t, s in self.strength.items()}
            for rank, team in enumerate(sorted(TEAMS, key=lambda t: -noisy[t]), start=1):
                snapshots.append(dict(snapshot_date=pd.Timestamp(monday), hltv_team_id=team, hltv_world_rank=rank,
                                      hltv_points=1000 - 50 * rank))
        rankings = pd.DataFrame(snapshots)
        rankings["hltv_points"] = rankings.hltv_points.astype("Int64")
        self.rankings = rankings

    def identities(self) -> pd.DataFrame:
        ids = [p for t in TEAMS for p in players(t)]
        return pd.DataFrame({"hltv_player_id": ids, "steam_id_64": [steam(p) for p in ids]})

    def rosters(self) -> pd.DataFrame:
        ids = [(t, p) for t in TEAMS for p in players(t)]
        return pd.DataFrame({"hltv_team_id": [t for t, _ in ids], "hltv_player_id": [p for _, p in ids],
                             "start_date": pd.Timestamp("2026-01-01"),
                             "end_date": pd.Series([pd.NaT] * len(ids), dtype="datetime64[ns]")})


@dataclass
class HistorySource:
    """``jobs.DataSource`` over a ``SyntheticHistory``.

    ``data_until``: no match after this day reaches the sources (stale data). ``drop_share``: that share of the
    matches is missing from every cut (a lost load). ``extra_fixtures``: more fixture rows of every as-of day.
    """

    history: SyntheticHistory
    data_until: date | None = None
    drop_share: float = 0.0
    extra_fixtures: pd.DataFrame | None = None

    def _matches(self) -> pd.DataFrame:
        m = self.history.matches
        if self.data_until is not None:
            m = m[m.day <= pd.Timestamp(self.data_until)]
        if self.drop_share:
            m = m[(m.match_key % int(round(1 / self.drop_share))) != 0]
        return m.reset_index(drop=True)

    def frames(self, cut: date) -> SourceFrames:
        h = self.history
        m = self._matches()
        m = m[m.start_time < pd.Timestamp(cut)].reset_index(drop=True)
        keys = set(m.match_key)
        return SourceFrames(
            cut=cut, rank_snapshot="strictly_before", matches=m,
            vetoes=h.vetoes[h.vetoes.match_key.isin(keys)].reset_index(drop=True),
            rankings=h.rankings[h.rankings.snapshot_date < pd.Timestamp(cut)].reset_index(drop=True),
            player_maps=h.player_maps[h.player_maps.match_key.isin(keys)].reset_index(drop=True),
            identities=h.identities(), rosters=h.rosters(),
            map_outcomes=h.map_outcomes[h.map_outcomes.hltv_match_id.isin(m.hltv_match_id)].reset_index(drop=True))

    def fixtures(self, as_of: date) -> pd.DataFrame:
        fixtures = fixtures_from_matches(self.history.matches, first_day=as_of)
        fixtures = fixtures[fixtures.day < pd.Timestamp(as_of + timedelta(days=3))]
        if self.extra_fixtures is not None:
            fixtures = pd.concat([fixtures, self.extra_fixtures.astype(dict(FIXTURE_COLUMNS))], ignore_index=True)
        return fixtures.reset_index(drop=True)

    def team_names(self) -> pd.DataFrame:
        return pd.DataFrame({"hltv_team_id": pd.Series(TEAMS, dtype="int64"),
                             "team_name": [f"Team {t}" for t in TEAMS]})


def unknown_team_fixtures(as_of: date, count: int) -> pd.DataFrame:
    """Scheduled fixtures on ``as_of`` whose teams are not known yet (TBD)."""
    start = pd.Timestamp(as_of) + pd.Timedelta(hours=20)
    return pd.DataFrame({"hltv_match_id": [90_000 + i for i in range(count)], "start_time": [start] * count,
                         "day": [pd.Timestamp(as_of)] * count, "team1_hltv_id": [pd.NA] * count,
                         "team2_hltv_id": [pd.NA] * count, "best_of": [3] * count,
                         "hltv_event_id": [99] * count, "event_name": ["TBD Cup"] * count})


class Strengths:
    """Duel strengths on a weekly grid: each player is his team's strength plus noise; all players seen."""

    def __init__(self, history: SyntheticHistory, unseen_teams: Sequence[int] = ()) -> None:
        rng = np.random.default_rng(history.seed + 1)
        self.dates = _days(date(2026, 1, 4), LAST_DAY)[::7]
        self.values = {steam(p): history.strength[t] * 0.5 + float(rng.normal(0, 0.2))
                       for t in TEAMS for p in players(t) if t not in unseen_teams}

    def strengths(self, steam_ids, day):
        i = bisect_right(self.dates, day)
        if i == 0:
            return None
        rows = tuple(PlayerStrength(s, self.values[s], 0.1, 100, False, True) if s in self.values
                     else PlayerStrength(s, -0.5, None, None, None, False) for s in steam_ids)
        return StrengthsAsOf(self.dates[i - 1], -0.5, rows)


class StrengthProvider:
    def __init__(self, strengths: Strengths) -> None:
        self.source = strengths

    def for_day(self, day: date) -> Strengths:
        return self.source

    def table(self, day: date) -> pd.DataFrame:
        return pd.DataFrame([(d, s, v) for d in self.source.dates if d <= day for s, v in self.source.values.items()],
                            columns=["as_of", "steam_id", "strength"])


class MemoryObjectClient:
    """One bucket in a dict: write-once ``create`` checked against the sha256 the store sends."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def create(self, key: str, body: bytes | BinaryIO, *, sha256: str) -> bool:
        data = body if isinstance(body, bytes) else body.read()
        assert hashlib.sha256(data).hexdigest() == sha256
        if key in self.objects:
            return False
        self.objects[key] = data
        return True

    def size(self, key: str) -> int | None:
        return len(self.objects[key]) if key in self.objects else None

    def read(self, key: str, maximum_bytes: int) -> bytes | None:
        return self.objects.get(key)

    def stream(self, key: str, write: Callable[[bytes], object]) -> bool:
        if key not in self.objects:
            return False
        write(self.objects[key])
        return True

    def keys(self, prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))

    def delete(self, keys: Sequence[str]) -> dict[str, str]:
        for key in keys:
            self.objects.pop(key, None)
        return {}


class RecordingPublisher:
    """Keeps every publication it is given; ``fail`` makes it raise like a refused publication."""

    def __init__(self) -> None:
        self.published: list[PublicationContent] = []
        self.fail = False

    def __call__(self, content: PublicationContent) -> PublicationResult:
        if self.fail:
            raise RuntimeError("publication refused")
        self.published.append(content)
        counts = {"team_rating_history": content.team_rating_history.num_rows,
                  "match_winner_predictions": content.match_winner_predictions.num_rows}
        return PublicationResult(schema="hltv_ml", row_counts=counts, published_at=NOW)


def config_document(**sections: dict[str, Any]) -> dict[str, Any]:
    """The example configuration with the synthetic history's dates and paths inside the test directory; each
    keyword replaces members of one section."""
    document = yaml.safe_load(EXAMPLE_CONFIG.read_text(encoding="utf-8"))
    document["model"]["train_start"] = date(2026, 1, 14)
    document["store"]["registry_directory"] = "registry"
    document["parity"].update(
        extract_directory="frozen", map_outcomes="frozen/maps.parquet", strength_directory="frozen",
        reference_directory="reference", cut=date(2026, 4, 1),
        windows={"validation": {"start": date(2026, 3, 1), "end": date(2026, 3, 15)},
                 "test": {"start": date(2026, 3, 16), "end": date(2026, 3, 31)}})
    for name, changes in sections.items():
        document[name].update(changes)
    return document


def write_config(directory: Path, **sections: dict[str, Any]) -> Path:
    path = directory / "match_winner.yaml"
    path.write_text(yaml.safe_dump(config_document(**sections), sort_keys=False), encoding="utf-8")
    return path


def make_config(directory: Path, **sections: dict[str, Any]) -> MatchWinnerConfig:
    return load_config(write_config(directory, **sections))


@dataclass
class World:
    """A job context over fakes, with handles on the fakes."""

    ctx: JobContext
    client: MemoryObjectClient
    publisher: RecordingPublisher
    source: HistorySource
    out: io.StringIO
    rill_calls: list[int]


def make_world(directory: Path, history: SyntheticHistory, *, config: MatchWinnerConfig | None = None,
               client: MemoryObjectClient | None = None, source: HistorySource | None = None,
               strengths: Strengths | None = None, rill_warning: str | None = None) -> World:
    config = config or make_config(directory)
    client = client or MemoryObjectClient()
    source = source or HistorySource(history)
    publisher = RecordingPublisher()
    out = io.StringIO()
    rill_calls: list[int] = []
    provider = StrengthProvider(strengths or Strengths(history))

    def refresh() -> str | None:
        rill_calls.append(1)
        return rill_warning

    (directory / "registry").mkdir(parents=True, exist_ok=True)
    ctx = JobContext(config=config, data=source, strengths=provider, store=ArtifactStore(client),
                     registry_directory=directory / "registry", publish=publisher, refresh_rill=refresh,
                     now=lambda: NOW, git_commit=GIT_COMMIT, out=out,
                     frozen_slice=lambda: (HistorySource(history), provider), workdir=directory / "work")
    return World(ctx, client, publisher, source, out, rill_calls)
