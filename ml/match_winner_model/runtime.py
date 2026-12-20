"""Production services of the jobs, built from the configuration and the environment.

| Service | From |
|---|---|
| Postgres sources (read-only) and publication | ``database`` of the config; user and password ``PLATFORM_PG_USER``/``PLATFORM_PG_PASSWORD`` (the duel rating's pair); TLS rule of ``cs_platform_common.platform_pg`` (loopback: no TLS, else ``require``) |
| Gold V2 map outcomes | ``lake.gold_prefix``; endpoint, bucket and keys from ``OVH_S3_*`` (``lake_access``) |
| Duel strengths | a ``player_duel_rating`` run of the pinned configuration (hash checked), its last as-of date on the weekly grid of the day (``prematch_features.duel_strengths``) |
| Artifact store | ``store.endpoint``/``store.bucket``; keys ``ML_ARTIFACTS_ACCESS_KEY_ID``/``ML_ARTIFACTS_SECRET_ACCESS_KEY`` |
| Frozen research slice (``parity``) | ``parity`` paths: the research extract, its demo maps and its strength history |
| Rill refresh | ``POST rill.refresh_url`` with ``RILL_REFRESH_BODY``; any failure is returned as a warning |
| Code commit | ``git rev-parse HEAD`` of the code; code that is not a git checkout: ``commit`` of the ``release.json`` of its release tree |

A missing variable fails before anything is read (``RuntimeSetupError``, exit 1). No value has a default.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from cs_platform_common.artifact_store import ArtifactStore, StoreSettings, StoreSettingsError, open_object_client
from cs_platform_common.lake_access import LakeSettings, LakeSettingsError
from cs_platform_common.platform_pg import LOOPBACK_HOSTS
from cs_platform_common.redaction import EnvironmentView, RedactedOptions

from prematch_features.duel_strengths import config_as_of, load_pinned_config, run_duel_strengths
from prematch_features.sources import (SourceFrames, postgres_fetch, read_database_frames, read_extract_directory,
                                       read_map_outcomes, read_played_fixtures, read_team_names,
                                       read_upcoming_fixtures)

from .config import MatchWinnerConfig
from .jobs import DataSource, JobContext, StrengthProvider
from .publication import PublicationContent, PublicationResult, postgres_connector, publish

DATABASE_USER_VARIABLE = "PLATFORM_PG_USER"
DATABASE_PASSWORD_VARIABLE = "PLATFORM_PG_PASSWORD"
SSLMODE_LOOPBACK, SSLMODE_REMOTE = "disable", "require"
RILL_REFRESH_BODY = {"all": True}  # Rill runtime trigger request: refresh every model
RILL_TIMEOUT_SECONDS = 300  # Rill reloads every model from Postgres on a refresh: about 2.5 minutes
GIT_TIMEOUT_SECONDS = 30
# Written by ``platform_release`` at the root of a delivered release tree.
RELEASE_MANIFEST = "release.json"
_COMMIT = re.compile(r"[0-9a-f]{40}")
STRENGTH_COLUMNS = ["as_of", "steam_id", "strength"]


class RuntimeSetupError(RuntimeError):
    """A production service cannot be set up (missing variable, git checkout); exit 1."""


def process_environment() -> Mapping[str, str]:
    """The one place that names the process environment (tests pass mappings)."""
    return EnvironmentView(os.environ)


@dataclass(frozen=True)
class DatabaseSettings:
    """libpq options of the platform database; ``repr`` masks the password."""

    options: RedactedOptions

    def libpq_options(self) -> RedactedOptions:
        return self.options


def database_settings(config: MatchWinnerConfig, environ: Mapping[str, str]) -> DatabaseSettings:
    missing = [name for name in (DATABASE_USER_VARIABLE, DATABASE_PASSWORD_VARIABLE) if not environ.get(name)]
    if missing:
        raise RuntimeSetupError(f"Missing required database environment variable(s): {', '.join(missing)}")
    host = config.database.host
    options = {"host": host, "port": config.database.port, "dbname": config.database.name,
               "user": environ[DATABASE_USER_VARIABLE], "password": environ[DATABASE_PASSWORD_VARIABLE],
               "sslmode": SSLMODE_LOOPBACK if host.lower() in LOOPBACK_HOSTS else SSLMODE_REMOTE}
    return DatabaseSettings(RedactedOptions(options, secret_keys=("password",)))


@dataclass(frozen=True)
class _GoldLocation:
    """The part of a round-projection configuration ``lake_sources`` reads."""

    @dataclass(frozen=True)
    class _Data:
        gold_prefix: str

    data: _Data


class DatabaseSource:
    """``DataSource`` over the platform Postgres and Gold V2 ``fact_map_outcome``."""

    def __init__(self, config: MatchWinnerConfig, database: DatabaseSettings, lake: LakeSettings) -> None:
        from map_round_projection.halftime_dataset import lake_sources

        self._fetch = postgres_fetch(database.libpq_options())
        self._open_gold = lake_sources(_GoldLocation(_GoldLocation._Data(config.gold_prefix)), lake).open_gold
        self._rank_snapshot = config.features.rank_snapshot

    def frames(self, cut: date) -> SourceFrames:
        frames = read_database_frames(self._fetch, cut=cut, rank_snapshot=self._rank_snapshot)
        return SourceFrames(cut=cut, rank_snapshot=self._rank_snapshot, **frames,
                            map_outcomes=read_map_outcomes(self._open_gold, cut=cut))

    def fixtures(self, as_of: date) -> pd.DataFrame:
        played = read_played_fixtures(self._fetch, first_day=as_of)
        upcoming = read_upcoming_fixtures(self._fetch, start_from=as_of, scraped_before=as_of + timedelta(days=1))
        both = pd.concat([played, upcoming], ignore_index=True).drop_duplicates("hltv_match_id", keep="first")
        return both.sort_values(["start_time", "hltv_match_id"], kind="stable", ignore_index=True)

    def team_names(self) -> pd.DataFrame:
        return read_team_names(self._fetch)


class FrozenExtract:
    """``DataSource`` of the frozen research slice (``parity``); it has no fixtures and no team names."""

    def __init__(self, config: MatchWinnerConfig) -> None:
        self._config = config

    def frames(self, cut: date) -> SourceFrames:
        parity = self._config.parity
        return read_extract_directory(self._config.path(parity.extract_directory),
                                      self._config.path(parity.map_outcomes), cut=cut,
                                      rank_snapshot=parity.rank_snapshot)

    def fixtures(self, as_of: date) -> pd.DataFrame:
        raise NotImplementedError("the frozen slice has no fixtures")

    def team_names(self) -> pd.DataFrame:
        return pd.DataFrame({"hltv_team_id": pd.Series([], dtype="int64"), "team_name": pd.Series([], dtype=object)})


def _strength_table(directory: Path) -> pd.DataFrame:
    from player_duel_rating.strength_history import HISTORY_FILE

    return pd.read_parquet(directory / HISTORY_FILE, columns=STRENGTH_COLUMNS)


class FrozenStrengths:
    def __init__(self, directory: Path, config_hash: str) -> None:
        from player_duel_rating.strength_history import StrengthHistory

        self._directory = directory
        self._history = StrengthHistory.open(directory, config_hash)

    def for_day(self, day: date):
        return self._history

    def table(self, day: date) -> pd.DataFrame:
        return _strength_table(self._directory)


class DuelRuns:
    """``StrengthProvider``: one ``player_duel_rating`` run per weekly grid date (``run_duel_strengths``; the
    pipeline caches a run by its configuration hash on disk)."""

    def __init__(self, config: MatchWinnerConfig, environ: Mapping[str, str], lake: LakeSettings) -> None:
        from player_duel_rating.duel_extraction import database_credentials_from_environment

        self._pinned = load_pinned_config(config.path(config.duel_rating.config), config.duel_rating.config_hash)
        self._credentials = database_credentials_from_environment(environ)
        self._lake = lake
        self._runs: dict[str, tuple[Any, Path]] = {}

    def _run(self, day: date) -> tuple[Any, Path]:
        from player_duel_rating.duel_extraction import lake_sources
        from player_duel_rating.pipeline import run

        config = config_as_of(self._pinned, day)
        if config.config_hash not in self._runs:
            directories = []

            def runner(variant, sources):
                result = run(variant, sources)
                directories.append(Path(result.output_directory))
                return result

            history = run_duel_strengths(config, lake_sources(config, self._lake, self._credentials), runner=runner)
            self._runs[config.config_hash] = (history, directories[0])
        return self._runs[config.config_hash]

    def for_day(self, day: date):
        return self._run(day)[0]

    def table(self, day: date) -> pd.DataFrame:
        return _strength_table(self._run(day)[1])


def refresh_rill(url: str) -> str | None:
    request = urllib.request.Request(url, data=json.dumps(RILL_REFRESH_BODY).encode(), method="POST",
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=RILL_TIMEOUT_SECONDS) as response:
            if response.status >= 300:
                return f"HTTP {response.status}"
    except urllib.error.HTTPError as exc:
        return f"HTTP {exc.code} from {url}"
    except (urllib.error.URLError, OSError) as exc:
        return f"{type(exc).__name__}: {getattr(exc, 'reason', exc)}"
    return None


def git_commit(directory: Path) -> str:
    """The commit of the code in ``directory``, the directory of a package of ``ml``.

    A git checkout answers itself. A delivered release tree holds no ``.git``: there it is the ``commit`` of the
    ``release.json`` at the root of the tree (``<release>/ml/<package>``).
    """
    try:
        done = subprocess.run(["git", "rev-parse", "HEAD"], cwd=directory, capture_output=True, text=True,
                              timeout=GIT_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeSetupError(f"cannot read the git commit of {directory}: {exc}") from exc
    except OSError:  # no git command: a release tree can run without one
        done = None
    if done is not None and done.returncode == 0 and _COMMIT.fullmatch(done.stdout.strip()):
        return done.stdout.strip()
    return _release_commit(directory)


def _release_commit(directory: Path) -> str:
    manifest = directory.parents[1] / RELEASE_MANIFEST
    try:
        commit = json.loads(manifest.read_text(encoding="utf-8"))["commit"]
    except FileNotFoundError:
        raise RuntimeSetupError(f"cannot tell the commit of {directory}: git rev-parse HEAD failed and there is "
                                f"no {manifest}") from None
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise RuntimeSetupError(f"cannot read the commit from {manifest}: {exc!r}") from exc
    if not isinstance(commit, str) or not _COMMIT.fullmatch(commit):
        raise RuntimeSetupError(f"'commit' of {manifest} is not a full commit")
    return commit


class _Unavailable:
    """Stands for the data services of a command that reads no data (``promote``, ``gc``)."""

    def __init__(self, command: str) -> None:
        self._command = command

    def __call__(self, *_: Any) -> Any:
        raise RuntimeSetupError(f"{self._command} does not read data or publish")

    def __getattr__(self, name: str) -> Any:
        return self


NEEDS_DATA = frozenset({"daily", "backfill", "fit-monthly", "parity"})


def production_context(config: MatchWinnerConfig, command: str,
                       environ: Mapping[str, str] | None = None) -> JobContext:
    """The services ``command`` needs; every credential is checked before anything is read."""
    environ = process_environment() if environ is None else environ
    try:
        store = ArtifactStore(open_object_client(StoreSettings.from_environment(
            endpoint_url=config.store.endpoint, bucket=config.store.bucket, environ=environ)))
    except StoreSettingsError as exc:
        raise RuntimeSetupError(str(exc)) from exc
    data: DataSource | None = None
    strengths: StrengthProvider | None = None
    publisher = None
    if command in NEEDS_DATA:
        database = database_settings(config, environ)
        try:
            lake = LakeSettings.from_environment(environ)
        except LakeSettingsError as exc:
            raise RuntimeSetupError(str(exc)) from exc
        data = DatabaseSource(config, database, lake)
        strengths = DuelRuns(config, environ, lake)
        connect = postgres_connector(database)

        def publisher(content: PublicationContent) -> PublicationResult:
            return publish(content, config.database.publication_schema, connect)

    def frozen() -> tuple[DataSource, StrengthProvider]:
        parity = config.parity
        return FrozenExtract(config), FrozenStrengths(config.path(parity.strength_directory),
                                                      parity.strength_config_hash)

    unavailable = _Unavailable(command)
    return JobContext(config=config, data=data or unavailable, strengths=strengths or unavailable,
                      store=store, registry_directory=config.path(config.store.registry_directory),
                      publish=publisher or unavailable, refresh_rill=lambda: refresh_rill(config.rill_refresh_url),
                      now=lambda: datetime.now(timezone.utc), git_commit=git_commit(Path(__file__).resolve().parent),
                      out=sys.stdout, frozen_slice=frozen)
