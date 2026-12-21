"""Thin facade over the identity-resolution repository collaborators.

``PostgresIdentityRepository`` composes focused collaborators -- a schema
manager, a context loader, a run tracker, a result writer, an observation
replayer and the do-not-map list -- all sharing a single connection manager, and
delegates each public method to them. The multi-step ``run_and_persist`` /
``run_and_persist_many`` / ``resolve_many`` orchestration lives here because it
composes several collaborators.
"""

from __future__ import annotations

from dataclasses import replace
from functools import partial
from time import perf_counter
from typing import Any, Mapping, Sequence

from ..models import (
    DoNotMapEntry,
    IdentityResolutionResult,
    ManualPlayerOverride,
    ManualTeamOverride,
    MatchIdentityContext,
    ObservedPlayer,
    ObservedTeam,
    PlayerResolution,
    TeamResolution,
)
from ..resolver import IdentityResolver
from ._common import (
    REVIEW_STATUSES,
    ConnectionFactory,
    ConnectionProtocol,
    CursorProtocol,
    _ConnectionManager,
    _close_if_needed,
    _cursor,
    _rollback,
)
from ._sql import (
    IDENTITY_WRITE_LOCK_SQL,
    MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL,
    schema_sql,
)
from .context import ContextLoader, _rows_to_dicts
from .do_not_map import DoNotMapList
from .observation_replay import (
    BackupWriter,
    ObservationReplayer,
    PlayerDictionaryRepair,
)
from .results import ResultWriter, _should_promote_player, _should_promote_team
from .runs import RunTracker
from .schema import SchemaManager


class PostgresIdentityRepository:
    """DB-API repository for identity-resolution schema and persistence."""

    def __init__(self, connection: ConnectionProtocol | ConnectionFactory):
        self._connection_or_factory = connection
        self._connections = _ConnectionManager(connection)
        self._schema = SchemaManager(self._connections)
        self._context_loader = ContextLoader(self._connections)
        self._run_tracker = RunTracker(self._connections)
        self._result_writer = ResultWriter(self._connections)
        self._do_not_map = DoNotMapList(self._connections)
        self._observation_replayer = ObservationReplayer(
            self._connections, self._result_writer
        )

    @staticmethod
    def schema_sql() -> tuple[str, ...]:
        return schema_sql()

    def ensure_schema(self) -> None:
        return self._schema.ensure_schema()

    def load_match_context(
        self,
        match_id: int | str,
        map_partition: int | str | None = None,
        map_name: str | None = None,
    ) -> MatchIdentityContext:
        return self._context_loader.load_match_context(
            match_id, map_partition, map_name
        )

    def load_match_contexts(
        self,
        match_map_keys: Sequence[tuple[int | str, int | str | None]],
        map_names: Mapping[tuple[int | str, int | str | None], str | None] | None = None,
    ) -> dict[tuple[int | str, int | str | None], MatchIdentityContext]:
        return self._context_loader.load_match_contexts(match_map_keys, map_names)

    def load_manual_overrides(
        self,
        context: MatchIdentityContext,
        observed_players: Sequence[ObservedPlayer],
        observed_teams: Sequence[ObservedTeam],
    ) -> tuple[dict[str, ManualPlayerOverride], dict[str, ManualTeamOverride]]:
        return self._context_loader.load_manual_overrides(
            context,
            observed_players,
            observed_teams,
        )

    def load_manual_overrides_many(
        self,
        requests: Mapping[
            tuple[int | str, int | str | None],
            tuple[MatchIdentityContext, Sequence[ObservedPlayer], Sequence[ObservedTeam]],
        ],
    ) -> dict[
        tuple[int | str, int | str | None],
        tuple[dict[str, ManualPlayerOverride], dict[str, ManualTeamOverride]],
    ]:
        return self._context_loader.load_manual_overrides_many(requests)

    def load_do_not_map_entries(
        self, steam_ids: Sequence[str]
    ) -> dict[str, DoNotMapEntry]:
        """Return the active do-not-map entries of ``steam_ids``, by Steam id."""

        return self._do_not_map.load_active(steam_ids)

    def add_do_not_map_entry(self, entry: DoNotMapEntry) -> None:
        """Declare a Steam id not to be mapped; replaces its earlier entry.

        An entry without an HLTV person keeps the stored one.
        """

        return self._do_not_map.add(entry)

    def deactivate_do_not_map_entry(self, steam_id_64: str) -> bool:
        """Switch off a do-not-map entry; False when there is no active one."""

        return self._do_not_map.deactivate(steam_id_64)

    def find_misdirected_global_team_overrides(self) -> list[dict[str, Any]]:
        """Return active GLOBAL team overrides whose alias matches the official
        ``team_name`` of a DIFFERENT ``hltv_metadata_bronze.dim_teams`` team
        (the Team Nova fe mis-mapping class). DQ contract: must be empty
        after rebrand-allowlist exclusions (a renamed team legitimately keeps
        its old name as an alias, e.g. 'futacademy' -> 13675 ex-FUT Academy;
        see gold/tests/gold/dq_team_canonical_name_per_id.sql:39).

        ``team_aliases`` collisions are deliberately NOT flagged by this DQ:
        rename history makes them legitimate, and the resolver's out-of-context
        global-override guard covers the resolve-time risk instead.

        The overrides reported here are exactly the ones the resolver's
        out-of-context global-override guard now ignores at resolve time;
        they should be corrected in the identity data instead of in consumers.
        """

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                cur.execute(MISDIRECTED_GLOBAL_TEAM_OVERRIDES_SQL)
                rows = _rows_to_dicts(cur, cur.fetchall())
        finally:
            _close_if_needed(conn, should_close)
        return rows

    def start_run(
        self,
        match_id: int,
        map_partition: int | None,
        source_layer: str,
        resolver_version: str,
    ) -> int:
        return self._run_tracker.start_run(
            match_id,
            map_partition,
            source_layer,
            resolver_version,
        )

    def finish_run(
        self,
        resolution_run_id: int,
        result: IdentityResolutionResult,
        status: str = "completed",
    ) -> None:
        return self._run_tracker.finish_run(resolution_run_id, result, status)

    def write_resolution_result(
        self,
        resolution_run_id: int,
        result: IdentityResolutionResult,
        source: str,
    ) -> None:
        return self._result_writer.write_resolution_result(
            resolution_run_id,
            result,
            source,
        )

    def repair_player_dictionary(
        self,
        *,
        apply: bool = False,
        write_backup: BackupWriter | None = None,
    ) -> PlayerDictionaryRepair:
        """Replay evidence into ``player_steam_identities`` rows that lag it.

        Report-only (rolled back) unless ``apply``; ``apply`` needs ``write_backup``,
        which receives the affected rows before the first change. See
        ``observation_replay``.
        """

        return self._observation_replayer.repair_player_dictionary(
            apply=apply, write_backup=write_backup
        )

    def write_run_log(
        self,
        *,
        resolution_run_id: int | None = None,
        match_id: int | str | None = None,
        map_partition: int | str | None = None,
        source_layer: str | None = None,
        resolver_version: str | None = None,
        stage: str,
        level: str = "info",
        event_type: str,
        message: str,
        payload: Mapping[str, Any] | None = None,
    ) -> None:
        """Persist one structured operational identity-resolution log."""

        return self._run_tracker.write_run_log(
            resolution_run_id=resolution_run_id,
            match_id=match_id,
            map_partition=map_partition,
            source_layer=source_layer,
            resolver_version=resolver_version,
            stage=stage,
            level=level,
            event_type=event_type,
            message=message,
            payload=payload,
        )

    def run_and_persist(
        self,
        context: MatchIdentityContext,
        observed_players: Sequence[ObservedPlayer],
        observed_teams: Sequence[ObservedTeam],
        source_layer: str,
        resolver_version: str,
    ) -> IdentityResolutionResult:
        resolution_run_id: int | None = None
        try:
            started_at = perf_counter()
            player_overrides, team_overrides = self.load_manual_overrides(
                context,
                observed_players,
                observed_teams,
            )
            overrides_loaded_seconds = perf_counter() - started_at
            resolved_context = replace(
                context,
                player_overrides=player_overrides,
                team_overrides=team_overrides,
            )
            resolve_started_at = perf_counter()
            result = IdentityResolver().resolve(
                resolved_context,
                observed_players,
                observed_teams,
            )
            resolve_seconds = perf_counter() - resolve_started_at
            resolution_run_id = self.start_run(
                int(context.match_id),
                int(context.map_partition) if context.map_partition is not None else None,
                source_layer,
                resolver_version,
            )
            log = partial(
                self.write_run_log,
                resolution_run_id=resolution_run_id,
                match_id=context.match_id,
                map_partition=context.map_partition,
                source_layer=source_layer,
                resolver_version=resolver_version,
            )
            log(
                stage="context",
                event_type="context_loaded",
                message="Identity context loaded",
                payload=_context_log_payload(context, observed_players, observed_teams),
            )
            log(
                stage="overrides",
                event_type="overrides_loaded",
                message="Manual overrides loaded",
                payload={
                    **_override_log_payload(player_overrides, team_overrides),
                    "duration_seconds": round(overrides_loaded_seconds, 6),
                },
            )
            log(
                stage="resolve",
                event_type="resolution_completed",
                message="Identity resolution completed",
                payload={
                    **_resolution_log_payload(result),
                    "duration_seconds": round(resolve_seconds, 6),
                },
            )
            persist_started_at = perf_counter()
            self.write_resolution_result(resolution_run_id, result, source_layer)
            log(
                stage="persist",
                event_type="evidence_persisted",
                message="Identity evidence and dictionary promotions persisted",
                payload={
                    **_persistence_log_payload(result),
                    "duration_seconds": round(perf_counter() - persist_started_at, 6),
                },
            )
            self.finish_run(resolution_run_id, result)
            log(
                stage="run",
                event_type="run_completed",
                message="Identity resolution run completed",
                payload={"status": "completed"},
            )
            return result
        except Exception as exc:
            self._write_failure_log_best_effort(
                exc,
                resolution_run_id=resolution_run_id,
                match_id=context.match_id,
                map_partition=context.map_partition,
                source_layer=source_layer,
                resolver_version=resolver_version,
                stage="run",
            )
            raise

    def run_and_persist_many(
        self,
        requests: Mapping[
            tuple[int | str, int | str | None],
            tuple[MatchIdentityContext, Sequence[ObservedPlayer], Sequence[ObservedTeam]],
        ],
        source_layer: str,
        resolver_version: str,
    ) -> dict[tuple[int | str, int | str | None], IdentityResolutionResult]:
        """Resolve and persist many maps using batched override loading and one transaction."""

        if not requests:
            return {}

        overrides_started_at = perf_counter()
        overrides_by_key = self.load_manual_overrides_many(requests)
        overrides_loaded_seconds = perf_counter() - overrides_started_at
        results: dict[tuple[int | str, int | str | None], IdentityResolutionResult] = {}
        resolve_seconds_by_key: dict[tuple[int | str, int | str | None], float] = {}
        for key, request in requests.items():
            resolve_started_at = perf_counter()
            results[key] = _resolve_with_overrides(
                request, overrides_by_key.get(key, ({}, {}))
            )
            resolve_seconds_by_key[key] = perf_counter() - resolve_started_at

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                cur.execute(IDENTITY_WRITE_LOCK_SQL)
                for key, result in results.items():
                    context, observed_players, observed_teams = requests[key]
                    player_overrides, team_overrides = overrides_by_key.get(key, ({}, {}))
                    resolution_run_id = self._start_run_cur(
                        cur,
                        int(context.match_id),
                        (
                            int(context.map_partition)
                            if context.map_partition is not None
                            else None
                        ),
                        source_layer,
                        resolver_version,
                    )
                    self._write_run_log_cur(
                        cur,
                        resolution_run_id=resolution_run_id,
                        match_id=context.match_id,
                        map_partition=context.map_partition,
                        source_layer=source_layer,
                        resolver_version=resolver_version,
                        stage="context",
                        event_type="context_loaded",
                        message="Identity context loaded",
                        payload=_context_log_payload(
                            context,
                            observed_players,
                            observed_teams,
                        ),
                    )
                    self._write_run_log_cur(
                        cur,
                        resolution_run_id=resolution_run_id,
                        match_id=context.match_id,
                        map_partition=context.map_partition,
                        source_layer=source_layer,
                        resolver_version=resolver_version,
                        stage="overrides",
                        event_type="overrides_loaded",
                        message="Manual overrides loaded",
                        payload={
                            **_override_log_payload(player_overrides, team_overrides),
                            "batch_duration_seconds": round(overrides_loaded_seconds, 6),
                        },
                    )
                    self._write_run_log_cur(
                        cur,
                        resolution_run_id=resolution_run_id,
                        match_id=context.match_id,
                        map_partition=context.map_partition,
                        source_layer=source_layer,
                        resolver_version=resolver_version,
                        stage="resolve",
                        event_type="resolution_completed",
                        message="Identity resolution completed",
                        payload={
                            **_resolution_log_payload(result),
                            "duration_seconds": round(
                                resolve_seconds_by_key.get(key, 0.0),
                                6,
                            ),
                        },
                    )
                    persist_started_at = perf_counter()
                    self._write_resolution_result_cur(
                        cur,
                        resolution_run_id,
                        result,
                        source_layer,
                    )
                    self._write_run_log_cur(
                        cur,
                        resolution_run_id=resolution_run_id,
                        match_id=context.match_id,
                        map_partition=context.map_partition,
                        source_layer=source_layer,
                        resolver_version=resolver_version,
                        stage="persist",
                        event_type="evidence_persisted",
                        message="Identity evidence and dictionary promotions persisted",
                        payload={
                            **_persistence_log_payload(result),
                            "duration_seconds": round(
                                perf_counter() - persist_started_at,
                                6,
                            ),
                        },
                    )
                    self._finish_run_cur(cur, resolution_run_id, result)
                    self._write_run_log_cur(
                        cur,
                        resolution_run_id=resolution_run_id,
                        match_id=context.match_id,
                        map_partition=context.map_partition,
                        source_layer=source_layer,
                        resolver_version=resolver_version,
                        stage="run",
                        event_type="run_completed",
                        message="Identity resolution run completed",
                        payload={"status": "completed"},
                    )
            conn.commit()
            return results
        except Exception as exc:
            _rollback(conn)
            self._write_failure_log_best_effort(
                exc,
                source_layer=source_layer,
                resolver_version=resolver_version,
                stage="run",
            )
            raise
        finally:
            _close_if_needed(conn, should_close)

    def resolve_many(
        self,
        requests: Mapping[
            tuple[int | str, int | str | None],
            tuple[MatchIdentityContext, Sequence[ObservedPlayer], Sequence[ObservedTeam]],
        ],
    ) -> dict[tuple[int | str, int | str | None], IdentityResolutionResult]:
        """Resolve many maps as ``run_and_persist_many`` does, writing nothing.

        No run, log, evidence or dictionary row is stored.
        """

        overrides_by_key = self.load_manual_overrides_many(requests)
        return {
            key: _resolve_with_overrides(request, overrides_by_key.get(key, ({}, {})))
            for key, request in requests.items()
        }

    def _connect(self) -> tuple[ConnectionProtocol, bool]:
        return self._connections.connect()

    def _write_failure_log_best_effort(
        self,
        exc: Exception,
        *,
        resolution_run_id: int | None = None,
        match_id: int | str | None = None,
        map_partition: int | str | None = None,
        source_layer: str | None = None,
        resolver_version: str | None = None,
        stage: str,
    ) -> None:
        try:
            self.write_run_log(
                resolution_run_id=resolution_run_id,
                match_id=match_id,
                map_partition=map_partition,
                source_layer=source_layer,
                resolver_version=resolver_version,
                stage=stage,
                level="error",
                event_type="identity_resolution_failed",
                message="Identity resolution failed",
                payload=_failure_log_payload(exc, stage=stage),
            )
        except Exception:
            # Logging must never mask the original pipeline failure.
            pass

    def _write_run_log_cur(
        self,
        cur: CursorProtocol,
        *,
        resolution_run_id: int | None = None,
        match_id: int | str | None = None,
        map_partition: int | str | None = None,
        source_layer: str | None = None,
        resolver_version: str | None = None,
        stage: str,
        level: str = "info",
        event_type: str,
        message: str,
        payload: Mapping[str, Any] | None = None,
    ) -> None:
        return self._run_tracker._write_run_log_cur(
            cur,
            resolution_run_id=resolution_run_id,
            match_id=match_id,
            map_partition=map_partition,
            source_layer=source_layer,
            resolver_version=resolver_version,
            stage=stage,
            level=level,
            event_type=event_type,
            message=message,
            payload=payload,
        )

    def _start_run_cur(
        self,
        cur: CursorProtocol,
        match_id: int,
        map_partition: int | None,
        source_layer: str,
        resolver_version: str,
    ) -> int:
        return self._run_tracker._start_run_cur(
            cur,
            match_id,
            map_partition,
            source_layer,
            resolver_version,
        )

    def _finish_run_cur(
        self,
        cur: CursorProtocol,
        resolution_run_id: int,
        result: IdentityResolutionResult,
        status: str = "completed",
    ) -> None:
        return self._run_tracker._finish_run_cur(
            cur,
            resolution_run_id,
            result,
            status,
        )

    def _write_resolution_result_cur(
        self,
        cur: CursorProtocol,
        resolution_run_id: int,
        result: IdentityResolutionResult,
        source: str,
    ) -> None:
        return self._result_writer._write_resolution_result_cur(
            cur,
            resolution_run_id,
            result,
            source,
        )


def _resolve_with_overrides(
    request: tuple[
        MatchIdentityContext, Sequence[ObservedPlayer], Sequence[ObservedTeam]
    ],
    overrides: tuple[
        Mapping[str, ManualPlayerOverride], Mapping[str, ManualTeamOverride]
    ],
) -> IdentityResolutionResult:
    context, observed_players, observed_teams = request
    player_overrides, team_overrides = overrides
    return IdentityResolver().resolve(
        replace(
            context,
            player_overrides=player_overrides,
            team_overrides=team_overrides,
        ),
        observed_players,
        observed_teams,
    )


def _context_log_payload(
    context: MatchIdentityContext,
    observed_players: Sequence[ObservedPlayer],
    observed_teams: Sequence[ObservedTeam],
) -> dict[str, Any]:
    return {
        "match_id": context.match_id,
        "map_partition": context.map_partition,
        "match_key": context.match_key,
        "roster_source": context.roster_source,
        "roster_evidence": dict(context.roster_evidence or {}),
        "expected_players": len(context.expected_players),
        "expected_teams": len(context.expected_teams),
        "known_steam_mappings": len(context.known_steam_mappings),
        "observed_players": len(observed_players),
        "observed_teams": len(observed_teams),
        "observed_players_with_clan_context": sum(
            1 for player in observed_players if player.clan_names
        ),
    }


def _override_log_payload(
    player_overrides: Mapping[str, ManualPlayerOverride],
    team_overrides: Mapping[str, ManualTeamOverride],
) -> dict[str, Any]:
    return {
        "player_overrides": len(player_overrides),
        "team_overrides": len(team_overrides),
        "player_override_scopes": _override_scope_distribution(
            player_overrides.values()
        ),
        "team_override_scopes": _override_scope_distribution(team_overrides.values()),
    }


def _override_scope_distribution(
    overrides: Sequence[ManualPlayerOverride | ManualTeamOverride],
) -> dict[str, int]:
    counts: dict[str, int] = {}
    for override in overrides:
        scope = _override_scope_label(override)
        counts[scope] = counts.get(scope, 0) + 1
    return counts


def _override_scope_label(
    override: ManualPlayerOverride | ManualTeamOverride,
) -> str:
    if override.match_id is None:
        return "global"
    if override.map_partition is None:
        return "match"
    return "match_map"


def _resolution_log_payload(result: IdentityResolutionResult) -> dict[str, Any]:
    return {
        "summary_counts": dict(result.summary_counts),
        "player_statuses": _resolution_counts_by(result.player_resolutions, "status"),
        "team_statuses": _resolution_counts_by(result.team_resolutions, "status"),
        "player_methods": _resolution_counts_by(result.player_resolutions, "method"),
        "team_methods": _resolution_counts_by(result.team_resolutions, "method"),
        "player_score_buckets": _score_buckets(result.player_resolutions),
        "team_score_buckets": _score_buckets(result.team_resolutions),
        "needs_review_reasons": _needs_review_reasons(result),
    }


def _persistence_log_payload(result: IdentityResolutionResult) -> dict[str, Any]:
    player_promotions = sum(
        1 for resolution in result.player_resolutions if _should_promote_player(resolution)
    )
    team_promotions = sum(
        1 for resolution in result.team_resolutions if _should_promote_team(resolution)
    )
    return {
        "player_evidence_rows": len(result.player_resolutions),
        "team_evidence_rows": len(result.team_resolutions),
        "player_dictionary_promotions": player_promotions,
        "team_dictionary_promotions": team_promotions,
    }


def _resolution_counts_by(
    resolutions: Sequence[PlayerResolution | TeamResolution],
    attribute_name: str,
) -> dict[str, int]:
    counts: dict[str, int] = {}
    for resolution in resolutions:
        key = str(getattr(resolution, attribute_name, "") or "unknown")
        counts[key] = counts.get(key, 0) + 1
    return counts


def _score_buckets(
    resolutions: Sequence[PlayerResolution | TeamResolution],
) -> dict[str, int]:
    buckets = {
        "exact_1": 0,
        "high_0_85_to_0_999": 0,
        "medium_0_50_to_0_849": 0,
        "low_below_0_50": 0,
    }
    for resolution in resolutions:
        score = float(resolution.score or 0.0)
        if score >= 1.0:
            buckets["exact_1"] += 1
        elif score >= 0.85:
            buckets["high_0_85_to_0_999"] += 1
        elif score >= 0.50:
            buckets["medium_0_50_to_0_849"] += 1
        else:
            buckets["low_below_0_50"] += 1
    return buckets


def _needs_review_reasons(result: IdentityResolutionResult) -> dict[str, int]:
    reasons: dict[str, int] = {}
    for resolution in (*result.player_resolutions, *result.team_resolutions):
        if resolution.status not in REVIEW_STATUSES:
            continue
        evidence = dict(resolution.evidence or {})
        reason = str(evidence.get("reason") or resolution.method or "unknown")
        reasons[reason] = reasons.get(reason, 0) + 1
    return reasons


def _failure_log_payload(exc: Exception, *, stage: str) -> dict[str, Any]:
    return {
        "stage": stage,
        "exception_type": type(exc).__name__,
        "message": str(exc),
    }
