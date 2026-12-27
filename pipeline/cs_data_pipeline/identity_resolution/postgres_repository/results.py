"""Result-writing collaborator for identity resolution.

Owns the write side of a resolution: persists per-run player/team evidence and
promotes confident mappings into the dictionary tables. A dictionary row holds the
state of the newest observation that wrote it (``observation_order``): an older one,
such as a date rerun, only adds what the row does not know. Exposes a
connection-owning :meth:`write_resolution_result`, a cursor-level
``_write_resolution_result_cur`` the facade batches for ``run_and_persist_many``,
and the cursor-level dictionary upsert :meth:`upsert_player_identity`.
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Any, Sequence

from ..constants import (
    METHOD_COMPLEMENT_INFERRED,
    METHOD_ROSTER_VOTE,
    STATUS_NEEDS_REVIEW,
)
from ..models import (
    CandidateEvidence,
    IdentityResolutionResult,
    PlayerResolution,
    TeamResolution,
)
from ..normalization import normalize_team_alias
from ._common import (
    IDENTITY_SCHEMA,
    PROMOTABLE_STATUSES,
    CursorProtocol,
    _CollaboratorBase,
    _close_if_needed,
    _cursor,
    _json_dumps,
    _rollback,
)
from ._sql import IDENTITY_WRITE_LOCK_SQL
from .observation_order import precedes_stored_sql, replaces_stored_sql


class ResultWriter(_CollaboratorBase):
    """Persist resolution evidence and promote confident identity mappings."""

    def write_resolution_result(
        self,
        resolution_run_id: int,
        result: IdentityResolutionResult,
        source: str,
    ) -> None:
        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                cur.execute(IDENTITY_WRITE_LOCK_SQL)
                self._write_resolution_result_cur(cur, resolution_run_id, result, source)
            conn.commit()
        except Exception:
            _rollback(conn)
            raise
        finally:
            _close_if_needed(conn, should_close)

    def _write_resolution_result_cur(
        self,
        cur: CursorProtocol,
        resolution_run_id: int,
        result: IdentityResolutionResult,
        source: str,
    ) -> None:
        for resolution in result.player_resolutions:
            self._write_player_evidence(cur, resolution_run_id, resolution)
            if _should_promote_player(resolution):
                self.upsert_player_identity(
                    cur,
                    resolution_run_id,
                    resolution,
                    source,
                )

        for resolution in result.team_resolutions:
            self._write_team_evidence(cur, resolution_run_id, resolution)
            if _should_promote_team(resolution):
                self._upsert_team_alias(cur, resolution_run_id, resolution, source)

    def _write_player_evidence(
        self,
        cur: CursorProtocol,
        resolution_run_id: int,
        resolution: PlayerResolution,
    ) -> None:
        cur.execute(
            f"""
            INSERT INTO {IDENTITY_SCHEMA}.player_resolution_evidence (
                resolution_run_id,
                steam_id_64,
                hltv_player_id,
                hltv_team_id,
                canonical_nickname,
                raw_aliases,
                score,
                status,
                method,
                candidates,
                evidence
            )
            VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s::jsonb, %s::jsonb)
            ON CONFLICT (resolution_run_id, steam_id_64)
            DO UPDATE SET
                hltv_player_id = EXCLUDED.hltv_player_id,
                hltv_team_id = EXCLUDED.hltv_team_id,
                canonical_nickname = EXCLUDED.canonical_nickname,
                raw_aliases = EXCLUDED.raw_aliases,
                score = EXCLUDED.score,
                status = EXCLUDED.status,
                method = EXCLUDED.method,
                candidates = EXCLUDED.candidates,
                evidence = EXCLUDED.evidence,
                updated_at = now()
            """,
            (
                resolution_run_id,
                resolution.steam_id_64,
                resolution.hltv_player_id,
                resolution.hltv_team_id,
                resolution.canonical_nickname,
                _json_dumps(list(resolution.raw_aliases)),
                resolution.score,
                resolution.status,
                resolution.method,
                _json_dumps(_candidate_evidence_list(resolution.candidates)),
                _json_dumps(dict(resolution.evidence)),
            ),
        )

    def _write_team_evidence(
        self,
        cur: CursorProtocol,
        resolution_run_id: int,
        resolution: TeamResolution,
    ) -> None:
        cur.execute(
            f"""
            INSERT INTO {IDENTITY_SCHEMA}.team_resolution_evidence (
                resolution_run_id,
                raw_name,
                raw_name_normalized,
                hltv_team_id,
                canonical_team_name,
                score,
                status,
                method,
                candidates,
                evidence
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)
            ON CONFLICT (resolution_run_id, raw_name_normalized)
            DO UPDATE SET
                raw_name = EXCLUDED.raw_name,
                hltv_team_id = EXCLUDED.hltv_team_id,
                canonical_team_name = EXCLUDED.canonical_team_name,
                score = EXCLUDED.score,
                status = EXCLUDED.status,
                method = EXCLUDED.method,
                candidates = EXCLUDED.candidates,
                evidence = EXCLUDED.evidence,
                updated_at = now()
            """,
            (
                resolution_run_id,
                resolution.raw_name,
                normalize_team_alias(resolution.raw_name),
                resolution.hltv_team_id,
                resolution.canonical_name,
                resolution.score,
                resolution.status,
                resolution.method,
                _json_dumps(_candidate_evidence_list(resolution.candidates)),
                _json_dumps(dict(resolution.evidence)),
            ),
        )

    def upsert_player_identity(
        self,
        cur: CursorProtocol,
        resolution_run_id: int,
        resolution: PlayerResolution,
        source: str,
    ) -> None:
        """Promote one promotable observation of a player into the dictionary.

        The observation is the map of run ``resolution_run_id``; the newest-observation
        rule decides what it changes. Cursor-level: the caller owns the transaction.
        It writes no evidence row (``observation_replay`` replays stored evidence).
        """

        evidence = {
            "source": source,
            "resolution_run_id": resolution_run_id,
            "resolution": _player_resolution_dict(resolution),
        }
        replaces = replaces_stored_sql(
            "EXCLUDED.last_seen", "stored.last_seen", "stored.updated_at"
        )
        precedes_first = precedes_stored_sql(
            "EXCLUDED.first_seen", "stored.first_seen"
        )
        cur.execute(
            f"""
            INSERT INTO {IDENTITY_SCHEMA}.player_steam_identities AS stored (
                steam_id_64,
                hltv_player_id,
                canonical_nickname,
                confidence,
                status,
                source,
                first_seen_match_id,
                first_seen_map_partition,
                last_seen_match_id,
                last_seen_map_partition,
                evidence
            )
            SELECT
                %s,
                %s,
                %s,
                %s,
                %s,
                %s,
                r.match_id,
                r.map_partition,
                r.match_id,
                r.map_partition,
                %s::jsonb
            FROM {IDENTITY_SCHEMA}.identity_resolution_runs r
            WHERE r.resolution_run_id = %s
            ON CONFLICT (steam_id_64)
            DO UPDATE SET (
                canonical_nickname,
                confidence,
                status,
                source,
                first_seen_match_id,
                first_seen_map_partition,
                last_seen_match_id,
                last_seen_map_partition,
                evidence,
                updated_at
            ) = (
                SELECT
                    CASE
                        WHEN NOT o.same_player THEN stored.canonical_nickname
                        WHEN o.replaces THEN EXCLUDED.canonical_nickname
                        ELSE COALESCE(
                            stored.canonical_nickname, EXCLUDED.canonical_nickname
                        )
                    END,
                    CASE
                        WHEN o.replaces AND o.same_player
                        THEN GREATEST(stored.confidence, EXCLUDED.confidence)
                        ELSE stored.confidence
                    END,
                    CASE
                        WHEN NOT o.replaces THEN stored.status
                        WHEN o.same_player THEN EXCLUDED.status
                        ELSE '{STATUS_NEEDS_REVIEW}'
                    END,
                    CASE WHEN o.replaces THEN EXCLUDED.source ELSE stored.source END,
                    CASE
                        WHEN o.first_sighting THEN EXCLUDED.first_seen_match_id
                        ELSE stored.first_seen_match_id
                    END,
                    CASE
                        WHEN o.first_sighting THEN EXCLUDED.first_seen_map_partition
                        ELSE stored.first_seen_map_partition
                    END,
                    CASE
                        WHEN o.replaces THEN EXCLUDED.last_seen_match_id
                        ELSE stored.last_seen_match_id
                    END,
                    CASE
                        WHEN o.replaces THEN EXCLUDED.last_seen_map_partition
                        ELSE stored.last_seen_map_partition
                    END,
                    CASE
                        WHEN NOT o.replaces THEN stored.evidence
                        WHEN o.same_player THEN stored.evidence || EXCLUDED.evidence
                        ELSE stored.evidence
                             || jsonb_build_object(
                                 'conflict',
                                 jsonb_build_object(
                                     'existing_hltv_player_id',
                                     stored.hltv_player_id,
                                     'incoming_hltv_player_id',
                                     EXCLUDED.hltv_player_id,
                                     'resolution_run_id',
                                     %s
                                 )
                             )
                             || EXCLUDED.evidence
                    END,
                    CASE WHEN o.replaces THEN now() ELSE stored.updated_at END
                FROM (
                    SELECT
                        stored.hltv_player_id = EXCLUDED.hltv_player_id AS same_player,
                        {replaces} AS replaces,
                        stored.hltv_player_id = EXCLUDED.hltv_player_id
                            AND {precedes_first} AS first_sighting
                ) AS o
            )
            """,
            (
                resolution.steam_id_64,
                resolution.hltv_player_id,
                resolution.canonical_nickname,
                resolution.score,
                resolution.status,
                source,
                _json_dumps(evidence),
                resolution_run_id,
                resolution_run_id,
            ),
        )

    def _upsert_team_alias(
        self,
        cur: CursorProtocol,
        resolution_run_id: int,
        resolution: TeamResolution,
        source: str,
    ) -> None:
        evidence = {
            "source": source,
            "resolution": _team_resolution_dict(resolution),
        }
        replaces = replaces_stored_sql(
            "EXCLUDED.last_seen", "stored.last_seen", "stored.updated_at"
        )
        cur.execute(
            f"""
            INSERT INTO {IDENTITY_SCHEMA}.team_aliases AS stored (
                alias,
                alias_normalized,
                hltv_team_id,
                canonical_team_name,
                confidence,
                status,
                source,
                evidence,
                last_seen_match_id,
                last_seen_map_partition
            )
            SELECT
                %s,
                %s,
                %s,
                %s,
                %s,
                %s,
                %s,
                %s::jsonb,
                r.match_id,
                r.map_partition
            FROM {IDENTITY_SCHEMA}.identity_resolution_runs r
            WHERE r.resolution_run_id = %s
            ON CONFLICT (alias_normalized, hltv_team_id)
            DO UPDATE SET (
                alias,
                canonical_team_name,
                confidence,
                status,
                source,
                evidence,
                last_seen_match_id,
                last_seen_map_partition,
                updated_at
            ) = (
                SELECT
                    CASE WHEN o.replaces THEN EXCLUDED.alias ELSE stored.alias END,
                    CASE
                        WHEN o.replaces THEN EXCLUDED.canonical_team_name
                        ELSE COALESCE(
                            stored.canonical_team_name, EXCLUDED.canonical_team_name
                        )
                    END,
                    CASE
                        WHEN o.replaces
                        THEN GREATEST(stored.confidence, EXCLUDED.confidence)
                        ELSE stored.confidence
                    END,
                    CASE WHEN o.replaces THEN EXCLUDED.status ELSE stored.status END,
                    CASE WHEN o.replaces THEN EXCLUDED.source ELSE stored.source END,
                    CASE
                        WHEN o.replaces THEN stored.evidence || EXCLUDED.evidence
                        ELSE stored.evidence
                    END,
                    CASE
                        WHEN o.replaces THEN EXCLUDED.last_seen_match_id
                        ELSE stored.last_seen_match_id
                    END,
                    CASE
                        WHEN o.replaces THEN EXCLUDED.last_seen_map_partition
                        ELSE stored.last_seen_map_partition
                    END,
                    CASE WHEN o.replaces THEN now() ELSE stored.updated_at END
                FROM (SELECT {replaces} AS replaces) AS o
            )
            """,
            (
                resolution.raw_name,
                normalize_team_alias(resolution.raw_name),
                resolution.hltv_team_id,
                resolution.canonical_name,
                resolution.score,
                resolution.status,
                source,
                _json_dumps(evidence),
                resolution_run_id,
            ),
        )


def _candidate_evidence_list(
    candidates: Sequence[CandidateEvidence],
) -> list[dict[str, Any]]:
    return [asdict(candidate) for candidate in candidates]


def _player_resolution_dict(resolution: PlayerResolution) -> dict[str, Any]:
    data = asdict(resolution)
    data["raw_aliases"] = list(resolution.raw_aliases)
    data["candidates"] = _candidate_evidence_list(resolution.candidates)
    return data


def _team_resolution_dict(resolution: TeamResolution) -> dict[str, Any]:
    data = asdict(resolution)
    data["candidates"] = _candidate_evidence_list(resolution.candidates)
    return data


def _should_promote_player(resolution: PlayerResolution) -> bool:
    return (
        resolution.status in PROMOTABLE_STATUSES
        and resolution.hltv_player_id is not None
    )


# Inferred team ids are per-map decisions, never dictionary entries: a roster
# vote overrides an existing alias for one map and must not write a new one.
_TEAM_METHODS_NOT_PROMOTED = frozenset({METHOD_COMPLEMENT_INFERRED, METHOD_ROSTER_VOTE})


def _should_promote_team(resolution: TeamResolution) -> bool:
    return (
        resolution.status in PROMOTABLE_STATUSES
        and resolution.hltv_team_id is not None
        and resolution.method not in _TEAM_METHODS_NOT_PROMOTED
    )
