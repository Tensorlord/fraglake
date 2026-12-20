"""Run-tracking collaborator for identity resolution.

Owns the run lifecycle and structured operational logging: start/finish a
resolution run and append sanitized log rows. Exposes both connection-owning
public methods (each commits independently) and cursor-level ``*_cur`` variants
that the facade batches inside a single transaction for ``run_and_persist_many``.
"""

from __future__ import annotations

from typing import Any, Mapping

from ..models import IdentityResolutionResult
from ._common import (
    IDENTITY_SCHEMA,
    LOG_LEVELS,
    CursorProtocol,
    _CollaboratorBase,
    _close_if_needed,
    _coerce_optional_int,
    _cursor,
    _json_dumps,
    _rollback,
)


class RunTracker(_CollaboratorBase):
    """Persist identity-resolution runs and operational logs."""

    def start_run(
        self,
        match_id: int,
        map_partition: int | None,
        source_layer: str,
        resolver_version: str,
    ) -> int:
        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                resolution_run_id = self._start_run_cur(
                    cur,
                    match_id,
                    map_partition,
                    source_layer,
                    resolver_version,
                )
            conn.commit()
            return resolution_run_id
        except Exception:
            _rollback(conn)
            raise
        finally:
            _close_if_needed(conn, should_close)

    def finish_run(
        self,
        resolution_run_id: int,
        result: IdentityResolutionResult,
        status: str = "completed",
    ) -> None:
        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                self._finish_run_cur(cur, resolution_run_id, result, status)
            conn.commit()
        except Exception:
            _rollback(conn)
            raise
        finally:
            _close_if_needed(conn, should_close)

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

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                self._write_run_log_cur(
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
            conn.commit()
        except Exception:
            _rollback(conn)
            raise
        finally:
            _close_if_needed(conn, should_close)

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
        cur.execute(
            f"""
            INSERT INTO {IDENTITY_SCHEMA}.identity_resolution_logs (
                resolution_run_id,
                match_id,
                map_partition,
                source_layer,
                resolver_version,
                stage,
                level,
                event_type,
                message,
                payload
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
            """,
            (
                resolution_run_id,
                _coerce_optional_int(match_id),
                _coerce_optional_int(map_partition),
                source_layer,
                resolver_version,
                stage,
                _validated_log_level(level),
                event_type,
                message,
                _json_dumps(_safe_log_payload(payload or {})),
            ),
        )

    def _start_run_cur(
        self,
        cur: CursorProtocol,
        match_id: int,
        map_partition: int | None,
        source_layer: str,
        resolver_version: str,
    ) -> int:
        cur.execute(
            f"""
            INSERT INTO {IDENTITY_SCHEMA}.identity_resolution_runs (
                match_id,
                map_partition,
                source_layer,
                resolver_version,
                status,
                summary_counts,
                started_at,
                finished_at
            )
            VALUES (%s, %s, %s, %s, 'running', '{{}}'::jsonb, now(), NULL)
            ON CONFLICT (match_id, map_partition, source_layer, resolver_version)
            DO UPDATE SET
                status = 'running',
                summary_counts = '{{}}'::jsonb,
                started_at = now(),
                finished_at = NULL
            RETURNING resolution_run_id
            """,
            (match_id, map_partition, source_layer, resolver_version),
        )
        return int(_first_value(cur.fetchone()))

    def _finish_run_cur(
        self,
        cur: CursorProtocol,
        resolution_run_id: int,
        result: IdentityResolutionResult,
        status: str = "completed",
    ) -> None:
        cur.execute(
            f"""
            UPDATE {IDENTITY_SCHEMA}.identity_resolution_runs
            SET
                status = %s,
                summary_counts = %s::jsonb,
                finished_at = now()
            WHERE resolution_run_id = %s
            """,
            (
                status,
                _json_dumps(dict(result.summary_counts)),
                resolution_run_id,
            ),
        )


def _validated_log_level(level: str) -> str:
    normalized = str(level or "info").lower()
    return normalized if normalized in LOG_LEVELS else "info"


def _safe_log_payload(value: Any) -> Any:
    return _sanitize_log_value(value)


def _sanitize_log_value(value: Any, *, key_name: str | None = None) -> Any:
    if key_name and any(
        sensitive in key_name.lower()
        for sensitive in ("password", "secret", "dsn", "token", "credential")
    ):
        return "<redacted>"
    if isinstance(value, Mapping):
        return {
            str(key): _sanitize_log_value(item, key_name=str(key))
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple, set, frozenset)):
        items = list(value)
        sanitized = [_sanitize_log_value(item) for item in items[:50]]
        if len(items) > 50:
            sanitized.append(f"<truncated {len(items) - 50} items>")
        return sanitized
    if isinstance(value, str):
        lowered = value.lower()
        if "postgresql://" in lowered or "postgres://" in lowered:
            return "<redacted connection string>"
        if "password=" in lowered:
            return "<redacted sensitive text>"
        return value if len(value) <= 1000 else value[:1000] + "...<truncated>"
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return str(value)


def _first_value(row: Any) -> Any:
    if isinstance(row, dict):
        return next(iter(row.values()))
    return row[0]
