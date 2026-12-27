"""Replay of evidence observations into the player dictionary.

Previously a rerun of an older date overwrote newer state of
``player_steam_identities``, and ``first_seen_*`` kept the first match processed.
This module repairs such rows from ``player_resolution_evidence``: for each row whose
stored observation is older than the newest promotable observation of the same player,
or whose ``first_seen_*`` is later than the earliest one, it sends those evidence
observations through the dictionary writer (:meth:`ResultWriter.upsert_player_identity`)
as a live write would. The writer applies the order rule (``observation_order``), so
this module holds no copy of it, never moves state back and never changes the player id.

Rows the repair leaves alone (``EXCLUSION_REASONS``): a row in review, a row not written
by a pipeline writer, a steam id declared do-not-map, a steam id with an active override
naming another player, a row without promotable evidence, a row whose newest evidence
names another player (a conflict for a person to judge), and a row whose state is newer
than all of its evidence.

Report-only unless ``apply``: the replay then runs in one transaction that is rolled
back, so the report shows exactly what the writer would store. ``apply`` locks the rows,
hands them to ``write_backup`` before the first change and commits only after all of
them are replayed. A second run finds nothing to do.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Mapping, Sequence

from ..constants import STATUS_NEEDS_REVIEW
from ..models import CandidateEvidence, PlayerResolution
from ._common import (
    DO_NOT_MAP_TABLE,
    IDENTITY_SCHEMA,
    PROMOTABLE_STATUSES,
    CursorProtocol,
    _CollaboratorBase,
    _ConnectionManager,
    _close_if_needed,
    _cursor,
    _rollback,
)
from ._sql import IDENTITY_WRITE_LOCK_SQL
from .observation_order import (
    earliest_first_sql,
    newest_first_sql,
    precedes_stored_sql,
    replaces_stored_sql,
    same_observation_sql,
)
from .results import ResultWriter

# ``source`` / ``source_layer`` of the writers that promote observations: the
# pipeline's bronze landing, silver runs and the bronze backfill.
PIPELINE_SOURCES = ("parser_dag", "silver_backfill", "bronze_backfill")

# The repair does not run ``ensure_schema``, so the do-not-map table may be missing,
# or be one of another shape that ``ensure_schema`` leaves as it is.
_DO_NOT_MAP_COLUMNS = frozenset({"steam_id_64", "is_active"})

EXCLUDED_NEEDS_REVIEW = "needs_review"
EXCLUDED_SOURCE_NOT_PIPELINE = "source_not_pipeline"
EXCLUDED_DO_NOT_MAP = "do_not_map"
EXCLUDED_OVERRIDE_NAMES_OTHER_PLAYER = "override_names_other_player"
EXCLUDED_NO_EVIDENCE = "no_evidence"
EXCLUDED_NEWEST_NAMES_OTHER_PLAYER = "newest_names_other_player"
EXCLUDED_AHEAD_OF_EVIDENCE = "ahead_of_evidence"
EXCLUSION_REASONS = (
    EXCLUDED_NEEDS_REVIEW,
    EXCLUDED_SOURCE_NOT_PIPELINE,
    EXCLUDED_DO_NOT_MAP,
    EXCLUDED_OVERRIDE_NAMES_OTHER_PLAYER,
    EXCLUDED_NO_EVIDENCE,
    EXCLUDED_NEWEST_NAMES_OTHER_PLAYER,
    EXCLUDED_AHEAD_OF_EVIDENCE,
)

# Reported state of a row, by name, with its table columns.
REPAIR_COLUMNS: Mapping[str, tuple[str, ...]] = {
    "last_seen": ("last_seen_match_id", "last_seen_map_partition"),
    "first_seen": ("first_seen_match_id", "first_seen_map_partition"),
    "canonical_nickname": ("canonical_nickname",),
    "status": ("status",),
    "source": ("source",),
    "confidence": ("confidence",),
}

_TABLE = f"{IDENTITY_SCHEMA}.player_steam_identities"

BackupWriter = Callable[[list[dict[str, Any]]], None]


@dataclass(frozen=True)
class RepairedRow:
    """One replayed row: the stored row before and after, as ``to_jsonb`` gives it."""

    steam_id_64: str
    before: Mapping[str, Any]
    after: Mapping[str, Any]

    @property
    def changed_columns(self) -> tuple[str, ...]:
        return tuple(
            name
            for name, columns in REPAIR_COLUMNS.items()
            if any(self.before.get(column) != self.after.get(column) for column in columns)
        )


@dataclass(frozen=True)
class ExcludedRow:
    """A row left alone, and whether its stored observations lag its evidence."""

    steam_id_64: str
    reason: str
    last_seen_behind: bool
    first_seen_behind: bool


@dataclass(frozen=True)
class PlayerDictionaryRepair:
    applied: bool
    rows: tuple[RepairedRow, ...]
    excluded: tuple[ExcludedRow, ...]

    def changed_column_counts(self) -> dict[str, int]:
        return {
            name: sum(1 for row in self.rows if name in row.changed_columns)
            for name in REPAIR_COLUMNS
        }

    def excluded_counts(self) -> dict[str, int]:
        return {
            reason: sum(1 for row in self.excluded if row.reason == reason)
            for reason in EXCLUSION_REASONS
        }


@dataclass(frozen=True)
class _PlannedRow:
    steam_id_64: str
    exclusion: str | None
    last_seen_behind: bool
    first_seen_behind: bool
    newest: Mapping[str, Any] | None
    earliest: Mapping[str, Any] | None


class ObservationReplayer(_CollaboratorBase):
    """Repair dictionary rows by replaying their evidence through the writer."""

    def __init__(self, connections: _ConnectionManager, writer: ResultWriter) -> None:
        super().__init__(connections)
        self._writer = writer

    def repair_player_dictionary(
        self,
        *,
        apply: bool = False,
        write_backup: BackupWriter | None = None,
    ) -> PlayerDictionaryRepair:
        if apply and write_backup is None:
            raise ValueError("apply needs write_backup: the rows are backed up first")

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                planned = _plan(cur)
                excluded = tuple(
                    ExcludedRow(
                        row.steam_id_64,
                        row.exclusion,
                        row.last_seen_behind,
                        row.first_seen_behind,
                    )
                    for row in planned
                    if row.exclusion is not None
                )
                repairs = [row for row in planned if row.exclusion is None]
                repaired: tuple[RepairedRow, ...] = ()
                if repairs:
                    repaired = self._replay(cur, repairs, apply, write_backup)
            if apply and repaired:
                conn.commit()
            else:
                _rollback(conn)
        except Exception:
            _rollback(conn)
            raise
        finally:
            _close_if_needed(conn, should_close)
        return PlayerDictionaryRepair(applied=apply, rows=repaired, excluded=excluded)

    def _replay(
        self,
        cur: CursorProtocol,
        repairs: Sequence[_PlannedRow],
        apply: bool,
        write_backup: BackupWriter | None,
    ) -> tuple[RepairedRow, ...]:
        steam_ids = sorted(row.steam_id_64 for row in repairs)
        # Lock before reading the backup, so the backup is the state the replay changes. The write lock
        # comes first: a parser or lake run holding it takes these rows in its own order.
        cur.execute(IDENTITY_WRITE_LOCK_SQL)
        cur.execute(
            f"SELECT steam_id_64 FROM {_TABLE} WHERE steam_id_64 = ANY(%s) "
            "ORDER BY steam_id_64 FOR UPDATE",
            (steam_ids,),
        )
        cur.fetchall()
        before = _stored_rows(cur, steam_ids)
        if apply:
            assert write_backup is not None
            write_backup([before[steam_id] for steam_id in steam_ids])

        for row in repairs:
            replayed: set[int] = set()
            for observation in (
                row.newest if row.last_seen_behind else None,
                row.earliest if row.first_seen_behind else None,
            ):
                if observation is None or observation["resolution_run_id"] in replayed:
                    continue
                replayed.add(observation["resolution_run_id"])
                self._writer.upsert_player_identity(
                    cur,
                    observation["resolution_run_id"],
                    _player_resolution(observation),
                    observation["source_layer"],
                )

        after = _stored_rows(cur, steam_ids)
        for steam_id in steam_ids:
            if after[steam_id]["hltv_player_id"] != before[steam_id]["hltv_player_id"]:
                raise RuntimeError(
                    f"replay changed the player id of steam id {steam_id}; rolled back"
                )
        return tuple(
            RepairedRow(steam_id, before[steam_id], after[steam_id])
            for steam_id in steam_ids
        )


def _plan(cur: CursorProtocol) -> list[_PlannedRow]:
    cur.execute(
        _plan_sql(_do_not_map_sql(cur)),
        {
            "promotable": sorted(PROMOTABLE_STATUSES),
            "sources": list(PIPELINE_SOURCES),
            "needs_review": STATUS_NEEDS_REVIEW,
        },
    )
    return [
        _PlannedRow(
            steam_id_64=steam_id,
            exclusion=exclusion,
            last_seen_behind=bool(last_seen_behind),
            first_seen_behind=bool(first_seen_behind),
            newest=newest,
            earliest=earliest,
        )
        for steam_id, exclusion, last_seen_behind, first_seen_behind, newest, earliest in cur.fetchall()
    ]


def _plan_sql(do_not_map: str) -> str:
    last_seen_behind = (
        f"COALESCE({replaces_stored_sql('n.obs', 's.last_seen', 's.updated_at')}, FALSE) "
        f"AND NOT COALESCE({same_observation_sql('n.obs', 's.last_seen')}, FALSE)"
    )
    first_seen_behind = (
        f"f.steam_id_64 IS NOT NULL AND {precedes_stored_sql('f.obs', 's.first_seen')}"
    )
    ahead = (
        f"s.last_seen_match_id IS NOT NULL AND {precedes_stored_sql('n.obs', 's.last_seen')}"
    )
    return f"""
        WITH obs AS (
            SELECT
                e.steam_id_64,
                e.hltv_player_id,
                e.hltv_team_id,
                e.canonical_nickname,
                e.raw_aliases,
                e.score,
                e.status,
                e.method,
                e.candidates,
                e.evidence,
                e.updated_at AS evidence_written_at,
                r.resolution_run_id,
                r.source_layer,
                r.match_id AS obs_match_id,
                r.map_partition AS obs_map_partition
            FROM {IDENTITY_SCHEMA}.player_resolution_evidence e
            JOIN {IDENTITY_SCHEMA}.identity_resolution_runs r
                ON r.resolution_run_id = e.resolution_run_id
            WHERE e.status = ANY(%(promotable)s)
              AND e.hltv_player_id IS NOT NULL
              AND r.source_layer = ANY(%(sources)s)
        ),
        newest AS (
            -- Several evidence rows of one observation: the latest write wins.
            SELECT DISTINCT ON (o.steam_id_64) o.*
            FROM obs o
            ORDER BY o.steam_id_64, {newest_first_sql('o.obs')}, o.evidence_written_at DESC
        ),
        earliest AS (
            SELECT DISTINCT ON (o.steam_id_64) o.*
            FROM obs o
            JOIN {_TABLE} s
                ON s.steam_id_64 = o.steam_id_64
               AND s.hltv_player_id = o.hltv_player_id
            ORDER BY o.steam_id_64, {earliest_first_sql('o.obs')}, o.evidence_written_at DESC
        ),
        judged AS (
            SELECT
                s.steam_id_64,
                CASE
                    WHEN s.status = %(needs_review)s THEN '{EXCLUDED_NEEDS_REVIEW}'
                    WHEN NOT (s.source = ANY(%(sources)s)) THEN '{EXCLUDED_SOURCE_NOT_PIPELINE}'
                    WHEN {do_not_map} THEN '{EXCLUDED_DO_NOT_MAP}'
                    WHEN EXISTS (
                        SELECT 1
                        FROM {IDENTITY_SCHEMA}.player_identity_overrides ov
                        WHERE ov.steam_id_64 = s.steam_id_64
                          AND ov.is_active
                          AND ov.hltv_player_id <> s.hltv_player_id
                    ) THEN '{EXCLUDED_OVERRIDE_NAMES_OTHER_PLAYER}'
                    WHEN n.steam_id_64 IS NULL THEN '{EXCLUDED_NO_EVIDENCE}'
                    WHEN n.hltv_player_id <> s.hltv_player_id
                        THEN '{EXCLUDED_NEWEST_NAMES_OTHER_PLAYER}'
                    WHEN {ahead} THEN '{EXCLUDED_AHEAD_OF_EVIDENCE}'
                END AS exclusion,
                n.steam_id_64 IS NOT NULL AND {last_seen_behind} AS last_seen_behind,
                {first_seen_behind} AS first_seen_behind,
                to_jsonb(n) AS newest,
                to_jsonb(f) AS earliest
            FROM {_TABLE} s
            LEFT JOIN newest n ON n.steam_id_64 = s.steam_id_64
            LEFT JOIN earliest f ON f.steam_id_64 = s.steam_id_64
        )
        SELECT steam_id_64, exclusion, last_seen_behind, first_seen_behind, newest, earliest
        FROM judged
        WHERE exclusion IS NOT NULL OR last_seen_behind OR first_seen_behind
        ORDER BY steam_id_64
    """


def _do_not_map_sql(cur: CursorProtocol) -> str:
    """Predicate on ``s`` for an active do-not-map entry, or FALSE without the table."""

    cur.execute("SELECT to_regclass(%s)", (f"{IDENTITY_SCHEMA}.{DO_NOT_MAP_TABLE}",))
    (regclass,) = cur.fetchone()
    if regclass is None:
        return "FALSE"
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s",
        (IDENTITY_SCHEMA, DO_NOT_MAP_TABLE),
    )
    columns = {name for (name,) in cur.fetchall()}
    missing = _DO_NOT_MAP_COLUMNS - columns
    if missing:
        raise RuntimeError(
            f"{IDENTITY_SCHEMA}.{DO_NOT_MAP_TABLE} has no column {', '.join(sorted(missing))}: "
            "its entries cannot be matched to steam ids, so the repair cannot exclude them"
        )
    return (
        f"EXISTS (SELECT 1 FROM {IDENTITY_SCHEMA}.{DO_NOT_MAP_TABLE} dn "
        "WHERE dn.steam_id_64 = s.steam_id_64 AND dn.is_active)"
    )


def _stored_rows(cur: CursorProtocol, steam_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
    cur.execute(
        f"SELECT s.steam_id_64, to_jsonb(s) FROM {_TABLE} s WHERE s.steam_id_64 = ANY(%s)",
        (list(steam_ids),),
    )
    return {steam_id: row for steam_id, row in cur.fetchall()}


def _player_resolution(observation: Mapping[str, Any]) -> PlayerResolution:
    return PlayerResolution(
        steam_id_64=observation["steam_id_64"],
        hltv_player_id=observation["hltv_player_id"],
        hltv_team_id=observation["hltv_team_id"],
        canonical_nickname=observation["canonical_nickname"],
        score=float(observation["score"]),
        status=observation["status"],
        method=observation["method"],
        raw_aliases=tuple(observation["raw_aliases"] or ()),
        candidates=tuple(
            CandidateEvidence(
                entity_id=candidate.get("entity_id"),
                label=candidate.get("label"),
                score=candidate.get("score"),
                method=candidate.get("method"),
                details=candidate.get("details") or {},
            )
            for candidate in observation["candidates"] or ()
        ),
        evidence=observation["evidence"] or {},
    )
