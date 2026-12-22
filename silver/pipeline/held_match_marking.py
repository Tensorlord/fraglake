"""Mark the held matches among the maps silver already holds, without rebuilding them.

The rule and the tables are those of ``match_deferral``. It is applied to the current silver rows of a date range
with the current rosters, dictionary, overrides and do-not-map list: the identities of every map are resolved as
a silver run resolves them, but nothing is stored, and the identity database is opened read-only.

A dry run (the default) writes nothing and reports the held matches, the blocking IDs ordered by the matches that
wait for them and, apart from those, the maps that are not held but hold a NULL player id which resolves today
(only a rebuild of their date fills it). ``--apply`` judges again and adds what is missing: the
``deferred_match_maps`` rows, the ``unresolved_player`` rows of ``dq_rejected_maps`` and the history records. It
removes and replaces no row of the first two, so a second apply adds nothing, and a run that died between the
writes is completed by the next one. An added deferral row is dated to the last build of its date
(``match_metadata.transformation_timestamp``), so the next date selection picks what it would have picked.

Do not apply while a silver run builds a date of the range. The report is one JSON line prefixed
``HELD_MATCH_MARKING_JSON=``:

    python -m pipeline.held_match_marking --match-date-from 2026-01-01 --match-date-to 2026-12-20 [--apply]
"""

from __future__ import annotations

import argparse
import importlib
import json
import logging
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

import pyarrow as pa
from cs_platform_common.lake_access import LakeSettings, LakeSettingsError, scan_path, writer_post_commit_properties
from cs_platform_common.lake_access import storage_options as lake_storage_options

from . import identity_resolution
from .config_loader import PipelineConfig, load_config
from .delta_snapshots import table_exists
from .delta_table_properties import load_properties
from .duckdb_partition_normalization import normalize_map_partition_projection_exprs
from .match_deferral import (
    DEFERRED_MATCH_HISTORY_TABLE,
    DEFERRED_MATCH_MAPS_SCHEMA,
    DEFERRED_MATCH_MAPS_TABLE,
    WindowDeferral,
    defer_matches,
    event_state_flags_sql,
    held_matches,
    kill_participants_sql,
    record_history,
)
from .rejected_maps_dq import UNRESOLVED_PLAYER_REASON
from .rejected_maps_purge import PURGED_REASONS
from .retry_utils import retry_with_backoff
from .run_outputs import without_file_statistics

logger = logging.getLogger(__name__)

MARKING_OUTPUT_PREFIX = "HELD_MATCH_MARKING_JSON="
CONFIGURATION_EXIT_CODE = 2
DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "config_local.yaml"

METADATA_TABLE = "match_metadata"
STATES_TABLE = "player_event_states"
KILLS_TABLE = "kill_events"
REJECTED_MAPS_TABLE = "dq_rejected_maps"
# The identity evidence names one bomb table; silver splits it into these, with the clan in ``clan_name``.
BOMB_EVIDENCE_SOURCE = "bomb_events"
BOMB_TABLES = ("bomb_pickup_drop_events", "bomb_plant_events", "bomb_defuses")
# A map rejected for one of these has no silver rows: it is not judged, but belongs to its match.
NOT_JUDGED_REASONS = frozenset(PURGED_REASONS) - {UNRESOLVED_PLAYER_REASON}

REJECTED_MAPS_SCHEMA = pa.schema(
    [
        ("match_id", pa.int64()),
        ("map_partition", pa.int64()),
        ("match_date", pa.date32()),
        ("rejection_reason", pa.string()),
    ]
)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# (match_id, map_partition, match_date)
RowKey = Tuple[int, int, date]


def _quote(value: str) -> str:
    return value.replace("'", "''")


def _row_key(row: Mapping[str, Any]) -> RowKey:
    return int(row["match_id"]), int(row["map_partition"]), row["match_date"]


def _rows(con: Any, sql: str) -> List[Dict[str, Any]]:
    result = con.execute(sql)
    columns = [column[0] for column in result.description]
    return [dict(zip(columns, values)) for values in result.fetchall()]


class _SilverRange:
    """The rows of one date range of the silver tables under one root, as DuckDB views."""

    def __init__(
        self,
        con: Any,
        root: str,
        date_from: date,
        date_to: date,
        storage_options: Optional[Dict[str, str]],
    ) -> None:
        self.con = con
        self.root = root.replace("s3a://", "s3://").rstrip("/")
        self.storage_options = storage_options
        self.where = f"match_date >= DATE '{date_from.isoformat()}' AND match_date <= DATE '{date_to.isoformat()}'"
        self._views: Dict[str, Optional[str]] = {}

    def path(self, table: str) -> str:
        return f"{self.root}/{table}"

    def has(self, table: str) -> bool:
        return table_exists(self.path(table), storage_options=self.storage_options)

    def columns(self, relation: str) -> List[str]:
        return [str(row[0]) for row in self.con.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()]

    def scan(self, table: str) -> str:
        return f"delta_scan('{_quote(self.path(table))}')"

    def view(self, table: str) -> Optional[str]:
        """The range's rows of ``table`` with the map partition normalised; None when there is no such table."""
        if table not in self._views:
            name = None
            if self.has(table):
                name = f"_held_marking_{table}"
                projection = normalize_map_partition_projection_exprs(self.columns(self.scan(table))) or ["*"]
                self.con.execute(
                    f"CREATE OR REPLACE TEMP VIEW {name} AS SELECT {', '.join(projection)} "
                    f"FROM {self.scan(table)} WHERE {self.where}"
                )
            self._views[table] = name
        return self._views[table]


def _evidence_relations(silver: _SilverRange, api: Any) -> Dict[str, str]:
    """The relations identity evidence is collected from, by the name the shared resolver knows them under."""
    relations: Dict[str, str] = {}
    for source in api.event_role_source_table_names():
        if source != BOMB_EVIDENCE_SOURCE:
            view = silver.view(source)
            if view:
                relations[source] = view
            continue
        parts = [
            f"SELECT match_id, map_partition, match_date, round_num, player_steam_id, player_name, "
            f"clan_name AS player_clan_name FROM {view}"
            for view in (silver.view(table) for table in BOMB_TABLES)
            if view
        ]
        if parts:
            relations[source] = f"_held_marking_{BOMB_EVIDENCE_SOURCE}"
            silver.con.execute(
                f"CREATE OR REPLACE TEMP VIEW {relations[source]} AS {' UNION ALL '.join(parts)}"
            )
    return relations


def _materialize_inputs(silver: _SilverRange) -> Dict[str, str]:
    """Temp tables of what is read more than once: map metadata, state flags, kills and the rejected maps."""
    con = silver.con
    metadata = silver.view(METADATA_TABLE)
    if metadata is None:
        raise RuntimeError(f"no silver {METADATA_TABLE} under {silver.root}")

    def materialize(name: str, sql: str) -> str:
        relation = f"_held_marking_{name}_rows"
        con.execute(f"CREATE OR REPLACE TEMP TABLE {relation} AS {sql}")
        return relation

    columns = silver.columns(metadata)
    built = (
        "transformation_timestamp"
        if "transformation_timestamp" in columns
        else "CAST(NULL AS TIMESTAMPTZ) AS transformation_timestamp"
    )
    map_name = "map_name" if "map_name" in columns else "CAST(NULL AS VARCHAR) AS map_name"
    relations = {
        "metadata": materialize(
            "metadata", f"SELECT match_id, map_partition, match_date, {map_name}, {built} FROM {metadata}"
        )
    }

    no_id = (
        "CAST(NULL AS BIGINT) AS match_id, CAST(NULL AS BIGINT) AS map_partition, "
        "CAST(NULL AS DATE) AS match_date, CAST(NULL AS BIGINT) AS steam_id_64"
    )
    states = silver.view(STATES_TABLE)
    if states is None:
        states_sql = f"SELECT {no_id}, CAST(NULL AS BOOLEAN) AS is_non_player WHERE false"
    else:
        if "is_non_player" not in silver.columns(states):
            states = f"(SELECT *, CAST(NULL AS BOOLEAN) AS is_non_player FROM {states})"
        states_sql = event_state_flags_sql(states, "map_partition")
    relations["states"] = materialize("states", states_sql)
    kills = silver.view(KILLS_TABLE)
    relations["kills"] = materialize(
        "kills", f"SELECT {no_id} WHERE false" if kills is None else kill_participants_sql(kills, "map_partition")
    )

    relations["rejected"] = materialize(
        "rejected",
        f"SELECT match_id, map_partition, match_date, rejection_reason FROM {silver.scan(REJECTED_MAPS_TABLE)} "
        f"WHERE {silver.where}"
        if silver.has(REJECTED_MAPS_TABLE)
        else "SELECT CAST(NULL AS BIGINT) AS match_id, CAST(NULL AS BIGINT) AS map_partition, "
        "CAST(NULL AS DATE) AS match_date, CAST(NULL AS VARCHAR) AS rejection_reason WHERE false",
    )
    return relations


def _build_times(con: Any, metadata: str) -> Dict[date, datetime]:
    """Per match_date the time silver last built it."""
    return {
        day: _EPOCH + timedelta(microseconds=microseconds)
        for day, microseconds in con.execute(
            f"SELECT match_date, epoch_us(max(transformation_timestamp)) FROM {metadata} GROUP BY 1"
        ).fetchall()
        if microseconds is not None
    }


def _unfilled_maps(
    silver: _SilverRange,
    config: PipelineConfig,
    evidence: Mapping[str, str],
    held: Set[Tuple[int, int]],
) -> List[Dict[str, Any]]:
    """Maps outside ``held`` with a NULL player id that resolves today, over the tables the evidence comes from."""
    applies_to = config.identity_resolution.apply_to_entities
    tables = [name for name in evidence if name != BOMB_EVIDENCE_SOURCE]
    tables += [*BOMB_TABLES, STATES_TABLE]
    selects: List[str] = []
    for table in tables:
        view = silver.view(table)
        if view is None or (applies_to and table not in applies_to):
            continue
        columns = silver.columns(view)
        for steam_column, player_column in identity_resolution.PLAYER_IDENTITY_ROLE_MAPPINGS[table]:
            if steam_column not in columns:
                continue
            unfilled = f" AND {player_column} IS NULL" if player_column in columns else ""
            selects.append(
                f"SELECT match_id, map_partition, match_date, CAST({steam_column} AS BIGINT) AS steam_id_64 "
                f"FROM {view} WHERE {steam_column} IS NOT NULL{unfilled}"
            )
    if not selects:
        return []
    maps: Dict[RowKey, List[int]] = {}
    for match_id, partition, day, steam_id in silver.con.execute(
        f"SELECT u.match_id, u.map_partition, u.match_date, u.steam_id_64 "
        f"FROM ({' UNION '.join(selects)}) AS u "
        f"JOIN {identity_resolution.PLAYER_IDENTITY_MAP_TABLE} AS i "
        "ON i.match_id = u.match_id AND i.map_partition = u.map_partition AND i.steam_id_64 = u.steam_id_64 "
        "WHERE i.hltv_player_id IS NOT NULL ORDER BY 1, 2, 3, 4"
    ).fetchall():
        if (int(match_id), int(partition)) not in held:
            maps.setdefault((int(match_id), int(partition), day), []).append(int(steam_id))
    return [
        {"match_id": match_id, "map_partition": partition, "match_date": day.isoformat(), "steam_ids": steam_ids}
        for (match_id, partition, day), steam_ids in maps.items()
    ]


@dataclass(frozen=True)
class Judgement:
    """What the rule says about the silver rows of a date range, and what the three tables lack for it."""

    deferral: WindowDeferral
    new_deferred_rows: Tuple[Dict[str, Any], ...]
    new_rejected_rows: Tuple[Dict[str, Any], ...]
    # Every dq_rejected_maps row the held matches have once the new rows are there.
    rows_of_held_matches: Tuple[Dict[str, Any], ...]
    unfilled_maps: Tuple[Dict[str, Any], ...]


def _judge(silver: _SilverRange, repository: Any, config: PipelineConfig) -> Judgement:
    con = silver.con
    api = identity_resolution.import_shared_identity_api(config)
    relations = _materialize_inputs(silver)
    evidence = _evidence_relations(silver, api)
    identity_resolution.register_unstored_identity_maps(
        con, repository, evidence, {METADATA_TABLE: relations["metadata"]}, api
    )

    rejected = _rows(
        con,
        f"SELECT * FROM {relations['rejected']} "
        "WHERE match_id IS NOT NULL AND map_partition IS NOT NULL AND match_date IS NOT NULL",
    )
    maps_relation = "(" + " UNION ".join(
        f"SELECT match_id, map_partition, match_date FROM {relations[name]}"
        for name in ("metadata", "states", "kills", "rejected")
    ) + ")"
    deferral = defer_matches(
        con,
        repository,
        maps_relation=maps_relation,
        states_relation=relations["states"],
        kills_relation=relations["kills"],
        excluded_maps={
            (int(row["match_id"]), int(row["map_partition"]))
            for row in rejected
            if row["rejection_reason"] in NOT_JUDGED_REASONS
        },
        team_key=api.normalize_clan_evidence_key,
        written_at=datetime.now(timezone.utc),
    )

    marked = {_row_key(row) for row in rejected if row["rejection_reason"] == UNRESOLVED_PLAYER_REASON}
    new_rejected = tuple(
        {
            "match_id": int(match_id),
            "map_partition": partition,
            "match_date": day,
            "rejection_reason": UNRESOLVED_PLAYER_REASON,
        }
        for match_id, partition, day in deferral.rejected_maps
        if (int(match_id), partition, day) not in marked
    )

    stored = set()
    if silver.has(DEFERRED_MATCH_MAPS_TABLE):
        stored = {
            _row_key(row)
            for row in _rows(
                con,
                f"SELECT match_id, map_partition, match_date FROM {silver.scan(DEFERRED_MATCH_MAPS_TABLE)} "
                f"WHERE {silver.where}",
            )
        }
    missing = [row for row in deferral.map_rows if _row_key(row) not in stored]
    build_times = _build_times(con, relations["metadata"])
    undated = sorted({row["match_date"] for row in missing} - set(build_times))
    if undated:
        raise RuntimeError(
            f"silver {METADATA_TABLE} has no transformation_timestamp for "
            f"{', '.join(day.isoformat() for day in undated)}: a deferral row cannot be dated to the last build"
        )

    held_ids = {int(match_id) for match_id in deferral.deferred}
    held = {(int(match_id), partition) for match_id, partition, _day in deferral.rejected_maps}
    held.update((match_id, partition) for match_id, partition, _day in marked)
    judgement = Judgement(
        deferral=deferral,
        new_deferred_rows=tuple({**row, "written_at": build_times[row["match_date"]]} for row in missing),
        new_rejected_rows=new_rejected,
        rows_of_held_matches=tuple(row for row in (*rejected, *new_rejected) if int(row["match_id"]) in held_ids),
        unfilled_maps=tuple(_unfilled_maps(silver, config, evidence, held)),
    )
    identity_resolution.drop_identity_map_tables(con)
    return judgement


def _append_missing_rows(
    silver: _SilverRange,
    table: str,
    rows: Sequence[Mapping[str, Any]],
    schema: pa.Schema,
    present_where: str,
    writer_properties: Any = None,
) -> None:
    """Append the rows whose map the table does not hold yet; no stored row is touched.

    The stored keys are read on every attempt, so a retry of an append that was committed adds nothing.
    """
    from deltalake import write_deltalake

    if not rows:
        return
    path = silver.path(table)

    def attempt() -> None:
        exists = silver.has(table)
        present: Set[RowKey] = set()
        if exists:
            present = {
                _row_key(row)
                for row in _rows(
                    silver.con,
                    f"SELECT match_id, map_partition, match_date FROM {silver.scan(table)} "
                    f"WHERE {silver.where} AND {present_where}",
                )
            }
        missing = [row for row in rows if _row_key(row) not in present]
        if not missing:
            return
        write_deltalake(
            path,
            pa.Table.from_pylist(missing, schema=schema),
            mode="append",
            partition_by=["match_date"],
            storage_options=silver.storage_options,
            configuration=None if exists else load_properties(),
            writer_properties=writer_properties,
            post_commithook_properties=writer_post_commit_properties(),
        )

    retry_with_backoff()(attempt)()


def _apply(silver: _SilverRange, judgement: Judgement) -> None:
    # The deferral rows first: whatever is marked after them can be released by the date selection.
    _append_missing_rows(
        silver,
        DEFERRED_MATCH_MAPS_TABLE,
        judgement.new_deferred_rows,
        DEFERRED_MATCH_MAPS_SCHEMA,
        "true",
        # Without file statistics: ``non_player_steam_ids`` is often empty in every row and must read as [].
        writer_properties=without_file_statistics(),
    )
    _append_missing_rows(
        silver,
        REJECTED_MAPS_TABLE,
        judgement.new_rejected_rows,
        REJECTED_MAPS_SCHEMA,
        f"rejection_reason = '{UNRESOLVED_PLAYER_REASON}'",
    )
    record_history(
        silver.path(DEFERRED_MATCH_HISTORY_TABLE),
        held_matches(judgement.rows_of_held_matches, judgement.deferral.deferred),
        None,
        None,
        datetime.now(timezone.utc),
        silver.storage_options,
        add_only=True,
    )


def _report(judgement: Judgement) -> Dict[str, Any]:
    blocking_of_match = {int(match_id): players for match_id, players in judgement.deferral.deferred.items()}
    maps_of_match: Dict[int, List[Tuple[int, date]]] = {}
    for match_id, partition, day in judgement.deferral.rejected_maps:
        maps_of_match.setdefault(int(match_id), []).append((partition, day))

    waiting: Dict[int, Dict[str, Any]] = {}
    for match_id, players in blocking_of_match.items():
        for player in players:
            entry = waiting.setdefault(player["steam_id_64"], {"names": set(), "reasons": set(), "matches": set()})
            entry["names"].update(player["names"])
            entry["reasons"].add(player["reason"])
            entry["matches"].add(match_id)

    return {
        "held_matches": [
            {
                "match_id": match_id,
                "match_date": min(day for _partition, day in maps_of_match[match_id]).isoformat(),
                "map_partitions": sorted(partition for partition, _day in maps_of_match[match_id]),
                "blocking_steam_ids": sorted({player["steam_id_64"] for player in players}),
            }
            for match_id, players in sorted(blocking_of_match.items())
        ],
        "held_match_count": len(blocking_of_match),
        "held_map_count": len(judgement.deferral.rejected_maps),
        "held_dates": sorted({day.isoformat() for _match, _partition, day in judgement.deferral.rejected_maps}),
        "blocking_ids": [
            {
                "steam_id_64": steam_id,
                "names": sorted(entry["names"]),
                "reasons": sorted(entry["reasons"]),
                "waiting_matches": len(entry["matches"]),
            }
            for steam_id, entry in sorted(waiting.items(), key=lambda item: (-len(item[1]["matches"]), item[0]))
        ],
        "unfilled_maps": list(judgement.unfilled_maps),
        # What the tables lacked before this run: an apply adds them.
        "new_rows": {
            DEFERRED_MATCH_MAPS_TABLE: len(judgement.new_deferred_rows),
            REJECTED_MAPS_TABLE: len(judgement.new_rejected_rows),
        },
    }


def mark_held_matches(
    con: Any,
    repository: Any,
    config: PipelineConfig,
    silver_root: str,
    date_from: date,
    date_to: date,
    *,
    apply: bool,
    storage_options: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """Judge the silver maps under ``silver_root`` dated in the range and, with ``apply``, mark the held ones.

    ``repository`` answers as the identity repository does (``load_match_contexts``, ``resolve_many``,
    ``load_do_not_map_entries``); nothing is stored through it. Returns the report. Everything is judged before
    the first write, so a failure of the repository leaves the tables as they are.
    """
    if date_from > date_to:
        raise ValueError(f"invalid date range: {date_from.isoformat()} is after {date_to.isoformat()}")
    silver = _SilverRange(con, silver_root, date_from, date_to, storage_options)
    judgement = _judge(silver, repository, config)
    if apply:
        _apply(silver, judgement)
    return {
        "applied": apply,
        "match_date_from": date_from.isoformat(),
        "match_date_to": date_to.isoformat(),
        **_report(judgement),
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Mark the held matches among the maps silver already holds (a dry run without --apply)."
    )
    parser.add_argument("--match-date-from", type=date.fromisoformat, required=True, help="First match_date")
    parser.add_argument("--match-date-to", type=date.fromisoformat, required=True, help="Last match_date")
    parser.add_argument(
        "--output",
        default=None,
        help="Silver prefix to judge and mark (default: s3://$OVH_S3_BUCKET/silver)",
    )
    parser.add_argument("--apply", action="store_true", help="Add the rows; without it nothing is written")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="Silver pipeline config (yaml)")
    parser.add_argument("--duckdb-threads", type=int, default=4, help="DuckDB thread count.")
    parser.add_argument("--duckdb-memory-limit", default=None, help="Optional DuckDB memory limit, e.g. '8GB'.")
    parser.add_argument("--duckdb-temp-directory", default=None, help="Optional DuckDB temp spill directory.")
    return parser


def _load_duckdb_runner() -> Any:
    """Import the runner through the package-qualified name, as ``window_selection`` does.

    The silver image runs ``python -m pipeline.held_match_marking`` from ``/opt/silver``, where ``pipeline`` is the
    top-level package and the runner's ``from ..enum_mappings`` imports fail.
    """
    silver_dir = Path(__file__).resolve().parent.parent
    for entry in (str(silver_dir.parent), str(silver_dir)):
        if entry not in sys.path:
            sys.path.insert(0, entry)
    return importlib.import_module(f"{silver_dir.name}.pipeline.duckdb_runner")


def _configuration_error(message: str) -> int:
    print(f"ERROR: {message}", file=sys.stderr)
    return CONFIGURATION_EXIT_CODE


def main(argv: Optional[List[str]] = None, *, environ: Optional[Mapping[str, str]] = None) -> int:
    """Print the report. ``environ`` (default: the process environment) carries the ``OVH_S3_*`` contract.

    The identity database DSN is read as the silver run reads it (``build_identity_repository``).
    """
    args = build_argument_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    try:
        settings = LakeSettings.from_environment(environ)
    except LakeSettingsError as exc:
        # The message names the variable, never a value.
        return _configuration_error(f"lake settings are not configured: {exc}")
    config = load_config(args.config)
    if config.identity_resolution.defer_unresolved_matches is not True:
        return _configuration_error("marking needs identity_resolution.defer_unresolved_matches: true")
    repository, stats = identity_resolution.build_identity_repository(config, read_only=True)
    if repository is None:
        # The reason names a variable or a module, never a DSN.
        return _configuration_error(f"marking needs the identity repository: {stats.get('reason')}")

    runner = _load_duckdb_runner()
    silver_root = args.output or scan_path(settings, runner.SILVER_PREFIX)
    con = runner.create_duckdb_connection(
        settings,
        threads=args.duckdb_threads,
        memory_limit=args.duckdb_memory_limit,
        temp_directory=args.duckdb_temp_directory,
    )
    report = mark_held_matches(
        con,
        repository,
        config,
        silver_root,
        args.match_date_from,
        args.match_date_to,
        apply=args.apply,
        # The same delta-rs options the pipelines use (no unsafe rename).
        storage_options=lake_storage_options(settings, allow_unsafe_rename=False),
    )
    logger.info(
        "Held match marking (%s): %d held match(es), %d map(s), %d blocking Steam ID(s), %d map(s) to rebuild",
        "applied" if args.apply else "dry run",
        report["held_match_count"],
        report["held_map_count"],
        len(report["blocking_ids"]),
        len(report["unfilled_maps"]),
    )
    print(MARKING_OUTPUT_PREFIX + json.dumps(report), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
