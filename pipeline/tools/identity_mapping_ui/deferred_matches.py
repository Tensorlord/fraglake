"""Matches held until their players have an identity, as the silver run records them in the lake.

A held match is published and marked; these tables say what it waits for.

``deferred_match_maps`` holds what blocks now (one row per map with a blocking ID),
``deferred_match_history`` one record per match and holding period. The silver run writes both; this
module only reads them, at ``s3://<bucket>/<silver prefix>/`` of the shared ``OVH_S3_*`` lake
settings, and arranges them for review.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date
from typing import Any, Mapping, Sequence

DEFERRED_MATCH_MAPS_TABLE = "deferred_match_maps"
DEFERRED_MATCH_HISTORY_TABLE = "deferred_match_history"

# The silver prefix inside the lake bucket, as the gold sources read it: ``silver`` unless a scratch
# copy is reviewed.
SILVER_PREFIX_ENV_VAR = "SILVER_PREFIX"
LIVE_SILVER_PREFIX = "silver"

WAITING_STATE = "waiting"
RELEASED_STATE = "released"


class DeferredMatchReadError(RuntimeError):
    """The lake tables could not be read. The message holds no credential."""


@dataclass(frozen=True)
class DeferredMatchTables:
    location: str
    map_rows: list[dict[str, Any]]
    history: list[dict[str, Any]]


@dataclass(frozen=True)
class BlockingId:
    """One blocking Steam ID with the matches that wait for it, oldest first."""

    steam_id_64: str
    names: tuple[str, ...]
    reasons: tuple[str, ...]
    matches: tuple[tuple[date, int], ...]

    @property
    def matches_waiting(self) -> int:
        return len(self.matches)

    @property
    def match_dates(self) -> tuple[date, ...]:
        return tuple(sorted({day for day, _ in self.matches}))


def load_deferred_match_tables(
    environ: Mapping[str, str] | None = None,
) -> DeferredMatchTables:
    """Read both tables. A table that does not exist yet is empty: nothing was ever held.

    Raises ``LakeSettingsError``, which names the missing variables, when the lake settings are
    incomplete, and ``DeferredMatchReadError`` when a table cannot be read.
    """
    from cs_platform_common.lake_access import LakeSettings, storage_options

    settings = LakeSettings.from_environment(environ)
    location = f"s3://{settings.bucket}/{_silver_prefix(environ)}"
    options = storage_options(settings, allow_unsafe_rename=False)
    try:
        map_rows = read_delta_rows(f"{location}/{DEFERRED_MATCH_MAPS_TABLE}", options)
        history = read_delta_rows(f"{location}/{DEFERRED_MATCH_HISTORY_TABLE}", options)
    except Exception as exc:
        message = str(exc)
        for secret in (settings.access_key_id, settings.secret_access_key):
            message = message.replace(secret.reveal(), "***")
        # ``from None``: the original exception must not travel with this one.
        raise DeferredMatchReadError(f"Cannot read {location}: {message}") from None
    return DeferredMatchTables(location=location, map_rows=map_rows, history=history)


def read_delta_rows(
    table_path: str, storage_options: Mapping[str, str] | None = None
) -> list[dict[str, Any]]:
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    try:
        table = DeltaTable(table_path, storage_options=storage_options)
    except TableNotFoundError:
        return []
    return table.to_pyarrow_table().to_pylist()


def group_blocking_ids(map_rows: Sequence[Mapping[str, Any]]) -> list[BlockingId]:
    """One entry per blocking Steam ID, most matches waiting first, then by Steam ID."""
    names: dict[str, set[str]] = {}
    reasons: dict[str, set[str]] = {}
    matches: dict[str, dict[int, date]] = {}
    for row in map_rows:
        for player in row["blocking_players"] or ():
            steam_id = str(player["steam_id_64"])
            names.setdefault(steam_id, set()).update(player["names"] or ())
            reasons.setdefault(steam_id, set()).add(player["reason"])
            matches.setdefault(steam_id, {})[row["match_id"]] = row["match_date"]
    entries = [
        BlockingId(
            steam_id_64=steam_id,
            names=tuple(sorted(names[steam_id])),
            reasons=tuple(sorted(reasons[steam_id])),
            matches=tuple(sorted((day, match_id) for match_id, day in waiting.items())),
        )
        for steam_id, waiting in matches.items()
    ]
    return sorted(entries, key=lambda entry: (-entry.matches_waiting, entry.steam_id_64))


def held_match_rows(history: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """One row per match of the history, showing its latest holding period.

    Waiting matches come first, then released ones; each group by match date, newest first.
    """
    periods: dict[int, list[Mapping[str, Any]]] = {}
    for record in history:
        periods.setdefault(record["match_id"], []).append(record)
    rows = []
    for match_id, records in periods.items():
        latest = max(records, key=lambda r: (r["released_at"] is None, r["held_since"]))
        rows.append(
            {
                "match_id": match_id,
                "match_date": latest["match_date"],
                "state": WAITING_STATE if latest["released_at"] is None else RELEASED_STATE,
                "rejection_reasons": ", ".join(latest["rejection_reasons"] or ()),
                "map_partitions": ", ".join(str(p) for p in latest["map_partitions"] or ()),
                "blocking_players": "; ".join(
                    _blocking_player_text(player) for player in latest["blocking_players"] or ()
                ),
                "held_since": latest["held_since"],
                "released_at": latest["released_at"],
                "holding_periods": len(records),
            }
        )
    return sorted(
        rows,
        key=lambda row: (
            row["state"] != WAITING_STATE,
            -row["match_date"].toordinal(),
            row["match_id"],
        ),
    )


def _blocking_player_text(player: Mapping[str, Any]) -> str:
    names = ", ".join(player["names"] or ())
    label = f"{player['steam_id_64']} ({names})" if names else str(player["steam_id_64"])
    return f"{label}: {player['reason']}"


def _silver_prefix(environ: Mapping[str, str] | None) -> str:
    value = (os.environ if environ is None else environ).get(SILVER_PREFIX_ENV_VAR, "")
    return value.strip().strip("/") or LIVE_SILVER_PREFIX
