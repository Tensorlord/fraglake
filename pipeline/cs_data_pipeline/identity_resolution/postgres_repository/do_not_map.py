"""The do-not-map list: Steam ids declared not to be an HLTV player.

A person adds an entry for an identity that is never to be mapped, such as a coach
or an observer. An entry is switched off, not deleted; adding it again switches it
on with the new values and keeps ``created_at``. A new declaration that names no
HLTV person keeps the stored ``hltv_person_id``.
"""

from __future__ import annotations

from typing import Sequence

from ..models import DoNotMapEntry
from ._common import _CollaboratorBase, _close_if_needed, _cursor, _rollback
from ._sql import (
    ACTIVE_DO_NOT_MAP_SQL,
    DEACTIVATE_DO_NOT_MAP_SQL,
    UPSERT_DO_NOT_MAP_SQL,
)
from .context import _rows_to_dicts


class DoNotMapList(_CollaboratorBase):
    """Read and write ``player_do_not_map``."""

    def load_active(self, steam_ids: Sequence[str]) -> dict[str, DoNotMapEntry]:
        """Return the active entries of ``steam_ids``, by Steam id."""

        wanted = sorted({str(steam_id) for steam_id in steam_ids if steam_id})
        if not wanted:
            return {}

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                cur.execute(ACTIVE_DO_NOT_MAP_SQL, (wanted,))
                stored = _rows_to_dicts(cur, cur.fetchall())
        finally:
            _close_if_needed(conn, should_close)
        return {row["steam_id_64"]: DoNotMapEntry(**row) for row in stored}

    def add(self, entry: DoNotMapEntry) -> None:
        """Store ``entry`` as the active entry of its Steam id."""

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                cur.execute(
                    UPSERT_DO_NOT_MAP_SQL,
                    (
                        entry.steam_id_64,
                        entry.hltv_person_id,
                        entry.entity_type,
                        entry.reason,
                        entry.author,
                    ),
                )
            conn.commit()
        except Exception:
            _rollback(conn)
            raise
        finally:
            _close_if_needed(conn, should_close)

    def deactivate(self, steam_id_64: str) -> bool:
        """Switch off the entry of a Steam id; False when it has no active one."""

        conn, should_close = self._connect()
        try:
            with _cursor(conn) as cur:
                cur.execute(DEACTIVATE_DO_NOT_MAP_SQL, (steam_id_64,))
                deactivated = cur.fetchone() is not None
            conn.commit()
            return deactivated
        except Exception:
            _rollback(conn)
            raise
        finally:
            _close_if_needed(conn, should_close)
