"""Lookups of the SteamID authority by player name, with and without the clan.

The steam id repair takes the id of a row from the authority table (``player_states`` or
``economy_events``, ``DISTINCT`` over match, map, date, player name, clan and id). These queries
are the one definition of the four lookups: a pipeline materialises them as temp tables for a day,
or puts them into the CTEs of its transform.

* ``unique_lookup`` / ``ambiguous_lookup``: keyed by name and clan, for a row that carries both.
  Authority rows without a clan have no such key.
* ``unique_name_steam`` / ``ambiguous_name_steam``: keyed by name alone, for a player column without
  a clan column (the assister of a kill). Every authority row with a name counts, also one without
  a clan.

A key with one id is in the unique lookup, a key with several ids in the ambiguous one.
"""

from __future__ import annotations

from typing import Dict

_NAME_KEY = ("match_id", "map_partition", "match_date", "player_name")
_NAME_AND_CLAN_KEY = (*_NAME_KEY, "clan_name")


def lookup_queries(authority_relation: str) -> Dict[str, str]:
    """The query of each lookup over ``authority_relation``, by lookup name."""

    def query(key: tuple, value_sql: str, id_count: str) -> str:
        columns = ",\n    ".join(key)
        present = "\n  AND ".join(f"{column} IS NOT NULL" for column in key)
        return f"""
SELECT
    {columns},
    {value_sql}
FROM {authority_relation}
WHERE {present}
  AND steam_id_64 IS NOT NULL
  AND steam_id_64 > 0
GROUP BY {", ".join(key)}
HAVING COUNT(DISTINCT steam_id_64) {id_count}
""".strip()

    return {
        "unique_lookup": query(_NAME_AND_CLAN_KEY, "MAX(steam_id_64) AS steam_id_64", "= 1"),
        "ambiguous_lookup": query(_NAME_AND_CLAN_KEY, "TRUE AS _authoritative_ambiguous", "<> 1"),
        "unique_name_steam": query(_NAME_KEY, "MAX(steam_id_64) AS steam_id_64", "= 1"),
        "ambiguous_name_steam": query(_NAME_KEY, "TRUE AS _name_steam_ambiguous", "<> 1"),
    }
