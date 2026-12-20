"""Order of two observations of an identity, as SQL expressions.

An observation is one resolved map, ``(match_id, map_partition)``. Observations are
ordered by the match date (``dim_matches.match_datetime``), then match id, then map
partition. HLTV gives out match ids when a match is announced, so an id alone does
not say which match was played later, and the time of a run says nothing either: a
rerun resolves old matches today.

Arguments are column prefixes of a ``_match_id`` / ``_map_partition`` pair, for
example ``EXCLUDED.last_seen``.
"""

from __future__ import annotations

from ._common import METADATA_SCHEMA


def replaces_stored_sql(incoming: str, stored: str, stored_written_at: str) -> str:
    """True when the incoming observation may replace state taken from ``stored``.

    That is the case for the same observation resolved again and for a newer one. An
    incoming match without a date is never known to be newer. When the stored
    observation has no date (not recorded, or its match is not in ``dim_matches``),
    it was played before the state was written, so only a match played after
    ``stored_written_at`` is newer.
    """

    return f"""CASE
        WHEN {same_observation_sql(incoming, stored)} THEN TRUE
        WHEN {_match_date_sql(incoming)} IS NULL THEN FALSE
        WHEN {_match_date_sql(stored)} IS NULL
            THEN {_match_date_sql(incoming)} > ({stored_written_at} AT TIME ZONE 'UTC')
        ELSE {_order_key_sql(incoming)} > {_order_key_sql(stored)}
    END"""


def precedes_stored_sql(incoming: str, stored: str) -> str:
    """True when the incoming observation is known to be older than ``stored``, or
    when no observation is stored."""

    return f"""CASE
        WHEN {stored}_match_id IS NULL THEN TRUE
        ELSE COALESCE({_order_key_sql(incoming)} < {_order_key_sql(stored)}, FALSE)
    END"""


def same_observation_sql(incoming: str, stored: str) -> str:
    """True when both name the same map of the same match (NULL when one is missing)."""

    return (
        f"({incoming}_match_id = {stored}_match_id "
        f"AND {_map_sql(incoming)} = {_map_sql(stored)})"
    )


def newest_first_sql(prefix: str) -> str:
    """``ORDER BY`` terms that put the newest observation first.

    A match without a date is never known to be newer, so it comes last.
    """

    return (
        f"{_match_date_sql(prefix)} DESC NULLS LAST, "
        f"{prefix}_match_id DESC, {_map_sql(prefix)} DESC"
    )


def earliest_first_sql(prefix: str) -> str:
    """``ORDER BY`` terms that put the earliest observation first.

    A match without a date is never known to be older, so it comes last.
    """

    return (
        f"{_match_date_sql(prefix)} ASC NULLS LAST, "
        f"{prefix}_match_id ASC, {_map_sql(prefix)} ASC"
    )


def _order_key_sql(prefix: str) -> str:
    return f"({_match_date_sql(prefix)}, {prefix}_match_id, {_map_sql(prefix)})"


def _match_date_sql(prefix: str) -> str:
    return (
        f"(SELECT m.match_datetime FROM {METADATA_SCHEMA}.dim_matches m "
        f"WHERE m.hltv_match_id = {prefix}_match_id)"
    )


def _map_sql(prefix: str) -> str:
    # A single-map demo is map 0 in bronze (the parser path passes it as NULL) and
    # map 1 in silver.
    return f"COALESCE(NULLIF({prefix}_map_partition, 0), 1)"
