"""Deterministic as-of join of history features onto matches.

For every ``left`` row (a match, seen from one team or player) take the latest ``right`` row of the same entity
(``by`` columns) that happened on an EARLIER CALENDAR DAY, and copy its ``feature_columns`` over.

Same-day rule (decision 2026-12-09)
-----------------------------------
The rule is *strictly before the day*: a row sees only rows whose calendar day is earlier than its own.  Rows of
the same day never feed each other, whatever their start times.  Two matches of one team on one day therefore get
the same features: both see the last row of the previous day (that team's last match of an earlier day), neither
sees the other.  The start time does not decide visibility; it only orders rows.

Determinism
-----------
"The last row" must not depend on the order the rows arrive in.  Both sides are sorted stably by
``(day, time_column, key_column, *by)``; ``time_column`` missing values sort last.  Among the rows of the latest
earlier day the last one in that order wins, so a start-time tie is resolved by the larger key.  The result is
returned in that same order on a fresh ``RangeIndex``, so any permutation of the input rows gives an identical
frame.  Keys must identify a row: ``(by, key_column)`` has to be unique on the right side, otherwise "the last row"
is not defined and ``ValueError`` is raised.  Missing day or key values raise as well.

Why not ``pandas.merge_asof`` alone: with the default unstable sort on the date, same-day ties made the picked row
(and with it rest days, form and roster change) differ between runs.  The right side is first reduced to its last
row per ``(by, day)`` by the explicit sort above, so ``merge_asof`` only ever sees unique ``(by, day)`` rows.

Feature and key columns are arguments; nothing here knows the feature meaning.
"""
from __future__ import annotations

from typing import Sequence

import pandas as pd

__all__ = ["asof_join"]

_DAY = "__asof_day__"


def _prepare(frame: pd.DataFrame, *, by: list[str], day_column: str, time_column: str, key_column: str,
             side: str) -> pd.DataFrame:
    needed = [*by, day_column, time_column, key_column]
    missing = [c for c in needed if c not in frame.columns]
    if missing:
        raise ValueError(f"{side} is missing columns {missing}")
    for column in (*by, day_column, key_column):
        if frame[column].isna().any():
            raise ValueError(f"{side} column {column!r} has missing values")
    out = frame.copy()
    out[_DAY] = pd.to_datetime(out[day_column]).dt.normalize()
    return out.sort_values([_DAY, time_column, key_column, *by], kind="stable", na_position="last",
                           ignore_index=True)


def asof_join(left: pd.DataFrame, right: pd.DataFrame, *, by: Sequence[str], feature_columns: Sequence[str],
              day_column: str = "date", time_column: str = "start_time", key_column: str = "match_key",
              suffix: str = "") -> pd.DataFrame:
    """Join to each ``left`` row the last ``right`` row of the same ``by`` entity from a strictly earlier day.

    ``by`` are the entity columns present on both sides (team id, player id, ...).  ``feature_columns`` are columns
    of ``right`` copied to the output as ``<name><suffix>``; ``right``'s own day column can be one of them (use a
    suffix) to get the day of the picked row.  ``day_column``, ``time_column`` and ``key_column`` exist on both
    sides: calendar day (any datetime-like; the time of day is dropped), match start (sortable) and match key.

    Returns every ``left`` row, sorted by ``(day, time, key, *by)`` on a fresh index, with the feature columns
    filled from the picked row, or missing when the entity has no earlier-day row.  See the module docstring for
    the same-day rule.
    """
    by_columns = list(by)
    features = list(feature_columns)
    if not by_columns:
        raise ValueError("by must name at least one column")
    if not features:
        raise ValueError("feature_columns must name at least one column")
    names = {column: f"{column}{suffix}" for column in features}
    clash = sorted(set(names.values()) & set(left.columns))
    if clash:
        raise ValueError(f"feature output columns {clash} already exist on the left side; use a suffix")
    absent = [c for c in features if c not in right.columns]
    if absent:
        raise ValueError(f"right is missing feature columns {absent}")

    left_sorted = _prepare(left, by=by_columns, day_column=day_column, time_column=time_column,
                           key_column=key_column, side="left")
    right_sorted = _prepare(right, by=by_columns, day_column=day_column, time_column=time_column,
                            key_column=key_column, side="right")
    if right_sorted.duplicated([*by_columns, key_column]).any():
        raise ValueError(f"right has several rows for one ({', '.join(by_columns)}, {key_column}); "
                         "the last row of a day would be undefined")

    # Last row of each (by, day) in the explicit order; merge_asof then sees unique (by, day) rows.
    last_per_day = right_sorted.groupby([*by_columns, _DAY], sort=False).tail(1)
    picked = last_per_day[[_DAY, *by_columns, *features]].rename(columns=names)
    # merge_asof wants both sides sorted by the "on" column; the left order (day first) already is.
    joined = pd.merge_asof(left_sorted, picked, on=_DAY, by=by_columns, direction="backward",
                           allow_exact_matches=False)
    return joined.drop(columns=_DAY)
