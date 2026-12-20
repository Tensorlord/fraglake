"""Publication-shaped Arrow tables of a run (column lists: ``publication.TABLES``).

- ``rating_tables``: the Bradley-Terry history of the as-of days; offsets of the named maps only
  (``rating.offset_maps``; the shared label of all other maps is a fitting device, not a map).
- ``prediction_tables``: scored rows (``scoring.score``) joined with their fixture: start time, best-of, event,
  teams and names (``dim_teams``), expected lineups, flags, whether it was played and its outcome.
- ``carry_forward``: rows of a previous stored table that a run keeps (days before the first day it recomputes).

Rows are sorted by the table's primary key, so equal content gives equal bytes.
"""
from __future__ import annotations

from collections.abc import Sequence
from datetime import date

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from team_rating import RatingHistory

from .model import FALLBACK_FLAG
from .publication import (MAP_WINNER_PREDICTIONS, MATCH_WINNER_PREDICTIONS, TEAM_MAP_OFFSET_HISTORY,
                          TEAM_RATING_HISTORY, TableDefinition)

_DAY_COLUMN = {TEAM_RATING_HISTORY.name: "day", TEAM_MAP_OFFSET_HISTORY.name: "day",
               MATCH_WINNER_PREDICTIONS.name: "as_of_day", MAP_WINNER_PREDICTIONS.name: "as_of_day"}


def _dates(values: pd.Series) -> pa.Array:
    return pa.array(pd.to_datetime(values).dt.date.tolist(), pa.date32())


def _ints(values: pd.Series, arrow_type: pa.DataType = pa.int64()) -> pa.Array:
    return pa.array([None if pd.isna(v) else int(v) for v in values], arrow_type)


def _floats(values: pd.Series | np.ndarray) -> pa.Array:
    return pa.array(np.asarray(values, float), pa.float64(), from_pandas=True)


def _texts(values: pd.Series) -> pa.Array:
    return pa.array([None if v is None or (isinstance(v, float) and np.isnan(v)) else str(v) for v in values],
                    pa.string())


def _bools(values: pd.Series | np.ndarray) -> pa.Array:
    return pa.array([bool(v) for v in values], pa.bool_())


def _outcomes(played: pd.Series, won: pd.Series) -> pa.Array:
    return pa.array([None if not p or pd.isna(w) else bool(w == 1.0) for p, w in zip(played, won)], pa.bool_())


def sort_table(table: pa.Table, definition: TableDefinition) -> pa.Table:
    ordered = table.select(list(definition.column_names))
    return ordered.sort_by([(name, "ascending") for name in definition.primary_key])


def empty_table(definition: TableDefinition, like: pa.Table) -> pa.Table:
    return like.schema.empty_table().select(list(definition.column_names))


def rating_tables(ratings: RatingHistory, offset_maps: Sequence[str], rating_hash: str) -> tuple[pa.Table, pa.Table]:
    r = ratings.ratings
    rating = pa.table({"day": _dates(r["day"]), "team_hltv_id": _ints(r["team"]), "rating": _floats(r["rating"]),
                       "var": _floats(r["var"]), "n_eff": _floats(r["n_eff"]),
                       "model_config_hash": pa.array([rating_hash] * len(r), pa.string())})
    o = ratings.offsets
    o = o[o["map"].isin(list(offset_maps))] if len(o) else o
    offsets = pa.table({"day": _dates(o["day"]) if len(o) else pa.array([], pa.date32()),
                        "team_hltv_id": _ints(o["team"]) if len(o) else pa.array([], pa.int64()),
                        "map_name": _texts(o["map"]) if len(o) else pa.array([], pa.string()),
                        "map_offset": _floats(o["offset"]) if len(o) else pa.array([], pa.float64())})
    return sort_table(rating, TEAM_RATING_HISTORY), sort_table(offsets, TEAM_MAP_OFFSET_HISTORY)


def _lineups(values: pd.Series) -> pa.Array:
    return pa.array([list(v) if isinstance(v, (tuple, list)) else None for v in values], pa.list_(pa.int64()))


def prediction_tables(match_rows: pd.DataFrame, map_rows: pd.DataFrame, match: pd.DataFrame, maps: pd.DataFrame,
                      team_names: pd.DataFrame) -> tuple[pa.Table, pa.Table]:
    """``match_rows``/``map_rows`` from ``scoring.score``; ``match``/``maps`` the design frames they came from."""
    names = dict(zip(team_names.hltv_team_id.astype("int64"), team_names.team_name))
    info = match[["as_of", "hltv_match_id", "start_time", "best_of", "event_name", "team1_hltv_id", "team2_hltv_id",
                  "lineup1", "lineup2", "roster_differs1", "roster_differs2", "unranked1", "unranked2", "played",
                  "team1_won"]]
    m = match_rows.merge(info, on=["as_of", "hltv_match_id"], how="left", validate="many_to_one")
    start = pd.to_datetime(m.start_time)
    start = start.dt.tz_localize("UTC") if start.dt.tz is None else start.dt.tz_convert("UTC")
    differs = (m.roster_differs1.astype("boolean").fillna(False) | m.roster_differs2.astype("boolean").fillna(False))
    match_table = pa.table({
        "as_of_day": _dates(m.as_of), "hltv_match_id": _ints(m.hltv_match_id), "predictor": _texts(m.predictor),
        "model_content_id": _texts(m.model_content_id),
        "match_start_time": pa.array(start.tolist(), pa.timestamp("us", tz="UTC"), from_pandas=True),
        "best_of": _ints(m.best_of), "event_name": _texts(m.event_name),
        "team1_hltv_id": _ints(m.team1_hltv_id), "team2_hltv_id": _ints(m.team2_hltv_id),
        "team1_name": _texts(m.team1_hltv_id.map(lambda t: None if pd.isna(t) else names.get(int(t)))),
        "team2_name": _texts(m.team2_hltv_id.map(lambda t: None if pd.isna(t) else names.get(int(t)))),
        "p_team1_win": _floats(m.p_team1_win), "status": _texts(m.status), "reason": _texts(m.reason),
        "lineup_differs_from_roster": _bools(differs.to_numpy(bool)),
        "series_fallback_b4": _bools(m[FALLBACK_FLAG].to_numpy(bool)),
        "team1_unranked": _bools(m.unranked1.fillna(0).to_numpy() == 1),
        "team2_unranked": _bools(m.unranked2.fillna(0).to_numpy() == 1),
        "team1_lineup_hltv_ids": _lineups(m.lineup1), "team2_lineup_hltv_ids": _lineups(m.lineup2),
        "played": _bools(m.played.to_numpy(bool)), "team1_won": _outcomes(m.played, m.team1_won)})

    p = map_rows.merge(maps[["as_of", "hltv_match_id", "map_name", "in_active_pool", "played", "team1_won"]],
                       on=["as_of", "hltv_match_id", "map_name"], how="left", validate="many_to_one")
    map_table = pa.table({
        "as_of_day": _dates(p.as_of), "hltv_match_id": _ints(p.hltv_match_id), "map_name": _texts(p.map_name),
        "predictor": _texts(p.predictor), "model_content_id": _texts(p.model_content_id),
        "in_active_pool": _bools(p.in_active_pool.to_numpy(bool)), "p_team1_win": _floats(p.p_team1_win),
        "status": _texts(p.status), "reason": _texts(p.reason), "played": _bools(p.played.to_numpy(bool)),
        "team1_won": _outcomes(p.played, p.team1_won)})
    return sort_table(match_table, MATCH_WINNER_PREDICTIONS), sort_table(map_table, MAP_WINNER_PREDICTIONS)


def carry_forward(previous: pa.Table | None, new: pa.Table, definition: TableDefinition,
                  first_new_day: date | None) -> pa.Table:
    """``new`` plus the rows of ``previous`` dated before ``first_new_day`` (all of them when it is None)."""
    if previous is None:
        return sort_table(new, definition)
    kept = previous.select(list(definition.column_names))
    if first_new_day is not None:
        kept = kept.filter(pc.less(kept[_DAY_COLUMN[definition.name]], pa.scalar(first_new_day, pa.date32())))
    kept = kept.cast(new.schema) if len(kept) else new.schema.empty_table()
    return sort_table(pa.concat_tables([kept, new]), definition)
