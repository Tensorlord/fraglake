"""The read-only HTTP API over the published match-winner tables (spec "API").

Every route requires the ``x-api-key`` header: the check is an application-wide dependency, so a route added later
gets it too, and the generated documentation routes (``/docs``, ``/redoc``, ``/openapi.json``) are switched off so that
nothing answers without the key.  Every route is a ``GET``; the database is read through a read-only role in read-only
transactions.

Status codes: 401 wrong or missing key; 404 unknown match or team; 422 invalid dates, ids or range; 503 database
unreachable or nothing published yet.
"""
from __future__ import annotations

import hmac
from datetime import date
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse

from .config import ApiSecrets
from .published_predictions import DatabaseUnavailable, MatchRows, PublishedPredictions

API_KEY_HEADER = "x-api-key"
# Longest /predictions/history window in days (both ends included); bounds one response.
MAX_HISTORY_DAYS = 366
NOTHING_PUBLISHED = "nothing has been published yet"


def create_app(secrets: ApiSecrets, predictions: PublishedPredictions) -> FastAPI:
    expected_key = secrets.api_key.reveal().encode("utf-8")

    def require_api_key(request: Request) -> None:
        sent = request.headers.get(API_KEY_HEADER)
        if sent is None or not hmac.compare_digest(sent.encode("utf-8"), expected_key):
            raise HTTPException(status_code=401, detail="missing or wrong API key")

    app = FastAPI(title="Match predictions API", docs_url=None, redoc_url=None, openapi_url=None,
                  dependencies=[Depends(require_api_key)])

    @app.exception_handler(DatabaseUnavailable)
    async def database_unavailable(_request: Request, error: DatabaseUnavailable) -> JSONResponse:
        return JSONResponse(status_code=503, content={"detail": str(error)})

    @app.get("/health")
    def health() -> dict[str, Any]:
        publication = predictions.publication()
        if publication is None:
            raise HTTPException(status_code=503, detail=NOTHING_PUBLISHED)
        return {"publication": publication}

    @app.get("/matches/upcoming")
    def upcoming_matches() -> dict[str, Any]:
        publication, matches = predictions.upcoming()
        if publication is None:
            raise HTTPException(status_code=503, detail=NOTHING_PUBLISHED)
        return {"publication": publication, "matches": [_match(rows) for rows in matches]}

    @app.get("/matches/{hltv_match_id}")
    def match(hltv_match_id: Annotated[int, Path(gt=0)]) -> dict[str, Any]:
        found = predictions.match(hltv_match_id)
        if found is None:
            raise HTTPException(status_code=404, detail=f"no prediction for match {hltv_match_id}")
        latest, history = found
        return {"hltv_match_id": hltv_match_id, "latest": [_match(rows) for rows in latest],
                "history": [_match(rows) for rows in history]}

    @app.get("/predictions/history")
    def prediction_history(
        first_day: Annotated[date, Query(alias="from")],
        last_day: Annotated[date, Query(alias="to")],
        predictor: Annotated[str | None, Query(min_length=1)] = None,
    ) -> dict[str, Any]:
        if first_day > last_day:
            raise HTTPException(status_code=422, detail="'from' is after 'to'")
        if (last_day - first_day).days + 1 > MAX_HISTORY_DAYS:
            raise HTTPException(status_code=422, detail=f"the window is longer than {MAX_HISTORY_DAYS} days")
        matches = predictions.history(first_day, last_day, predictor)
        return {"from": first_day, "to": last_day, "predictor": predictor,
                "matches": [_match(rows) for rows in matches]}

    @app.get("/teams/{team_hltv_id}/rating")
    def team_rating(team_hltv_id: Annotated[int, Path(gt=0)],
                    day: Annotated[date | None, Query(alias="date")] = None) -> dict[str, Any]:
        found = predictions.team_rating(team_hltv_id, day)
        if found is None:
            raise HTTPException(status_code=404, detail=f"no rating for team {team_hltv_id}")
        return {"team_hltv_id": team_hltv_id, "rating": found.rating, "map_offsets": found.map_offsets}

    return app


def _match(rows: MatchRows) -> dict[str, Any]:
    return {"hltv_match_id": rows.hltv_match_id, "as_of_day": rows.as_of_day, "series": rows.series,
            "maps": rows.maps}
