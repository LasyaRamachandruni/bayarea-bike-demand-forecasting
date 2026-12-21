"""Forecast API, served from a bundle (see bundle.py).

    GET /v1/forecast/{station_id}?day=   hourly departures, arrivals, net flow
    GET /v1/at-risk?day=&region=&limit=  stations expected to lose the most bikes
    GET /v1/stations?region=
    GET /v1/model                        what's being served, and its lineage
    GET /healthz                         liveness: the process is up
    GET /readyz                          readiness: the bundle is loaded
    GET /metrics                         Prometheus

Settings (environment):
    BUNDLE_DIR          the bundle folder (default ./data/serving)
    API_KEYS            comma-separated keys; if set, /v1 needs X-API-Key
    MAX_BUNDLE_AGE_DAYS data older than this is reported as stale (default 45)

    uvicorn bikedemand.api:app
"""

from __future__ import annotations

import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date
from typing import Annotated, Literal

import pandas as pd
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

from . import logs
from .bundle import Bundle
from .forecast import at_risk

log = logging.getLogger("bikedemand.api")
Region = Literal["san_francisco", "east_bay", "san_jose"]
REGION_CODE = {"san_francisco": 0, "east_bay": 1, "san_jose": 2}

REQUESTS = Counter("api_requests_total", "Requests", ["route", "status"])
LATENCY = Histogram("api_request_seconds", "Request latency", ["route"],
                    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5))
FORECASTS = Counter("api_forecasts_total", "Forecasts served", ["source"])  # precomputed or on_demand
BUNDLE_INFO = Gauge("api_bundle_info", "The bundle being served (value is always 1)",
                    ["departures_version", "arrivals_version", "data_last_day", "git_sha"])
BUNDLE_AGE = Gauge("api_bundle_data_age_days", "Days since the last day of data in the bundle")


# ---- response schemas (they are also the OpenAPI docs at /docs) ----

class Hour(BaseModel):
    hour: str = Field(examples=["08:00"])
    departures: float
    arrivals: float
    net_flow: float = Field(description="arrivals - departures")
    cumulative_net_flow: float = Field(description="running net flow since midnight; negative = losing bikes")
    actual_departures: float | None = Field(None, description="known only for past days")
    actual_arrivals: float | None = None


class Forecast(BaseModel):
    station_id: str
    station_name: str
    day: date
    precomputed: bool
    model_versions: dict[str, str]
    total_departures: float
    total_arrivals: float
    hours: list[Hour]


class AtRiskStation(BaseModel):
    station_id: str
    station_name: str
    region: str
    lowest_cumulative_net_flow: float
    lowest_at: str
    departures: float
    arrivals: float


class AtRisk(BaseModel):
    day: date
    region: Region | None
    precomputed: bool
    model_versions: dict[str, str]
    stations: list[AtRiskStation]


class Station(BaseModel):
    station_id: str
    station_name: str
    region: str
    lat: float
    lng: float


def create_app(bundle_dir: str | None = None) -> FastAPI:
    logs.setup()
    state: dict = {}
    keys = {k.strip() for k in os.environ.get("API_KEYS", "").split(",") if k.strip()}
    max_age = int(os.environ.get("MAX_BUNDLE_AGE_DAYS", "45"))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        path = bundle_dir or os.environ.get("BUNDLE_DIR") or "data/serving"
        b = Bundle.load(path)
        state["bundle"] = b
        m = b.manifest
        BUNDLE_INFO.labels(m["models"]["departures"]["version"], m["models"]["arrivals"]["version"],
                           m["data_last_day"], m["git_sha"][:12]).set(1)
        log.info("bundle loaded", extra={"path": str(path), "forecast_day": m["forecast_day"],
                                         "models": {t: v["version"] for t, v in m["models"].items()}})
        yield
        b.db.close()

    app = FastAPI(title="Bay Area bike-share demand", version="1.0", lifespan=lifespan)

    @app.middleware("http")
    async def observe(request: Request, call_next):
        rid = request.headers.get("x-request-id") or uuid.uuid4().hex[:16]
        start = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["x-request-id"] = rid
            return response
        finally:
            secs = time.perf_counter() - start
            route = request.scope.get("route")
            name = route.path if route is not None else "unmatched"
            if name not in ("/metrics", "/healthz", "/readyz"):
                REQUESTS.labels(name, str(status)).inc()
                LATENCY.labels(name).observe(secs)
                log.info("request", extra={"request_id": rid, "method": request.method, "route": name,
                                           "path": request.url.path, "status": status, "ms": round(secs * 1000, 2)})

    def authorized(x_api_key: Annotated[str | None, Header()] = None) -> None:
        if keys and x_api_key not in keys:
            raise HTTPException(401, "missing or invalid X-API-Key")

    def bundle() -> Bundle:
        return state["bundle"]

    def versions(b: Bundle) -> dict[str, str]:
        return {t: v["version"] for t, v in b.manifest["models"].items()}

    def run(b: Bundle, day: date, station_ids=None):
        try:
            fc, pre = b.forecast(day, station_ids)
        except ValueError as e:
            raise HTTPException(422, str(e)) from e
        FORECASTS.labels("precomputed" if pre else "on_demand").inc()
        return fc, pre

    v1 = [Depends(authorized)]

    @app.get("/v1/forecast/{station_id}", response_model=Forecast, dependencies=v1)
    def forecast(station_id: str, day: date | None = None) -> Forecast:
        b = bundle()
        match = b.stations[b.stations.station_id == station_id]
        if match.empty:
            raise HTTPException(404, f"unknown station {station_id}")
        d = day or b.forecast_day
        fc, pre = run(b, d, [station_id])
        hours = [Hour(hour=r.hour.strftime("%H:00"), departures=round(r.departures, 3), arrivals=round(r.arrivals, 3),
                      net_flow=round(r.net_flow, 3), cumulative_net_flow=round(r.cumulative_net_flow, 3),
                      actual_departures=None if pd.isna(r.actual_departures) else float(r.actual_departures),
                      actual_arrivals=None if pd.isna(r.actual_arrivals) else float(r.actual_arrivals))
                 for r in fc.itertuples()]
        return Forecast(station_id=station_id, station_name=match.station_name.iloc[0], day=d, precomputed=pre,
                        model_versions=versions(b), total_departures=round(float(fc.departures.sum()), 2),
                        total_arrivals=round(float(fc.arrivals.sum()), 2), hours=hours)

    @app.get("/v1/at-risk", response_model=AtRisk, dependencies=v1)
    def risk(day: date | None = None, region: Region | None = None,
             limit: Annotated[int, Query(ge=1, le=100)] = 10) -> AtRisk:
        b = bundle()
        d = day or b.forecast_day
        fc, pre = run(b, d)
        if region:
            fc = fc[fc.region_code == REGION_CODE[region]]
        top = at_risk(fc, b.stations, limit)
        top["lowest_at"] = top["lowest_at"].dt.strftime("%H:00")
        rows = [AtRiskStation.model_validate({k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items()})
                for r in top.to_dict("records")]
        return AtRisk(day=d, region=region, precomputed=pre, model_versions=versions(b), stations=rows)

    @app.get("/v1/stations", response_model=list[Station], dependencies=v1)
    def stations(region: Region | None = None) -> list[Station]:
        s = bundle().stations
        if region:
            s = s[s.region == region]
        return [Station(**r) for r in s.sort_values("station_id").to_dict("records")]

    @app.get("/v1/model", dependencies=v1)
    def model() -> dict:
        return bundle().manifest

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> JSONResponse:
        b = state.get("bundle")
        if b is None:
            return JSONResponse({"status": "not_ready", "reason": "bundle not loaded"}, 503)
        age = (date.today() - date.fromisoformat(b.manifest["data_last_day"])).days
        BUNDLE_AGE.set(age)
        # Stale data does NOT fail readiness: every pod serves the same bundle, so failing
        # here would take them all out of the load balancer at once and turn "old forecasts"
        # into "no forecasts". Staleness goes to the metric and its alert instead.
        return JSONResponse({"status": "ready", "stale": age > max_age, "data_age_days": age,
                             "max_age_days": max_age, "forecast_day": b.manifest["forecast_day"]})

    @app.get("/metrics")
    def metrics() -> Response:
        b = state.get("bundle")
        if b is not None:
            BUNDLE_AGE.set((date.today() - date.fromisoformat(b.manifest["data_last_day"])).days)
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    # Old unversioned paths, kept so existing callers don't break.
    app.add_api_route("/forecast/{station_id}", forecast, methods=["GET"], include_in_schema=False, dependencies=v1)
    app.add_api_route("/at-risk", risk, methods=["GET"], include_in_schema=False, dependencies=v1)
    app.add_api_route("/health", healthz, methods=["GET"], include_in_schema=False)

    return app


app = create_app()
