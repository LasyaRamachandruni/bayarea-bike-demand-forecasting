"""Live risk API: the chance each station runs out of bikes in the next 30 minutes.

    GET /v1/stations/{station}/risk   one station (GBFS station_id or the short name, e.g. SF-G27)
    GET /v1/risk?limit=20             the stations most likely to run out, right now
    GET /healthz, /readyz, /metrics

Reads the online store (Redis) that the stream processor keeps current, and the
model trained by `bikestream train`. Features come from features.latest_features,
the same code the model was trained with.

Settings: REDIS_URL, MODEL_DIR (default data/stream/model), MAX_STALENESS_S (default 600).
"""

from __future__ import annotations

import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated

import lightgbm as lgb
import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel

from .features import FEATURES, latest_features
from .online import MemoryOnline, OnlineStore, RedisOnline

REQS = Counter("risk_api_requests_total", "Requests", ["route", "status"])
LAT = Histogram("risk_api_request_seconds", "Latency", ["route"], buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2))


class Risk(BaseModel):
    station_id: str
    short_name: str | None
    name: str | None
    p_empty_30min: float
    bikes: int
    ebikes: int
    docks: int
    capacity: int
    last_report_age_s: int
    bikes_change_last_30min: float | None


class TopRisk(BaseModel):
    as_of: str
    model_trained_at: str
    data_age_s: int | None
    stations: list[Risk]


def create_app(online: OnlineStore | None = None, model_dir: str | None = None, clock=time.time,
               info: dict[str, dict] | None = None) -> FastAPI:
    state: dict = {}
    max_stale = int(os.environ.get("MAX_STALENESS_S", "600"))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        md = Path(model_dir or os.environ.get("MODEL_DIR") or "data/stream/model")
        state["model"] = lgb.Booster(model_file=str(md / "empty30.txt"))
        state["codes"] = json.loads((md / "station_codes.json").read_text())
        state["meta"] = json.loads((md / "model.json").read_text())
        url = os.environ.get("REDIS_URL")
        state["online"] = online or (RedisOnline(url) if url else MemoryOnline())
        state["info"] = info if info is not None else load_station_info()
        state["by_short"] = {v.get("short_name"): k for k, v in state["info"].items() if v.get("short_name")}
        yield

    app = FastAPI(title="Bay Wheels live risk", lifespan=lifespan)

    def score(station_id: str, now: float) -> Risk | None:
        hist = state["online"].history(station_id)
        f = latest_features(hist, state["codes"].get(station_id, -1), pd.Timestamp(now, unit="s", tz="UTC"))
        if f is None or f["bikes"].iloc[0] <= 0 or not f["renting"].iloc[0]:
            return None  # unknown state, already empty, or not renting: nothing to predict
        p = float(state["model"].predict(f[FEATURES])[0])
        meta = state["info"].get(station_id, {})
        last = hist[-1]
        return Risk(station_id=station_id, short_name=meta.get("short_name"), name=meta.get("name"),
                    p_empty_30min=round(p, 4), bikes=int(last["bikes"]), ebikes=int(last["ebikes"]),
                    docks=int(last["docks"]), capacity=int(last["capacity"]), last_report_age_s=int(now - last["t"]),
                    bikes_change_last_30min=None if pd.isna(f["d_bikes_30"].iloc[0]) else float(f["d_bikes_30"].iloc[0]))

    def observe(route: str, status: int, start: float) -> None:
        REQS.labels(route, str(status)).inc()
        LAT.labels(route).observe(time.perf_counter() - start)

    @app.get("/v1/stations/{station}/risk", response_model=Risk)
    def station_risk(station: str) -> Risk:
        start = time.perf_counter()
        sid = state["by_short"].get(station, station)
        if not state["online"].history(sid):
            observe("/v1/stations/{station}/risk", 404, start)
            raise HTTPException(404, f"no live data for station {station}")
        r = score(sid, clock())
        if r is None:
            observe("/v1/stations/{station}/risk", 409, start)
            raise HTTPException(409, "station is empty, not renting, or its state is unknown right now")
        observe("/v1/stations/{station}/risk", 200, start)
        return r

    @app.get("/v1/risk", response_model=TopRisk)
    def top(limit: Annotated[int, Query(ge=1, le=200)] = 20) -> TopRisk:
        start = time.perf_counter()
        now = clock()
        scored = [r for sid in state["online"].stations() if (r := score(sid, now)) is not None]
        scored.sort(key=lambda r: -r.p_empty_30min)
        meta = state["online"].get_meta("processor") or {}
        observe("/v1/risk", 200, start)
        return TopRisk(as_of=pd.Timestamp(now, unit="s", tz="UTC").isoformat(),
                       model_trained_at=state["meta"]["trained_at"],
                       data_age_s=int(now - meta["newest_event"]) if meta.get("newest_event") else None,
                       stations=scored[:limit])

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> JSONResponse:
        meta = state["online"].get_meta("processor") or {}
        age = clock() - meta["newest_event"] if meta.get("newest_event") else None
        # Like the batch API: stale data is reported, not a reason to leave the load balancer.
        return JSONResponse({"status": "ready", "data_age_s": None if age is None else int(age),
                             "stale": age is None or age > max_stale})

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def load_station_info() -> dict[str, dict]:
    try:
        from .config import Settings
        from .lake import Lake

        t = Lake(Settings()).table("station_info").scan().to_arrow().to_pylist()
        return {r["station_id"]: r for r in t}
    except Exception:
        return {}
