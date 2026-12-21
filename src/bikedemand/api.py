"""Forecast API.

    GET /health
    GET /models                      champion versions and their test error
    GET /stations?region=san_jose
    GET /forecast/{station_id}?day=  hourly departures, arrivals, net flow
    GET /at-risk?day=&region=&limit= stations expected to lose the most bikes

`day` defaults to the day after the data ends (the next day to forecast).

    BIKEDEMAND_HOME=data uvicorn bikedemand.api:app
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import date, timedelta

import duckdb
from fastapi import FastAPI, HTTPException, Query
from mlflow.tracking import MlflowClient

from .config import MODEL_NAME, TARGETS, paths
from .forecast import Champions, at_risk, forecast_day, last_data_day

REGIONS = {"san_francisco", "east_bay", "san_jose"}


def create_app(home: str | None = None) -> FastAPI:
    p = paths(home)
    state: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        state["champs"] = Champions.load(p)
        state["db"] = duckdb.connect(str(p.warehouse), read_only=True)
        yield
        state["db"].close()

    app = FastAPI(title="Bay Area bike-share demand", lifespan=lifespan)

    def con() -> duckdb.DuckDBPyConnection:
        return state["db"].cursor()  # one cursor per request: DuckDB connections aren't shared across threads

    def resolve(c, day: date | None) -> date:
        return day or last_data_day(c) + timedelta(days=1)

    def run(c, day, station_ids=None):
        try:
            return forecast_day(c, state["champs"], day, station_ids)
        except ValueError as e:
            raise HTTPException(422, str(e)) from e

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/models")
    def models() -> dict:
        client = MlflowClient()
        out = {}
        for t in TARGETS:
            v = client.get_model_version(MODEL_NAME[t], state["champs"].versions[t])
            out[t] = {"name": MODEL_NAME[t], "version": v.version, "test_wape": v.tags.get("test_wape"),
                      "gate_reason": v.tags.get("gate_reason")}
        return out

    @app.get("/stations")
    def stations(region: str | None = None) -> list[dict]:
        if region and region not in REGIONS:
            raise HTTPException(422, f"region must be one of {sorted(REGIONS)}")
        sql = "SELECT station_id, station_name, region, lat, lng FROM silver.stations"
        rows = con().execute(sql + (" WHERE region = ?" if region else "") + " ORDER BY station_id",
                             [region] if region else []).df()
        return rows.to_dict("records")

    @app.get("/forecast/{station_id}")
    def forecast(station_id: str, day: date | None = None) -> dict:
        c = con()
        if not c.execute("SELECT 1 FROM silver.stations WHERE station_id = ?", [station_id]).fetchone():
            raise HTTPException(404, f"unknown station {station_id}")
        d = resolve(c, day)
        fc = run(c, d, [station_id])
        hours = fc[["hour", "departures", "arrivals", "net_flow", "cumulative_net_flow",
                    "actual_departures", "actual_arrivals"]].round(2)
        hours["hour"] = hours["hour"].dt.strftime("%H:00")
        return {"station_id": station_id, "day": str(d), "model_versions": state["champs"].versions,
                "total": {"departures": round(float(fc.departures.sum()), 1), "arrivals": round(float(fc.arrivals.sum()), 1)},
                "hours": hours.astype(object).where(hours.notna(), None).to_dict("records")}

    @app.get("/at-risk")
    def risk(day: date | None = None, region: str | None = None, limit: int = Query(10, ge=1, le=100)) -> dict:
        if region and region not in REGIONS:
            raise HTTPException(422, f"region must be one of {sorted(REGIONS)}")
        c = con()
        d = resolve(c, day)
        fc = run(c, d)
        if region:
            fc = fc[fc.region_code == {"san_francisco": 0, "east_bay": 1, "san_jose": 2}[region]]
        top = at_risk(fc, c, limit).round(2)
        top["lowest_at"] = top["lowest_at"].dt.strftime("%H:00")
        return {"day": str(d), "region": region, "model_versions": state["champs"].versions,
                "stations": top.to_dict("records")}

    return app


app = create_app()
