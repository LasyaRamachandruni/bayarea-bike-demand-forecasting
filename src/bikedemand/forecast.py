"""Day-ahead forecasts from the champion models, for one station or all of them.

Used by the API and by the batch job. Net flow = arrivals - departures; a
station whose running net flow drops far below zero during the day is losing
bikes and is a candidate for rebalancing. (Dock counts aren't in the trip
data, so this ranks stations by expected drain, not by "will be empty".)
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

import duckdb
import mlflow.lightgbm
import pandas as pd
from mlflow.tracking import MlflowClient

from . import features as F
from . import modeling as M
from .config import MODEL_NAME, TARGETS, Paths


@dataclass
class Champions:
    models: dict
    versions: dict[str, str]

    @classmethod
    def load(cls, p: Paths) -> Champions:
        mlflow.set_tracking_uri(p.mlflow_uri)
        client = MlflowClient()
        models, versions = {}, {}
        for t in TARGETS:
            v = client.get_model_version_by_alias(MODEL_NAME[t], "champion")
            models[t] = mlflow.lightgbm.load_model(f"models:/{MODEL_NAME[t]}@champion")
            versions[t] = v.version
        return cls(models, versions)


def last_data_day(con: duckdb.DuckDBPyConnection) -> date:
    return con.execute("SELECT CAST(max(hour) AS DATE) FROM gold.station_hour").fetchone()[0]


def forecast_day(con: duckdb.DuckDBPyConnection, champs: Champions, day: date,
                 station_ids: list[str] | None = None) -> pd.DataFrame:
    latest = last_data_day(con)
    if day > latest + timedelta(days=1):
        raise ValueError(f"day-ahead only: data ends {latest}, so the latest day that can be forecast is "
                         f"{latest + timedelta(days=1)}")
    spine = F.day_spine(con, day, station_ids)
    out = None
    for t in TARGETS:
        df = F.build(con, spine, t)
        cols = df[["station_id", "hour", "region_code"]].copy()
        cols[t] = M.predict(champs.models[t], df)
        cols[f"actual_{t}"] = df["target"]
        out = cols if out is None else out.merge(cols, on=["station_id", "hour", "region_code"])
    out["net_flow"] = out["arrivals"] - out["departures"]
    out = out.sort_values(["station_id", "hour"]).reset_index(drop=True)
    out["cumulative_net_flow"] = out.groupby("station_id")["net_flow"].cumsum()
    return out


def at_risk(fc: pd.DataFrame, con: duckdb.DuckDBPyConnection, limit: int = 10) -> pd.DataFrame:
    """Stations with the largest expected drain over the day, and the hour it peaks."""
    idx = fc.groupby("station_id")["cumulative_net_flow"].idxmin()
    worst = fc.loc[idx, ["station_id", "hour", "cumulative_net_flow"]].rename(
        columns={"hour": "lowest_at", "cumulative_net_flow": "lowest_cumulative_net_flow"})
    day = fc.groupby("station_id")[["departures", "arrivals"]].sum().reset_index()
    names = con.execute("SELECT station_id, station_name, region FROM silver.stations").df()
    return (worst.merge(day, on="station_id").merge(names, on="station_id")
            .sort_values("lowest_cumulative_net_flow").head(limit).reset_index(drop=True))
