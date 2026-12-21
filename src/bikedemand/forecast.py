"""Day-ahead forecasts for one station or all of them.

Takes the models as plain LightGBM boosters, so it works the same from the
MLflow registry (batch job) and from a serving bundle (API).

Net flow = arrivals - departures. A station whose running net flow drops far
below zero during the day is losing bikes and is a candidate for rebalancing.
(Dock counts aren't in the trip data, so this ranks stations by expected
drain, not by "will be empty".)
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, timedelta
from typing import Protocol

import duckdb
import pandas as pd

from . import features as F
from . import modeling as M
from .config import TARGETS


class Predictor(Protocol):
    def predict(self, data): ...


def last_data_day(con: duckdb.DuckDBPyConnection) -> date:
    return F.one(con, "SELECT CAST(max(hour) AS DATE) FROM gold.station_hour")[0]


def first_forecastable_day(con: duckdb.DuckDBPyConnection) -> date:
    """Features look back 28 days plus one; earlier days can't be forecast from this data."""
    first = F.one(con, "SELECT CAST(min(hour) AS DATE) FROM gold.station_hour")[0]
    return first + timedelta(days=30)


def forecast_day(con: duckdb.DuckDBPyConnection, models: Mapping[str, Predictor], day: date,
                 station_ids: list[str] | None = None) -> pd.DataFrame:
    latest, earliest = last_data_day(con), first_forecastable_day(con)
    if day > latest + timedelta(days=1):
        raise ValueError(f"day-ahead only: data ends {latest}, so the latest day that can be forecast is "
                         f"{latest + timedelta(days=1)}")
    if day < earliest:
        raise ValueError(f"not enough history before {day}: the earliest day that can be forecast is {earliest}")
    spine = F.day_spine(con, day, station_ids)
    out = None
    for t in TARGETS:
        df = F.build(con, spine, t)
        cols = df[["station_id", "hour", "region_code"]].copy()
        cols[t] = M.predict(models[t], df)
        cols[f"actual_{t}"] = df["target"]
        out = cols if out is None else out.merge(cols, on=["station_id", "hour", "region_code"])
    assert out is not None
    return add_flows(out)


def add_flows(fc: pd.DataFrame) -> pd.DataFrame:
    fc = fc.sort_values(["station_id", "hour"]).reset_index(drop=True)
    fc["net_flow"] = fc["arrivals"] - fc["departures"]
    fc["cumulative_net_flow"] = fc.groupby("station_id")["net_flow"].cumsum()
    return fc


def at_risk(fc: pd.DataFrame, stations: pd.DataFrame, limit: int = 10) -> pd.DataFrame:
    """Stations with the largest expected drain over the day, and the hour it peaks.

    `stations` has station_id, station_name and region."""
    idx = fc.groupby("station_id")["cumulative_net_flow"].idxmin()
    worst = fc.loc[idx, ["station_id", "hour", "cumulative_net_flow"]].rename(
        columns={"hour": "lowest_at", "cumulative_net_flow": "lowest_cumulative_net_flow"})
    day = fc.groupby("station_id")[["departures", "arrivals"]].sum().reset_index()
    return (worst.merge(day, on="station_id").merge(stations[["station_id", "station_name", "region"]], on="station_id")
            .sort_values("lowest_cumulative_net_flow").head(limit).reset_index(drop=True))
