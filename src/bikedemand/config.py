"""Paths and constants. Everything lives under one data directory (BIKEDEMAND_HOME, default ./data):

data/
  raw/                     downloaded zips and manifest.json (source key -> ETag)
  lake/bronze/trips/       month=YYYYMM/trips.parquet, as delivered, all columns text
  lake/bronze/weather/     region=<r>/weather.parquet
  warehouse.duckdb         dbt models: staging, silver, gold
  mlruns/, mlflow.db       MLflow tracking and model registry
  predictions/             batch forecasts
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

BUCKET_URL = "https://s3.amazonaws.com/baywheels-data"
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
TIMEZONE = "America/Los_Angeles"

# The columns every monthly file must have (the format Lyft has used since 2020).
TRIP_COLUMNS = [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name", "end_station_id",
    "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
]

# Weather is fetched for one point per region; each station takes the nearest.
REGIONS = {
    "san_francisco": (37.7749, -122.4194),
    "east_bay": (37.8044, -122.2712),
    "san_jose": (37.3382, -121.8863),
}

TARGETS = ("departures", "arrivals")
MODEL_NAME = {"departures": "bike-departures", "arrivals": "bike-arrivals"}


@dataclass(frozen=True)
class Paths:
    home: Path

    @property
    def raw(self) -> Path:
        return self.home / "raw"

    @property
    def bronze(self) -> Path:
        return self.home / "lake" / "bronze"

    @property
    def warehouse(self) -> Path:
        return self.home / "warehouse.duckdb"

    @property
    def mlflow_uri(self) -> str:
        return f"sqlite:///{self.home / 'mlflow.db'}"

    @property
    def artifacts(self) -> Path:
        return self.home / "mlruns"

    @property
    def predictions(self) -> Path:
        return self.home / "predictions"

    def ensure(self) -> Paths:
        for p in (self.raw, self.bronze / "trips", self.bronze / "weather", self.artifacts, self.predictions):
            p.mkdir(parents=True, exist_ok=True)
        return self


def paths(home: str | Path | None = None) -> Paths:
    return Paths(Path(home or os.environ.get("BIKEDEMAND_HOME") or "data").resolve())


REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = REPO_ROOT / "dbt"
