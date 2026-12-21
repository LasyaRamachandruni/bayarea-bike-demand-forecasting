"""Hourly observed weather per region from the Open-Meteo archive (free, no key).

Weather at the hour being forecast is a feature. In production that would be
a weather *forecast*; here the observed weather stands in for it, which makes
the model's results a little better than a real day-ahead forecast would get.
docs/design.md says so too.
"""

from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
from collections.abc import Callable

import pandas as pd

from .config import REGIONS, TIMEZONE, WEATHER_URL, Paths

HOURLY = ["temperature_2m", "precipitation", "wind_speed_10m"]

Fetcher = Callable[[str, float, float, str, str], pd.DataFrame]


def open_meteo(region: str, lat: float, lon: float, start: str, end: str) -> pd.DataFrame:
    q = urllib.parse.urlencode({
        "latitude": lat, "longitude": lon, "start_date": start, "end_date": end,
        "hourly": ",".join(HOURLY), "timezone": TIMEZONE,
    })
    for attempt in range(4):
        try:
            with urllib.request.urlopen(f"{WEATHER_URL}?{q}", timeout=60) as r:
                data = json.load(r)["hourly"]
            break
        except OSError:
            if attempt == 3:
                raise
            time.sleep(2**attempt * 2)
    df = pd.DataFrame({
        "hour": pd.to_datetime(data["time"]),
        "temperature_c": data["temperature_2m"],
        "precipitation_mm": data["precipitation"],
        "wind_kmh": data["wind_speed_10m"],
    })
    df.insert(0, "region", region)
    return df


def ingest_weather(p: Paths, start: str, end: str, fetch: Fetcher = open_meteo, log=print) -> int:
    p.ensure()
    total = 0
    for region, (lat, lon) in REGIONS.items():
        df = fetch(region, lat, lon, start, end)
        out = p.bronze / "weather" / f"region={region}" / "weather.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(out, index=False)
        total += len(df)
        log(f"weather {region}: {len(df):,} hours {start}..{end}")
    return total
