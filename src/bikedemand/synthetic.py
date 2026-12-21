"""Fake monthly trip zips in the exact Bay Wheels format, and fake weather.

For tests and for trying the pipeline offline. This is not real data: it has
daily and weekly cycles and a few deliberately bad rows, nothing more.
"""

from __future__ import annotations

import csv
import io
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd

from .config import TRIP_COLUMNS

STATIONS = [
    # id, name, lat, lng, base rate per hour
    ("SF-A1", "Market St at 4th St", 37.7853, -122.4050, 3.0),
    ("SF-B2", "Ferry Building", 37.7955, -122.3937, 2.5),
    ("SF-C3", "Valencia St at 16th St", 37.7650, -122.4219, 1.5),
    ("OK-D4", "Broadway at 14th St", 37.8040, -122.2711, 1.0),
    ("SJ-E5", "San Fernando St at 4th St", 37.3363, -121.8862, 0.8),
    ("SJ-F6", "Diridon Station", 37.3297, -121.9021, 0.6),
]
SHAPE = np.array([0.1, 0.05, 0.03, 0.03, 0.1, 0.4, 1.0, 2.2, 2.8, 1.6, 1.0, 1.1,
                  1.3, 1.2, 1.1, 1.3, 1.9, 2.7, 2.2, 1.4, 0.9, 0.6, 0.4, 0.2])


def month_trips(month: str, seed: int = 0, bad_rows: bool = True) -> list[dict]:
    rng = np.random.default_rng(int(month) + seed)
    start = pd.Timestamp(f"{month[:4]}-{month[4:]}-01")
    hours = pd.date_range(start, start + pd.offsets.MonthBegin(1), freq="h", inclusive="left")
    rows = []
    n = 0
    for h in hours:
        weekend = h.dayofweek >= 5
        for sid, name, lat, lng, base in STATIONS:
            # A station that is renamed mid-way, to exercise the station history.
            if sid == "SF-C3" and month >= "202603":
                name = "Valencia St at 16th St (moved)"
            rate = base * SHAPE[h.hour] * (0.7 if weekend else 1.0)
            for _ in range(rng.poisson(rate)):
                dest = STATIONS[rng.integers(len(STATIONS))]
                s = h + pd.Timedelta(seconds=int(rng.integers(0, 3600)))
                e = s + pd.Timedelta(seconds=int(rng.integers(120, 2400)))
                n += 1
                rows.append({
                    "ride_id": f"{month}{n:08d}", "rideable_type": rng.choice(["classic_bike", "electric_bike"]),
                    "started_at": s.strftime("%Y-%m-%d %H:%M:%S"), "ended_at": e.strftime("%Y-%m-%d %H:%M:%S"),
                    "start_station_name": name, "start_station_id": sid,
                    "end_station_name": dest[1], "end_station_id": dest[0],
                    "start_lat": f"{lat + rng.normal(0, 1e-4):.6f}", "start_lng": f"{lng + rng.normal(0, 1e-4):.6f}",
                    "end_lat": f"{dest[2]:.6f}", "end_lng": f"{dest[3]:.6f}",
                    "member_casual": rng.choice(["member", "casual"]),
                })
    if bad_rows and rows:
        good = dict(rows[0])
        rows.append({**good})  # exact duplicate ride
        rows.append({**good, "ride_id": "bad-backwards", "ended_at": "2000-01-01 00:00:00"})
        rows.append({**good, "ride_id": "bad-nostart", "started_at": ""})
        rows.append({**good, "ride_id": "bad-farlat", "start_lat": "48.85", "start_lng": "2.35"})
        rows.append({**good, "ride_id": "dockless", "start_station_id": "", "start_station_name": ""})
    return rows


def write_month_zip(folder: Path, month: str, name_style: int = 0, **kw) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=TRIP_COLUMNS)
    w.writeheader()
    w.writerows(month_trips(month, **kw))
    # The bucket's names are inconsistent; the synthetic ones are too.
    key = [f"{month}-baywheels-tripdata.csv.zip", f"{month}-baywheels-tripdata.zip", f"{month}-lyftbikes-tripdata.zip"][
        name_style % 3]
    path = folder / key
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(f"{month}-baywheels-tripdata.csv", buf.getvalue())
        z.writestr("__MACOSX/._junk", b"")
    return path


def fake_weather(region: str, lat: float, lon: float, start: str, end: str) -> pd.DataFrame:
    hours = pd.date_range(start, pd.Timestamp(end) + pd.Timedelta(hours=23), freq="h")
    rng = np.random.default_rng(abs(hash(region)) % 2**32)
    temp = 14 + 5 * np.sin((hours.hour - 9) / 24 * 2 * np.pi) + rng.normal(0, 1, len(hours))
    rain = np.where(rng.random(len(hours)) < 0.05, rng.exponential(1.5, len(hours)), 0.0)
    return pd.DataFrame({"region": region, "hour": hours, "temperature_c": temp.round(1),
                         "precipitation_mm": rain.round(1), "wind_kmh": rng.gamma(2, 5, len(hours)).round(1)})
