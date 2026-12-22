"""Features for "will this station run out of bikes in the next 30 minutes?"

One code path for training and serving: `station_frame()` turns a station's
check-in history into a one-row-per-minute frame, and `add_features()`
computes every feature from the minutes at or before each row. Training runs
them over weeks of history; the API runs them over the last 75 minutes from
the online store and takes the last row. Same functions, same numbers.

Gaps: a station's state carries forward for at most MAX_CARRY_MIN minutes
after a check-in. Past that the state is unknown (NaN), so a stretch when
the collector wasn't running is treated as missing, not as "nothing changed".
"""

from __future__ import annotations

import numpy as np
import pandas as pd

MAX_CARRY_MIN = 15
HORIZON_MIN = 30
TZ = "America/Los_Angeles"

FEATURES = [
    "bikes", "ebikes", "docks", "capacity", "fill", "renting",
    "d_bikes_5", "d_bikes_15", "d_bikes_30", "d_bikes_60",
    "min_bikes_60", "max_bikes_60", "changes_60", "minutes_since_change", "coverage_60",
    "hour", "minute_of_day", "day_of_week", "is_weekend", "station_code",
]
CATEGORICAL = ["station_code"]


def station_frame(history: pd.DataFrame, end: pd.Timestamp | None = None) -> pd.DataFrame:
    """One row per minute from the first check-in to `end` (default: the last check-in).

    `history` has columns t (unix seconds), bikes, ebikes, docks, capacity, renting.
    """
    h = history.sort_values("t").drop_duplicates("t", keep="last")
    idx = pd.to_datetime(h["t"], unit="s", utc=True).dt.floor("min")
    h = h.assign(minute=idx).drop_duplicates("minute", keep="last").set_index("minute")
    stop = end if end is not None else h.index.max()
    grid = pd.date_range(h.index.min(), stop, freq="min")
    f = h[["bikes", "ebikes", "docks", "capacity", "renting"]].reindex(grid)
    f["observed"] = f["bikes"].notna()
    return f.ffill(limit=MAX_CARRY_MIN).assign(observed=lambda d: d["observed"].fillna(False))


def add_features(f: pd.DataFrame, station_code: int) -> pd.DataFrame:
    out = f.copy()
    b = out["bikes"]
    out["fill"] = b / out["capacity"].where(out["capacity"] > 0)
    for k in (5, 15, 30, 60):
        out[f"d_bikes_{k}"] = b - b.shift(k)
    past = b.rolling(61, min_periods=1)  # this minute and the 60 before it
    out["min_bikes_60"] = past.min()
    out["max_bikes_60"] = past.max()
    changed = (b.diff().fillna(0) != 0).astype(float)
    out["changes_60"] = changed.rolling(61, min_periods=1).sum()
    last_change = pd.Series(np.where(changed > 0, np.arange(len(out)), np.nan), index=out.index).ffill()
    out["minutes_since_change"] = np.arange(len(out)) - last_change.fillna(0).to_numpy()
    # share of the last hour with a known state; unknown (NaN) until an hour of history exists
    out["coverage_60"] = b.notna().astype(float).rolling(61, min_periods=61).mean()
    local = out.index.tz_convert(TZ)
    out["hour"] = local.hour
    out["minute_of_day"] = local.hour * 60 + local.minute
    out["day_of_week"] = local.dayofweek
    out["is_weekend"] = (local.dayofweek >= 5).astype(int)
    out["station_code"] = station_code
    return out


def add_label(f: pd.DataFrame) -> pd.DataFrame:
    """empty_30: the station hits 0 bikes at some minute in (t, t+30]. Only defined when the
    station has bikes now and the next 30 minutes are at least 90% known."""
    b = f["bikes"]
    rev = b[::-1]
    future_min = rev.rolling(HORIZON_MIN, min_periods=1).min()[::-1].shift(-1)
    future_cov = b.notna()[::-1].astype(float).rolling(HORIZON_MIN, min_periods=1).sum()[::-1].shift(-1) / HORIZON_MIN
    out = f.copy()
    out["future_coverage"] = future_cov
    ok = (b > 0) & (future_cov >= 0.9) & (out["coverage_60"] >= 0.9)
    out["empty_30"] = np.where(ok, (future_min == 0).astype(float), np.nan)
    return out


def latest_features(history: list[dict], station_code: int, now: pd.Timestamp) -> pd.DataFrame | None:
    """Features for the current minute, from the online store's history. None if the state is unknown."""
    if not history:
        return None
    f = add_features(station_frame(pd.DataFrame(history), end=now.floor("min")), station_code)
    last = f.iloc[[-1]]
    return None if last["bikes"].isna().iloc[0] else last
