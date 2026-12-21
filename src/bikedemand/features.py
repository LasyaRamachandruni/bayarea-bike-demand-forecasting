"""Features for one station and hour, computed the same way for training and serving.

The forecast is day-ahead: for each hour, every station feature uses only
data from at least 24 hours before it. Training builds features for past
hours; serving builds them for hours that haven't happened yet. Both call
`build()` with a "spine" of (station_id, hour) rows, so there is one piece of
feature code and nothing to drift apart between training and serving.

How it works: the spine is stacked under the known history (spine rows have
no demand yet), and window functions with time ranges read only rows from
24 hours or more earlier. Time ranges, not row offsets, so a gap in the data
can't shift a lag onto the wrong hour.
"""

from __future__ import annotations

from datetime import date

import duckdb
import holidays
import pandas as pd

STATION_FEATURES = [
    "lag_24h", "lag_48h", "lag_168h", "same_hour_mean_4w", "mean_prev_24h", "mean_28d", "station_age_days",
]
CALENDAR_FEATURES = ["hour_of_day", "day_of_week", "is_weekend", "is_holiday", "month"]
WEATHER_FEATURES = ["temperature_c", "precipitation_mm", "wind_kmh"]
CATEGORICAL = ["station_code", "region_code"]
FEATURES = STATION_FEATURES + CALENDAR_FEATURES + WEATHER_FEATURES + CATEGORICAL
REGION_CODE = {"san_francisco": 0, "east_bay": 1, "san_jose": 2}


def one(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> tuple:
    """The single row an aggregate query returns."""
    row = con.execute(sql, params or []).fetchone()
    assert row is not None, sql
    return row


def _holidays(con: duckdb.DuckDBPyConnection, years: range) -> None:
    rows = sorted(set(holidays.country_holidays("US", subdiv="CA", years=list(years)).keys()))
    con.execute("CREATE OR REPLACE TEMP TABLE holiday_days AS SELECT * FROM (SELECT unnest(?::DATE[]) AS day)", [rows])


def window(target: str, hours_back_start: int, hours_back_end: int, agg: str = "avg") -> str:
    """Aggregate `target` over rows from `hours_back_start` to `hours_back_end` hours earlier."""
    return (f"{agg}({target}) OVER (PARTITION BY station_id ORDER BY hour "
            f"RANGE BETWEEN INTERVAL {hours_back_start} HOURS PRECEDING AND INTERVAL {hours_back_end} HOURS PRECEDING)")


def build(con: duckdb.DuckDBPyConnection, spine: str, target: str) -> pd.DataFrame:
    """Features (and the target, where known) for every (station_id, hour) in the `spine` table.

    `con` must see gold.station_hour (history) and silver.stations. The spine
    table has columns station_id and hour, and may hold past or future hours.
    """
    assert target in ("departures", "arrivals")
    lo, hi = one(con, f"SELECT min(hour), max(hour) FROM {spine}")
    _holidays(con, range(lo.year - 1, hi.year + 2))
    same_hour = " + ".join(f"coalesce({window('y', 168 * k, 168 * k, 'max')}, 0)" for k in range(1, 5))
    count_same_hour = " + ".join(f"({window('y', 168 * k, 168 * k, 'count')})" for k in range(1, 5))
    sql = f"""
    WITH spine AS (SELECT DISTINCT station_id, hour FROM {spine}),
    history AS (
        -- known demand, only as far back as the oldest feature needs (28 days + 1)
        SELECT h.station_id, h.hour, h.{target} AS y, FALSE AS is_spine
        FROM gold.station_hour h
        WHERE h.hour >= TIMESTAMP '{lo}' - INTERVAL 29 DAYS AND h.hour < TIMESTAMP '{hi}' + INTERVAL 1 HOUR
          AND h.station_id IN (SELECT station_id FROM spine)
    ),
    stacked AS (
        SELECT h.station_id, h.hour, h.y, h.is_spine FROM history h
        ANTI JOIN spine s ON s.station_id = h.station_id AND s.hour = h.hour
        UNION ALL
        SELECT s.station_id, s.hour, h.y, TRUE FROM spine s
        LEFT JOIN history h USING (station_id, hour)
    ),
    feats AS (
        SELECT
            station_id, hour, is_spine, y AS target,
            {window('y', 24, 24, 'max')} AS lag_24h,
            {window('y', 48, 48, 'max')} AS lag_48h,
            {window('y', 168, 168, 'max')} AS lag_168h,
            ({same_hour}) / nullif({count_same_hour}, 0) AS same_hour_mean_4w,
            {window('y', 47, 24)} AS mean_prev_24h,
            {window('y', 28 * 24 + 23, 24)} AS mean_28d
        FROM stacked
    )
    SELECT
        f.station_id, f.hour, f.target,
        f.lag_24h, f.lag_48h, f.lag_168h, f.same_hour_mean_4w, f.mean_prev_24h, f.mean_28d,
        date_diff('day', s.active_from, f.hour) AS station_age_days,
        hour(f.hour) AS hour_of_day,
        isodow(f.hour) - 1 AS day_of_week,
        CAST(isodow(f.hour) >= 6 AS INTEGER) AS is_weekend,
        CAST(CAST(f.hour AS DATE) IN (SELECT day FROM holiday_days) AS INTEGER) AS is_holiday,
        month(f.hour) AS month,
        w.temperature_c, w.precipitation_mm, w.wind_kmh,
        s.station_code,
        CASE s.region WHEN 'san_francisco' THEN 0 WHEN 'east_bay' THEN 1 ELSE 2 END AS region_code
    FROM feats f
    JOIN silver.stations s USING (station_id)
    LEFT JOIN staging.stg_weather w ON w.region = s.region AND w.hour = f.hour
    WHERE f.is_spine
    ORDER BY f.hour, f.station_id
    """
    df = con.execute(sql).df()
    for c in STATION_FEATURES[:-1] + WEATHER_FEATURES:
        df[c] = df[c].astype("float64")
    return fill_weather(con, df, lo)


def fill_weather(con: duckdb.DuckDBPyConnection, df: pd.DataFrame, lo) -> pd.DataFrame:
    """Hours with no observed weather (future days, at serving time) get the region's
    average for that hour of day over the week before. A real deployment would plug
    in a weather forecast here."""
    missing = df["temperature_c"].isna()
    if not missing.any():
        return df
    recent = con.execute(f"""
        SELECT CASE region WHEN 'san_francisco' THEN 0 WHEN 'east_bay' THEN 1 ELSE 2 END AS region_code,
               hour(hour) AS hour_of_day,
               avg(temperature_c) AS temperature_c, avg(precipitation_mm) AS precipitation_mm, avg(wind_kmh) AS wind_kmh
        FROM staging.stg_weather
        WHERE hour >= (SELECT max(hour) FROM staging.stg_weather WHERE hour < TIMESTAMP '{lo}') - INTERVAL 7 DAYS
          AND hour < TIMESTAMP '{lo}'
        GROUP BY ALL""").df()
    filled = df.loc[missing, ["region_code", "hour_of_day"]].merge(recent, how="left", on=["region_code", "hour_of_day"])
    for c in WEATHER_FEATURES:
        df.loc[missing, c] = filled[c].to_numpy()
    return df


def history_spine(con: duckdb.DuckDBPyConnection, start: str, end: str, name: str = "spine") -> str:
    """All known station-hours with start <= hour < end."""
    con.execute(f"""CREATE OR REPLACE TEMP TABLE {name} AS
        SELECT station_id, hour FROM gold.station_hour
        WHERE hour >= TIMESTAMP '{start}' AND hour < TIMESTAMP '{end}'""")
    return name


def day_spine(con: duckdb.DuckDBPyConnection, day: date, station_ids: list[str] | None = None, name: str = "spine") -> str:
    """The 24 hours of `day` for each station that's still in service (or the given stations)."""
    where = "WHERE station_id IN (SELECT unnest(?::VARCHAR[]))" if station_ids else \
        "WHERE active_to >= (SELECT max(active_to) FROM silver.stations) - INTERVAL 14 DAYS"
    params = [station_ids] if station_ids else []
    con.execute(f"""CREATE OR REPLACE TEMP TABLE {name} AS
        SELECT station_id, unnest(generate_series(TIMESTAMP '{day}', TIMESTAMP '{day}' + INTERVAL 23 HOUR,
                                                  INTERVAL 1 HOUR)) AS hour
        FROM silver.stations {where}""", params)
    return name
