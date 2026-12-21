"""The pipeline end to end on synthetic data (built once, in conftest)."""

import json
from datetime import date, timedelta

import duckdb
import pandas as pd
from fastapi.testclient import TestClient

from bikedemand import features as F


def q(demo, sql):
    con = duckdb.connect(str(demo["paths"].warehouse), read_only=True)
    return con.execute(sql).fetchall()


def test_every_bad_row_is_quarantined_with_a_reason(demo):
    reasons = {r for (rs,) in q(demo, "SELECT rules_broken FROM silver.trips_quarantine") for r in rs}
    assert {"duplicate", "ends_before_start", "missing_time", "outside_bay_area"} <= reasons
    (bronze,), = q(demo, "SELECT count(*) FROM staging.stg_trips")
    (silver,), = q(demo, "SELECT count(*) FROM silver.trips")
    (quar,), = q(demo, "SELECT count(*) FROM silver.trips_quarantine")
    assert bronze == silver + quar


def test_dockless_trips_are_valid_but_not_station_demand(demo):
    (dockless,), = q(demo, "SELECT count(*) FROM silver.trips WHERE start_station_id IS NULL")
    assert dockless >= 1


def test_station_history_records_the_rename(demo):
    rows = q(demo, "SELECT version, station_name, is_current FROM silver.dim_station WHERE station_id = 'SF-C3' ORDER BY 1")
    assert [(v, c) for v, _, c in rows] == [(1, False), (2, True)]
    assert rows[1][1].endswith("(moved)")


def test_grid_is_complete_and_never_past_the_data(demo):
    (n, stations, first, last, last_trip), = q(demo, """
        SELECT count(*), count(DISTINCT station_id), min(hour), max(hour),
               (SELECT max(started_at) FROM silver.trips) FROM gold.station_hour""")
    assert last.date() == last_trip.date()
    (expected,), = q(demo, "SELECT sum(date_diff('hour', active_from, active_to) + 1) FROM silver.stations")
    assert n == expected


def test_features_never_see_the_last_24_hours(demo):
    """Change the demand in the 24 hours before a target hour: none of its features may move."""
    con = duckdb.connect(str(demo["paths"].warehouse))
    target_hour = pd.Timestamp("2026-04-15 17:00")
    con.execute(f"CREATE TEMP TABLE spine AS SELECT 'SF-A1' AS station_id, TIMESTAMP '{target_hour}' AS hour")
    before = F.build(con, "spine", "departures")
    con.begin()  # rolled back below, so the other tests see the real table
    con.execute(f"""UPDATE gold.station_hour SET departures = departures + 50
                    WHERE station_id = 'SF-A1' AND hour > TIMESTAMP '{target_hour}' - INTERVAL 24 HOURS
                      AND hour <= TIMESTAMP '{target_hour}'""")
    after = F.build(con, "spine", "departures")
    con.rollback()
    cols = F.STATION_FEATURES + F.CALENDAR_FEATURES
    pd.testing.assert_frame_equal(before[cols], after[cols])
    assert after["target"].iloc[0] == before["target"].iloc[0] + 50  # the target itself did change
    con.close()


def test_lifecycle_registered_and_promoted(demo):
    s = json.loads((demo["results"] / "lifecycle.json").read_text())
    rows = s["lifecycle"]
    assert {r["target"] for r in rows} == {"departures", "arrivals"}
    for r in rows:
        assert r["promoted"] and r["reason"] == "first model"
        # beats both baselines on the unseen month
        assert r["challenger"]["wape"] < r["baselines"]["seasonal_naive"]["wape"]
        assert r["challenger"]["wape"] < r["baselines"]["same_hour_4w"]["wape"]
    for f in ("wape_by_month.png", "busiest_station_week.png", "feature_importance.png", "summary.md"):
        assert (demo["results"] / f).exists()


def test_batch_forecast_written(demo):
    files = list(demo["paths"].predictions.glob("forecast_*.parquet"))
    df = pd.read_parquet(files[0])
    assert len(df) == 24 * df.station_id.nunique()
    assert (df[["departures", "arrivals"]] >= 0).all().all()


def test_api(demo):
    from bikedemand.api import create_app

    with TestClient(create_app(str(demo["home"]))) as c:
        models = c.get("/models").json()
        assert str(models["departures"]["version"]) == "1"
        r = c.get("/forecast/SF-A1")
        assert r.status_code == 200
        body = r.json()
        assert len(body["hours"]) == 24 and body["hours"][0]["hour"] == "00:00"
        assert body["hours"][0]["actual_departures"] is None  # tomorrow hasn't happened
        past = c.get("/forecast/SF-A1", params={"day": "2026-05-12"}).json()
        assert past["hours"][8]["actual_departures"] is not None
        assert c.get("/forecast/NOPE").status_code == 404
        far = (date.fromisoformat(body["day"]) + timedelta(days=5)).isoformat()
        assert c.get("/forecast/SF-A1", params={"day": far}).status_code == 422
        risk = c.get("/at-risk", params={"region": "san_francisco", "limit": 2}).json()
        assert len(risk["stations"]) == 2 and all(s["region"] == "san_francisco" for s in risk["stations"])
        assert c.get("/at-risk", params={"region": "mars"}).status_code == 422
        assert len(c.get("/stations", params={"region": "san_jose"}).json()) == 2
