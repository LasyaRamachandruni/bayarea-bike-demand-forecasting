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


def bundle_client(demo, keys: str | None = None):
    import os

    from bikedemand.api import create_app

    if keys:
        os.environ["API_KEYS"] = keys
    else:
        os.environ.pop("API_KEYS", None)
    return TestClient(create_app(str(demo["home"] / "serving")))


def test_bundle_is_self_contained(demo):
    b = demo["home"] / "serving"
    manifest = json.loads((b / "manifest.json").read_text())
    assert sorted(p.name for p in (b / "models").iterdir()) == ["arrivals.txt", "departures.txt"]
    assert manifest["models"]["departures"]["version"] == "1"
    assert manifest["data_fingerprint"] != "none" and manifest["forecast_day"] > manifest["data_last_day"]
    preds = pd.read_parquet(b / "predictions.parquet")
    assert len(manifest["precomputed_days"]) == 6  # the next day + the last 5 days the snapshot supports
    assert len(preds) == 24 * manifest["stations"] * 6


def test_api(demo):
    with bundle_client(demo) as c:
        m = c.get("/v1/model").json()
        day = date.fromisoformat(m["forecast_day"])
        r = c.get("/v1/forecast/SF-A1")
        assert r.status_code == 200 and r.headers["x-request-id"]
        body = r.json()
        assert body["precomputed"] is True and body["day"] == str(day)
        assert len(body["hours"]) == 24 and body["hours"][0]["hour"] == "00:00"
        assert body["hours"][8]["actual_departures"] is None  # tomorrow hasn't happened

        # an earlier day: precomputed too, with what actually happened alongside
        past = c.get("/v1/forecast/SF-A1", params={"day": str(day - timedelta(days=2))}).json()
        assert past["precomputed"] is True and past["hours"][8]["actual_departures"] is not None
        too_old = c.get("/v1/forecast/SF-A1", params={"day": str(day - timedelta(days=20))})
        assert too_old.status_code == 422 and "earliest" in too_old.json()["detail"]
        assert c.get("/v1/forecast/SF-A1", params={"day": str(day + timedelta(days=3))}).status_code == 422
        assert c.get("/v1/forecast/NOPE").status_code == 404

        risk = c.get("/v1/at-risk", params={"region": "san_francisco", "limit": 2}).json()
        assert len(risk["stations"]) == 2 and all(s["region"] == "san_francisco" for s in risk["stations"])
        assert c.get("/v1/at-risk", params={"region": "mars"}).status_code == 422
        assert len(c.get("/v1/stations", params={"region": "san_jose"}).json()) == 2
        assert c.get("/at-risk").status_code == 200  # old path still works

        assert c.get("/healthz").json() == {"status": "ok"}
        ready = c.get("/readyz")
        assert ready.status_code == 200  # stale data is reported, never a reason to drop out of service
        assert ready.json()["stale"] == (ready.json()["data_age_days"] > 45)
        metrics = c.get("/metrics").text
        assert 'api_forecasts_total{source="precomputed"}' in metrics
        assert 'route="/v1/forecast/{station_id}"' in metrics


def test_precomputed_matches_on_demand(demo):
    """The batch table and the live code path must agree: same features, same models."""
    from bikedemand.bundle import Bundle
    from bikedemand.forecast import forecast_day

    b = Bundle.load(demo["home"] / "serving")
    cols = ["station_id", "hour", "departures", "arrivals", "cumulative_net_flow"]
    for day, pre in b.predictions.items():
        live = forecast_day(b.db.cursor(), b.models, day)
        pd.testing.assert_frame_equal(live[cols].reset_index(drop=True), pre[cols].reset_index(drop=True))
    # and a station subset comes back in the same shape as the full table
    fc, precomputed = b.forecast(b.forecast_day, ["SF-B2"])
    assert precomputed and len(fc) == 24 and set(fc.station_id) == {"SF-B2"}


def test_api_keys(demo):
    with bundle_client(demo, keys="k1,k2") as c:
        assert c.get("/v1/stations").status_code == 401
        assert c.get("/v1/stations", headers={"X-API-Key": "nope"}).status_code == 401
        assert c.get("/v1/stations", headers={"X-API-Key": "k2"}).status_code == 200
        assert c.get("/healthz").status_code == 200  # probes never need a key
    with bundle_client(demo) as c:
        assert c.get("/v1/stations").status_code == 200
