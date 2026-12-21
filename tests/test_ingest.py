import json

import duckdb
import pytest

from bikedemand import synthetic
from bikedemand.config import TRIP_COLUMNS, paths
from bikedemand.ingest import MONTH_KEY, LocalSource, SchemaError, SourceFile, ingest, pick_monthly


@pytest.mark.parametrize("key, month", [
    ("202509-baywheels-tripdata.csv.zip", "202509"),
    ("202510-baywheels-tripdata.zip", "202510"),
    ("202609-lyftbikes-tripdata.zip", "202609"),
])
def test_bucket_names_seen_in_the_wild(key, month):
    assert MONTH_KEY.match(key).group(1) == month


def test_not_trip_files():
    for key in ["index.html", "201801-fordgobike-tripdata.csv", "202001-baywheels-tripdata.csv.zip.bak"]:
        assert not MONTH_KEY.match(key)


def test_one_file_per_month_largest_wins():
    files = [SourceFile("a", "202601", "e1", 10), SourceFile("b", "202601", "e2", 20), SourceFile("c", "202602", "e3", 5)]
    assert {m: f.key for m, f in pick_monthly(files).items()} == {"202601": "b", "202602": "c"}


def test_idempotent_and_relands_changed_files(tmp_path):
    src = tmp_path / "src"
    for i, m in enumerate(["202601", "202602", "202603"]):
        synthetic.write_month_zip(src, m, name_style=i)
    p = paths(tmp_path / "home")
    first = ingest(p, LocalSource(src), log=lambda *a: None)
    assert set(first["landed"]) == {"202601", "202602", "202603"}
    again = ingest(p, LocalSource(src), log=lambda *a: None)
    assert again["landed"] == {} and len(again["unchanged"]) == 3

    # Lyft republishes February: only February is loaded again
    synthetic.write_month_zip(src, "202602", name_style=1, seed=99)
    third = ingest(p, LocalSource(src), log=lambda *a: None)
    assert list(third["landed"]) == ["202602"]
    manifest = json.loads((p.raw / "manifest.json").read_text())
    assert manifest["202602"]["rows"] == third["landed"]["202602"]

    # a smaller window drops months that fell out of it
    ingest(p, LocalSource(src), months=2, log=lambda *a: None)
    assert sorted(d.name for d in (p.bronze / "trips").iterdir()) == ["month=202602", "month=202603"]


def test_bronze_keeps_text_and_lineage(tmp_path):
    src = tmp_path / "src"
    synthetic.write_month_zip(src, "202601")
    p = paths(tmp_path / "home")
    ingest(p, LocalSource(src), log=lambda *a: None)
    con = duckdb.connect()
    rel = con.execute(f"DESCRIBE SELECT * FROM '{p.bronze}/trips/month=202601/trips.parquet'").fetchall()
    cols = {r[0]: r[1] for r in rel}
    assert [c for c in cols if c in TRIP_COLUMNS] == TRIP_COLUMNS
    assert all(cols[c] == "VARCHAR" for c in TRIP_COLUMNS)
    assert {"source_file", "loaded_at"} <= set(cols)


def test_schema_drift_fails_loudly(tmp_path):
    import io
    import zipfile

    src = tmp_path / "src"
    src.mkdir()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("202601.csv", "ride_id,started_at,ended_at\nx,2026-01-01 08:00:00,2026-01-01 08:10:00\n")
    (src / "202601-baywheels-tripdata.zip").write_bytes(buf.getvalue())
    with pytest.raises(SchemaError, match="missing columns"):
        ingest(paths(tmp_path / "home"), LocalSource(src), log=lambda *a: None)


def test_volume_check():
    from bikedemand.ingest import check_volumes

    rows = {"202601": 500_000, "202602": 480_000, "202603": 520_000, "202604": 150_000, "202605": 510_000}
    bad = check_volumes(rows, ["202604", "202605"])
    assert len(bad) == 1 and bad[0].startswith("202604")


def test_truncated_month_stops_the_load(tmp_path):
    from bikedemand.ingest import VolumeError

    src = tmp_path / "src"
    for i, m in enumerate(["202601", "202602", "202603"]):
        synthetic.write_month_zip(src, m, name_style=i)
    p = paths(tmp_path / "home")
    ingest(p, LocalSource(src), log=lambda *a: None)
    # Lyft republishes April... with a fraction of the rows
    import csv
    import io
    import zipfile

    rows = synthetic.month_trips("202604")[:300]
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=TRIP_COLUMNS)
    w.writeheader()
    w.writerows(rows)
    with zipfile.ZipFile(src / "202604-baywheels-tripdata.zip", "w") as z:
        z.writestr("202604.csv", buf.getvalue())
    with pytest.raises(VolumeError, match="202604"):
        ingest(p, LocalSource(src), log=lambda *a: None)
    assert not list((p.bronze / "trips").glob("month=202604/*.parquet"))  # rejected month not left in bronze
    report = ingest(p, LocalSource(src), log=lambda *a: None, allow_volume_anomaly=True)
    assert report["volume_anomalies"]
