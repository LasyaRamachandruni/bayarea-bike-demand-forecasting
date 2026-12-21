"""Command line: each pipeline step on its own, or all of them.

    bikedemand ingest --months 16        # Bay Wheels trips -> bronze
    bikedemand weather                   # Open-Meteo hourly weather -> bronze
    bikedemand transform                 # dbt build: silver, gold, data tests
    bikedemand replay --last 3           # monthly lifecycle for the last 3 months
    bikedemand export                    # serving bundle from the @champion models -> serving/
    bikedemand forecast                  # batch forecast for the next day -> predictions/
    bikedemand run --months 16 --last 3  # all of the above, then results/
    bikedemand demo                      # the same on synthetic data, no network
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import duckdb

from .config import REPO_ROOT, paths


def _ingest(p, months, source=None, allow_volume_anomaly=False):
    from .ingest import S3Source, ingest

    return ingest(p, source or S3Source(), months=months, allow_volume_anomaly=allow_volume_anomaly)


def _weather(p, fetch=None):
    from .weather import ingest_weather, open_meteo

    first = sorted(x.name.split("=")[1] for x in (p.bronze / "trips").glob("month=*"))
    start = f"{first[0][:4]}-{first[0][4:]}-01"
    end = str(date.today() - timedelta(days=6))  # the archive lags by a few days
    return ingest_weather(p, start, end, fetch or open_meteo)


def _export(p, out: Path | None = None):
    from .bundle import export

    return export(p, out or p.home / "serving")


def _forecast(p, day=None):
    """Batch forecast for every station from the registry's champions."""
    import mlflow
    import mlflow.lightgbm

    from .config import MODEL_NAME, TARGETS
    from .forecast import at_risk, forecast_day, last_data_day

    mlflow.set_tracking_uri(p.mlflow_uri)
    models = {t: mlflow.lightgbm.load_model(f"models:/{MODEL_NAME[t]}@champion") for t in TARGETS}
    con = duckdb.connect(str(p.warehouse), read_only=True)
    day = day or last_data_day(con) + timedelta(days=1)
    t = time.perf_counter()
    fc = forecast_day(con, models, day)
    secs = time.perf_counter() - t
    out = p.predictions / f"forecast_{day}.parquet"
    fc.to_parquet(out, index=False)
    stations = con.execute("SELECT station_id, station_name, region FROM silver.stations").df()
    top = at_risk(fc, stations, 5)
    print(f"forecast for {day}: {fc.station_id.nunique()} stations x 24 h in {secs:.1f} s -> {out}")
    print(top[["station_id", "station_name", "region", "lowest_cumulative_net_flow", "lowest_at"]].to_string(index=False))
    return {"day": str(day), "stations": int(fc.station_id.nunique()), "seconds": round(secs, 2),
            "top_drain": top.astype(str).to_dict("records")}


def _results(p, rows, out: Path, extra: dict):
    from .report import markdown, write

    summary = write(p, rows, out)
    summary.update(extra)
    (out / "lifecycle.json").write_text(json.dumps(summary, indent=2, default=str))
    (out / "summary.md").write_text(markdown(summary) + "\n")
    print(markdown(summary))


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="bikedemand")
    ap.add_argument("--home", help="data folder (default $BIKEDEMAND_HOME or ./data)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("ingest")
    s.add_argument("--months", type=int, default=16)
    s.add_argument("--allow-volume-anomaly", action="store_true", help="load a month even if its row count looks wrong")
    sub.add_parser("weather")
    sub.add_parser("transform")
    s = sub.add_parser("replay")
    s.add_argument("--last", type=int, default=3)
    s.add_argument("--train-months", type=int, default=12)
    s = sub.add_parser("forecast")
    s.add_argument("--day", type=date.fromisoformat)
    s = sub.add_parser("export")
    s.add_argument("--out", type=Path)
    for name in ("run", "demo"):
        s = sub.add_parser(name)
        s.add_argument("--months", type=int, default=16 if name == "run" else 6)
        s.add_argument("--last", type=int, default=3 if name == "run" else 2)
        s.add_argument("--train-months", type=int, default=12 if name == "run" else 3)
        s.add_argument("--results", type=Path, default=REPO_ROOT / "results")
        s.add_argument("--allow-volume-anomaly", action="store_true")
    a = ap.parse_args(argv)
    p = paths(a.home).ensure()

    if a.cmd == "ingest":
        print(json.dumps(_ingest(p, a.months, allow_volume_anomaly=a.allow_volume_anomaly), indent=2))
    elif a.cmd == "weather":
        _weather(p)
    elif a.cmd == "transform":
        from .transform import dbt_build

        dbt_build(p)
    elif a.cmd == "replay":
        from .lifecycle import replay

        print(json.dumps(replay(p, a.last, train_months=a.train_months), indent=2, default=str))
    elif a.cmd == "forecast":
        _forecast(p, a.day)
    elif a.cmd == "export":
        print(json.dumps(_export(p, a.out), indent=2))
    elif a.cmd in ("run", "demo"):
        from .lifecycle import replay
        from .transform import dbt_build

        timings = {}
        t = time.perf_counter()
        if a.cmd == "demo":
            from .ingest import LocalSource
            from .synthetic import fake_weather, write_month_zip

            src = p.home / "synthetic_source"
            months = [f"2026{m:02d}" for m in range(1, a.months + 1)]
            for i, m in enumerate(months):
                if not any(src.glob(f"{m}-*.zip")):
                    write_month_zip(src, m, name_style=i)
            _ingest(p, a.months, LocalSource(src))
            from .weather import ingest_weather

            ingest_weather(p, "2026-01-01", f"2026-{a.months:02d}-28", fake_weather)
        else:
            _ingest(p, a.months, allow_volume_anomaly=a.allow_volume_anomaly)
            timings["ingest_s"] = round(time.perf_counter() - t, 1)
            _weather(p)
        timings["ingest_and_weather_s"] = round(time.perf_counter() - t, 1)
        t = time.perf_counter()
        dbt_build(p)
        timings["dbt_build_s"] = round(time.perf_counter() - t, 1)
        t = time.perf_counter()
        rows = replay(p, a.last, train_months=a.train_months)
        timings["replay_s"] = round(time.perf_counter() - t, 1)
        fc = _forecast(p)
        manifest = _export(p)
        _results(p, rows, a.results, {"timings": timings, "batch_forecast": fc, "bundle": manifest,
                                      "synthetic": a.cmd == "demo"})
    return None


if __name__ == "__main__":
    main()
    sys.exit(0)
