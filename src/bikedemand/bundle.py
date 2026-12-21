"""The serving bundle: everything the API needs, and nothing else.

    bundle/
      manifest.json          model versions and test error, data window, lineage
      models/departures.txt  LightGBM boosters, native text format
      models/arrivals.txt
      snapshot.duckdb        the last 35 days of gold.station_hour, stations, weather:
                             enough history for any feature of the next day
      predictions.parquet    forecasts for every station and every day the snapshot can
                             serve (the next day, and the last few days for comparison
                             with what happened), precomputed

Exported by the pipeline from the MLflow registry's @champion models. The API
loads only this folder: no MLflow, no dbt, no warehouse, so the serving image
is small and a deploy is "ship a new bundle". The bundle is immutable; a new
model or new data means a new bundle and a rolling restart.
"""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import lightgbm as lgb
import pandas as pd

from .config import MODEL_NAME, TARGETS, Paths
from .forecast import add_flows, first_forecastable_day, forecast_day, last_data_day
from .lineage import data_fingerprint, git_sha

SNAPSHOT_DAYS = 35
FORMAT_VERSION = 1


def export(p: Paths, out: Path, log=print) -> dict:
    import mlflow
    import mlflow.lightgbm
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(p.mlflow_uri)
    client = MlflowClient()
    tmp = out.with_name(out.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    (tmp / "models").mkdir(parents=True)

    models, model_info = {}, {}
    for t in TARGETS:
        v = client.get_model_version_by_alias(MODEL_NAME[t], "champion")
        booster = mlflow.lightgbm.load_model(f"models:/{MODEL_NAME[t]}@champion")
        booster.save_model(str(tmp / "models" / f"{t}.txt"))
        models[t] = booster
        run = client.get_run(v.run_id)
        model_info[t] = {"name": MODEL_NAME[t], "version": str(v.version), "run_id": v.run_id,
                         "test_month": run.data.params.get("test_month"),
                         "train_start": run.data.params.get("train_start"), "train_end": run.data.params.get("train_end"),
                         "test_wape": v.tags.get("test_wape"), "gate_reason": v.tags.get("gate_reason")}

    wh = duckdb.connect(str(p.warehouse))  # not read-only: a read-only connection can't attach a file to write
    last = last_data_day(wh)
    start = last - timedelta(days=SNAPSHOT_DAYS - 1)
    # Copy from the warehouse connection already open (DuckDB won't open one file twice in a process).
    wh.execute(f"ATTACH '{tmp / 'snapshot.duckdb'}' AS snap")
    for schema in ("gold", "silver", "staging"):
        wh.execute(f"CREATE SCHEMA snap.{schema}")
    wh.execute(f"CREATE TABLE snap.gold.station_hour AS SELECT * FROM gold.station_hour WHERE hour >= TIMESTAMP '{start}'")
    wh.execute("CREATE TABLE snap.silver.stations AS SELECT * FROM silver.stations")
    wh.execute(f"CREATE TABLE snap.staging.stg_weather AS SELECT * FROM staging.stg_weather WHERE hour >= TIMESTAMP '{start}'")
    wh.execute("DETACH snap")
    wh.close()
    snap = duckdb.connect(str(tmp / "snapshot.duckdb"))

    # Every request should be a lookup: precompute all days this snapshot can forecast.
    day = last + timedelta(days=1)
    days = [first_forecastable_day(snap) + timedelta(days=i)
            for i in range((day - first_forecastable_day(snap)).days + 1)]
    fc = pd.concat([forecast_day(snap, models, d).assign(day=d) for d in days], ignore_index=True)
    fc.to_parquet(tmp / "predictions.parquet", index=False)
    snap.close()

    manifest = {
        "format_version": FORMAT_VERSION,
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "git_sha": git_sha(),
        "data_fingerprint": data_fingerprint(p),
        "data_last_day": str(last),
        "snapshot_first_day": str(start),
        "forecast_day": str(day),
        "precomputed_days": [str(d) for d in days],
        "stations": int(fc[fc.day == day].station_id.nunique()),
        "models": model_info,
    }
    (tmp / "manifest.json").write_text(json.dumps(manifest, indent=2))
    shutil.rmtree(out, ignore_errors=True)
    tmp.rename(out)  # the bundle appears whole or not at all
    log(f"bundle -> {out}: forecast day {day}, {manifest['stations']} stations, "
        f"departures v{model_info['departures']['version']}, arrivals v{model_info['arrivals']['version']}")
    return manifest


@dataclass
class Bundle:
    path: Path
    manifest: dict
    models: dict[str, lgb.Booster]
    db: duckdb.DuckDBPyConnection
    predictions: dict[date, pd.DataFrame]
    stations: pd.DataFrame

    @classmethod
    def load(cls, path: str | Path) -> Bundle:
        path = Path(path)
        manifest = json.loads((path / "manifest.json").read_text())
        if manifest.get("format_version") != FORMAT_VERSION:
            raise ValueError(f"bundle format {manifest.get('format_version')}, expected {FORMAT_VERSION}")
        models = {t: lgb.Booster(model_file=str(path / "models" / f"{t}.txt")) for t in TARGETS}
        db = duckdb.connect(str(path / "snapshot.duckdb"), read_only=True)
        preds = pd.read_parquet(path / "predictions.parquet")
        # one frame per day, with flows, indexed by station for fast lookups
        by_day = {d: add_flows(g.drop(columns="day")).set_index("station_id", drop=False)
                  for d, g in preds.groupby("day")}
        stations = db.execute("SELECT station_id, station_name, region, lat, lng FROM silver.stations").df()
        return cls(path, manifest, models, db, by_day, stations)

    @property
    def forecast_day(self) -> date:
        return date.fromisoformat(self.manifest["forecast_day"])

    def forecast(self, day: date, station_ids: list[str] | None = None) -> tuple[pd.DataFrame, bool]:
        """(forecast, precomputed?). Precomputed days are a lookup; any other day is computed
        on demand with the same features and models (and rejected if the snapshot can't support it)."""
        if day in self.predictions:
            fc = self.predictions[day]
            if station_ids is not None:
                fc = fc.loc[[s for s in station_ids if s in fc.index]]
            return fc.reset_index(drop=True), True
        return forecast_day(self.db.cursor(), self.models, day, station_ids), False
