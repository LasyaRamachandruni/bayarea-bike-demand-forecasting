# Bay Area bike-share demand forecasting

Day-ahead forecasts of departures and arrivals for every Bay Wheels station in San Francisco, the East Bay and San Jose. It's built end to end on real data: raw trip files, then a lakehouse, then features, models, a registry with a promotion gate, an API, and drift monitoring.

```mermaid
flowchart LR
  s3[("Bay Wheels<br/>public S3<br/>monthly zips")] -->|list, ETag manifest,<br/>schema contract| bronze
  om[("Open-Meteo<br/>hourly weather")] --> bronze
  subgraph lake["DuckDB lakehouse (dbt)"]
    bronze["bronze<br/>Parquet, all text"] --> staging --> silver
    silver["silver<br/>trips · quarantine<br/>station history (SCD2)"] --> gold["gold<br/>station × hour grid<br/>zero-filled, + weather"]
  end
  gold --> feats["features.build()<br/>same code for<br/>training and serving"]
  feats --> train["LightGBM (Poisson)<br/>vs 2 baselines"]
  train --> reg[("MLflow registry<br/>@champion")]
  reg -->|gate: beat champion<br/>on an unseen month| reg
  reg --> api["FastAPI<br/>/forecast · /at-risk"]
  feats --> api
  reg --> mon["monitoring<br/>error on new month,<br/>PSI drift"]
```

**Data engineering**
- Idempotent ingestion: the bucket is listed (its file names are inconsistent) and an ETag manifest means only new or republished months are downloaded.
- A schema contract: a file missing a column stops the run and names it.
- Every bad row is quarantined with its reasons (missing time, ends before it starts, longer than 24 h, outside the Bay Area, duplicate), never silently dropped.
- Station renames are kept as history (SCD type 2).
- A zero-filled station × hour grid, so "no trips" is a 0 and not a missing row.
- dbt data tests check that every raw row lands in exactly one place, that gold adds up to silver, and that the quarantine rate stays under 5%.

**ML engineering**
- One feature function for training and serving, with a test that proves no feature can see the 24 hours before the hour it forecasts.
- LightGBM with a Poisson objective, compared every month with two baselines (same hour last week; the 4-week same-hour mean).
- A monthly lifecycle:
  - score the champion on the new month and check drift (PSI);
  - train a challenger on the 6 months before;
  - promote it only if it beats the champion on that same unseen month by 1% and beats the baseline.
- MLflow tracking and model registry, with `@champion` aliases.
- A FastAPI service that loads the champions and ranks the stations expected to lose the most bikes tomorrow.

## Results

_Filled in by the pipeline run on real data (see below)._

## Run it

```bash
pip install -e ".[dev]"
make demo      # the whole pipeline on synthetic data, no network, about 40 s
make run       # real data: 13 months of trips + weather, dbt, 3-month lifecycle, a forecast
make serve     # API on :8000   (curl localhost:8000/at-risk?region=san_jose)
make mlflow    # MLflow UI on :5000
make test      # ruff + 16 tests, including the pipeline end to end on synthetic data
```

Or with Docker: `docker compose run --rm pipeline`, then `docker compose up api mlflow`.

The [`Pipeline on real data`](.github/workflows/pipeline.yml) workflow runs the real pipeline every month on GitHub Actions and keeps the results and the MLflow registry as artifacts.

## What's where

| Path | What |
|---|---|
| `src/bikedemand/ingest.py` | Bucket listing, ETag manifest, schema contract, bronze Parquet |
| `src/bikedemand/weather.py` | Open-Meteo hourly weather per region |
| `dbt/models/` | staging → silver (`trips_checked`, `trips`, `trips_quarantine`, `dim_station`, `stations`) → gold (`station_hour`, `daily_system`) |
| `dbt/tests/` | Row reconciliation, quarantine rate, gold vs silver |
| `src/bikedemand/features.py` | The one feature function, for training and serving |
| `src/bikedemand/modeling.py` | LightGBM, baselines, metrics, PSI drift |
| `src/bikedemand/lifecycle.py` | Monitor → challenge → gate → promote, with MLflow |
| `src/bikedemand/forecast.py`, `api.py` | Day-ahead forecasts and the API |
| `src/bikedemand/synthetic.py` | Fake data in the exact Bay Wheels format, for tests and the demo |
| `docs/design.md` | Why each choice, and the limits |
| `docs/interview-notes.md` | Questions this project answers |

Trip data: [Lyft Bay Wheels System Data](https://www.lyft.com/bikes/bay-wheels/system-data), under the Bay Wheels data license. Weather: [Open-Meteo](https://open-meteo.com/) (CC BY 4.0).
