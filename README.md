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
  reg --> mon["monitoring<br/>error on new month,<br/>PSI drift"]
  reg --> bundle["serving bundle<br/>models · 35-day snapshot<br/>precomputed forecasts"]
  bundle --> img["API image<br/>GHCR, one tag per bundle"]
  img --> k8s["Kubernetes<br/>Helm: HPA, PDB, probes"]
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
  - train a challenger on the 12 months before;
  - promote it only if it beats the champion on that same unseen month by 1% and beats the baseline.
- MLflow tracking and model registry, with `@champion` aliases.
- A FastAPI service that ranks the stations expected to lose the most bikes tomorrow.

**Production**
- **Serving is separate from training.** The pipeline exports a *bundle*: the champion models, 35 days of feature history, and every forecast the API can serve, precomputed. The API image contains the bundle and the serving dependencies only, with no MLflow or dbt.
- **One image per bundle.** Images are published to GHCR as `data-<last day>-<git sha>`. Rollback means deploying the previous tag.
- **Measured under load in every run.** The load test fails the run on any error. A test proves the precomputed forecasts equal a live recompute.
- **Operable:**
  - Prometheus metrics, JSON logs with request IDs, and optional API keys;
  - liveness and readiness probes, where readiness deliberately ignores staleness;
  - a Helm chart with autoscaling, a disruption budget and a locked-down security context.
- **Pipeline safeguards:**
  - a schema contract on every file;
  - a row-volume check that refuses a truncated month;
  - a data freshness test;
  - git SHA and data fingerprint on every model and bundle;
  - a GitHub issue opened automatically when a run fails or monitoring flags the champion.
- **Supply chain:** hashed lockfiles, Dependabot, a vulnerability scan of the image, ruff, mypy and 92% test coverage in CI.
- **[Runbook](docs/runbook.md)** with service levels, alerts and what to do for each.

## Real time: will this station run out of bikes in 30 minutes?

The batch side can't see dock counts. The streaming side reads Bay Wheels' live feed and answers the operational question ([design](docs/streaming.md)):
- **Pipeline:** collector → Kafka (Redpanda) → micro-batch processor → Apache Iceberg, plus a Redis online store that the risk API reads.
- **Exactly once without Kafka transactions:** the processor stores its Kafka offsets in the Iceberg snapshot, in the same commit as the data. A crash-and-restart test checks that every message lands once, against a real broker in CI.
- **Handles messy event streams:**
  - duplicates from collector restarts;
  - out-of-order reports, using per-partition watermarks;
  - invalid events.

  All of them land in bronze with an `issue` label, never silently dropped.
- **One feature function for training and serving,** checked minute by minute. Labels are defined only where the past hour and the next 30 minutes are known, so collector gaps don't become fake data.
- **Free continuous collection:** GitHub Actions runs the whole stack every 6 hours on the live feed, exports each hour to Parquet, and retrains daily.

```bash
bikestream simulate --days 4          # the whole thing on a simulated feed, no network
docker compose --profile stream up    # live feed -> Redpanda -> Iceberg + Redis; risk API on :8100
curl "localhost:8100/v1/risk?limit=10"
```

Live collection started on 2026-12-21.

**Result on 2.6 days of live data** (trained 2026-12-24). The model learned from 926k check-ins from 647 stations, collected Dec 21–24, 2026. GitHub runs the 6-hourly collection jobs late, so about 4 of every 6 hours are collected. The coverage rules keep the gaps out of the labels.

The test set is the last quarter of the period, 5:15 PM Dec 23 – 9:10 AM Dec 24 Pacific: 64,995 station-minutes, of which 207 (0.3%) ran out within 30 minutes. It is mostly night and a holiday-week morning, so run-outs are rare.

| On the test hours | Average precision | Precision@20 |
|---|---|---|
| **Model** | **0.126** | **0.054** |
| Fewest bikes first | 0.033 | 0.049 |
| Where the 30-min trend lands | 0.037 | 0.042 |

- **Ranking:** the model's average precision is 3.8× the best rule's.
- **Top of the list:** precision@20 is barely ahead of "fewest bikes first". Overnight, far fewer than 20 stations run out in any 30 minutes, so every method's top 20 is mostly false alarms.
- **Calibration:** above 0.1, the model's probabilities are about twice the real rate. A calibration step on a held-out day is the next change.
- **Compared with the first result:** on one day of data, tested on a weekday afternoon, average precision was 0.245 against 0.153 for the best rule. The numbers move with the hours tested; a test set with several busy afternoons needs more days of collection.

## Results on real data

From the [`Pipeline on real data`](.github/workflows/pipeline.yml) workflow on GitHub Actions, 2026-12-21, on 2 CPUs. It used 16 months of Bay Wheels trips (Aug 2025 – Nov 2026) and hourly weather for three regions.

**The data:**
- 7,825,326 raw rows became 7,822,892 valid trips.
- 2,434 rows were quarantined (0.03%):
  - 2,240 rides longer than 24 h;
  - 145 that end before they start;
  - 35 duplicates;
  - 17 outside the Bay Area.
- 909,911 dockless e-bike trips.
- 685 stations, 67 of them renamed at least once (kept as history).
- 7.3 million station-hours.
- dbt builds every model and runs all 17 data tests in 23 seconds.

**The model,** scored on each month after it was trained (WAPE = total error / total trips, lower is better):

| test month | target | LightGBM | same hour last week | 4-week same-hour mean | weekday rush hours |
|---|---|---|---|---|---|
| Sep 2026 | departures | **0.612** | 0.774 | 0.654 | 0.462 |
| Oct 2026 | departures | **0.601** | 0.756 | 0.639 | 0.454 |
| Nov 2026 | departures | **0.721** | 0.954 | 0.873 | 0.573 |
| Sep 2026 | arrivals | **0.606** | 0.749 | 0.636 | 0.446 |
| Oct 2026 | arrivals | **0.586** | 0.736 | 0.624 | 0.433 |
| Nov 2026 | arrivals | **0.714** | 0.935 | 0.859 | 0.554 |

![Error by month, model vs baselines](results/wape_by_month.png)

The model is 19–24% better than "same hour last week" and 5–17% better than the 4-week average, every month. Station-hours are small, noisy counts (mostly 0–3 trips), so a WAPE of 0.6 is a long way from useless. At the busy hours rebalancing cares about, the error is lower (0.43–0.57).

![Forecast vs actual, Caltrain station, Thanksgiving week](results/busiest_station_week.png)

**What monitoring caught: November.** The first run trained each model on the 6 months before the test month. In November the error jumped (departures WAPE 0.60 → 0.78), and forecasts were 18% too high overall. Monitoring flagged it on both counts:
- temperature drift: PSI 0.46 against training, where 0.25 counts as a large shift;
- the champion's error was 1.20× its own test error.

The gate also refused the new challenger, because it was worse than the champion. The cause: a model trained only on spring and summer had never seen cold weather, short days or Thanksgiving. With a 12-month window, November error fell 7% and the 18% overforecast became −2%, while September and October stayed the same. So 12 months is now the default. The 6-month run is kept in [`results/train-window-6m`](results/train-window-6m/summary.md).

| November 2026 | 6-month training window | 12-month training window |
|---|---|---|
| departures WAPE | 0.775 | **0.721** |
| arrivals WAPE | 0.767 | **0.714** |
| bias, departures | +17.7% | **−1.8%** |
| bias, arrivals | +18.1% | **+2.3%** |

**The gate in action.** Over three months the registry promoted a new departures model once, in November: 0.721 vs the champion's 0.730. It rejected three challengers that weren't at least 1% better (full table in [`results/summary.md`](results/summary.md)).

**Serving, measured on the published image.** The pipeline built the API image with this bundle: data through Nov 30, 665 stations, and departures model v3 with arrivals v1 inside. It ran the image and load-tested it before publishing it as `ghcr.io/lasyaramachandruni/bayarea-bike-demand-api:data-2026-11-30-b1d0de6` ([load_test.json](results/load_test.json), on the 4-CPU GitHub runner):

| 100 req/s for 60 s, 6,000 requests | p50 | p95 | p99 | errors |
|---|---|---|---|---|
| all routes | **3.6 ms** | 7.5 ms | **8.5 ms** | **0** |
| one station's forecast | 3.5 ms | 4.0 ms | 4.2 ms | 0 |
| at-risk ranking (all stations of a region) | 7.5 ms | 8.7 ms | 9.1 ms | 0 |

The container used 299 MiB of memory. Getting here took two fixes, both in [docs/design.md](docs/design.md):
- precomputing every servable day, so no request computes features;
- installing `uvicorn[standard]`. Without its compiled HTTP parser, each keep-alive request waited an extra ~40 ms. That stall shows up only when timing from the client.

One batch run forecasts all 665 active stations for the next 24 hours in 3.1 s. The API's [`/at-risk`](results/api_at_risk_sf.json) answer for San Francisco on Dec 1 starts with the San Francisco Caltrain station on Townsend St: about 163 departures, 126 arrivals and a net loss of 36 bikes by the end of the day.

**Limits** (more in [docs/design.md](docs/design.md)):
- Training uses *observed* weather; serving uses the past week's averages instead of a forecast.
- Trip files don't include dock counts, so the API ranks drain, not "empty at 8 am".
- Lyft publishes data monthly, so models are monthly too.

## Run it

```bash
pip install -e ".[dev]"
make demo      # the whole pipeline on synthetic data, no network, about 40 s
make run       # real data: 16 months of trips + weather, dbt, 3-month lifecycle, a forecast (~40 min on 2 CPUs)
make export    # a serving bundle from the @champion models -> data/serving
make serve     # API on :8000   (curl localhost:8000/v1/at-risk?region=san_jose; docs at /docs)
make image     # the API image with the bundle baked in
make mlflow    # MLflow UI on :5000
make test      # ruff + 16 tests, including the pipeline end to end on synthetic data
```

Or run the published image, with real forecasts inside:

```bash
docker run --rm -p 8000:8000 ghcr.io/lasyaramachandruni/bayarea-bike-demand-api:latest
curl "localhost:8000/v1/at-risk?region=san_francisco&limit=5"
```

Deploy to Kubernetes with `helm install api deploy/helm/bike-demand-api --set image.tag=<tag>`.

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
| `src/bikedemand/forecast.py` | Day-ahead forecasts, the same code for batch and API |
| `src/bikedemand/bundle.py`, `api.py` | The serving bundle, and the API that serves it |
| `docker/serve.Dockerfile`, `deploy/helm/` | The API image (bundle baked in) and its Helm chart |
| `scripts/loadtest.py` | Fixed-rate load test, run against every new image |
| `requirements/*.lock` | Hashed lockfiles: serve (image), pipeline, dev |
| `docs/runbook.md` | How it runs, service levels, alerts and what to do |
| `src/bikestream/` | Real time: GBFS collector, Kafka, exactly-once processor into Iceberg, online store, model, risk API |
| `docs/streaming.md` | The streaming design: exactly once, watermarks, gaps, evaluation |
| `src/bikedemand/synthetic.py` | Fake data in the exact Bay Wheels format, for tests and the demo |
| `docs/design.md` | Why each choice, and the limits |
| `docs/interview-notes.md` | Questions this project answers |

Trip data: [Lyft Bay Wheels System Data](https://www.lyft.com/bikes/bay-wheels/system-data), under the Bay Wheels data license. Weather: [Open-Meteo](https://open-meteo.com/) (CC BY 4.0).
