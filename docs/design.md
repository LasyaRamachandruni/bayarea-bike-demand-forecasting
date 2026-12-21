# Design notes

## The problem

Bike-share operators move bikes overnight and during the day so stations don't run empty (no bikes to rent) or full (nowhere to return one). To plan that, they need to know how many bikes each station will lose or gain, hour by hour, tomorrow. This project forecasts departures and arrivals for every Bay Wheels station (San Francisco, the East Bay and San Jose), 24 hours ahead. It then ranks the stations expected to lose the most bikes.

## Data engineering

**Finding the files.** Lyft publishes one zip per month in a public S3 bucket, but the names aren't consistent: `202509-baywheels-tripdata.csv.zip`, `202510-baywheels-tripdata.zip`, `202609-lyftbikes-tripdata.zip`. Building names from a pattern breaks, so the pipeline lists the bucket and reads the month from each key.

**Idempotent loads.** A manifest stores each file's ETag. Rerunning downloads only new or republished months. Each month is written to a temporary file and renamed into place, so a crash never leaves half a month in bronze.

**Schema contract.** A file missing any of the 13 expected columns stops the run and names the missing columns. A silent schema change is worse than a failed run.

**Bronze keeps everything as text,** plus the source file and load time. Types are applied in staging, with `try_cast`. A value that doesn't parse becomes NULL and is caught by the rules, rather than failing the load or vanishing.

**Quarantine, not delete.** `silver.trips_checked` gives every row the list of rules it breaks:
- missing ID or time;
- ends before it starts;
- longer than 24 h;
- outside the Bay Area;
- a duplicate of a ride already seen. The latest load wins, so a republished month replaces the old copy.

`trips` and `trips_quarantine` split that table, and a dbt test checks that bronze = silver + quarantine. Another test fails the run if more than 5% of a month is quarantined, which usually means the source changed.

**Dockless trips are valid.** E-bikes can be picked up anywhere. Those trips stay in silver, but they don't count toward any station.

**Station history (SCD type 2).** Stations get renamed and moved. `dim_station` keeps one row per station version, with `valid_from`, `valid_to` and `is_current`. A new version starts when the name changes. Location is a median of trip start points, so GPS jitter doesn't create versions.

**A zero-filled grid.** `gold.station_hour` has a row for every station and every hour it was in service, with 0 where there were no trips. Without it, "no row" and "zero trips" look the same, and lag features silently skip hours. A ride that ends after midnight on the last day of data must not extend a station into a day with no data, or that day would be all false zeros. The grid stops at the last day of trips. That bug was found by the first synthetic run and is now covered by a test.

**Why DuckDB and dbt, not Spark?** A year of Bay Wheels is about 2–3 million trips. On one machine DuckDB builds every model in seconds. The same SQL models would run on Databricks or Snowflake with a different dbt adapter. The pipeline is also written in a separate Databricks version: [ev-lakehouse](https://github.com/LasyaRamachandruni/ev-lakehouse-).

## ML engineering

**One feature function for training and serving.** `features.build()` takes a "spine" of (station, hour) rows:
- for training, the spine is past hours;
- for serving, it's tomorrow's hours.

The spine is stacked under the known history, and window functions with time ranges read only rows at least 24 hours older than each row. Training and serving call the same code, so there's no training/serving skew to debug. A test changes the demand in the 24 hours before an hour and checks that none of that hour's features move: no leakage from the future.

**Features.**
- Lags at 24 h, 48 h and 168 h.
- The same hour's mean over the last 4 weeks.
- The 24 hours before the forecast window, and the last 28 days.
- Station age.
- Hour, weekday, weekend and California holidays.
- Weather for the station's region.
- Station and region as categorical features.

**Model.** LightGBM with a Poisson objective, because hourly counts are small, never negative and mostly zeros at night. The last 14 days of the training window decide when to stop adding trees.

**Baselines.** Every result is compared with two baselines:
- the same hour last week;
- the mean of the same hour over the last 4 weeks.

A model that can't beat those isn't worth deploying, and the registry gate enforces it.

**Metric: WAPE** (total absolute error / total trips), because station-hours are mostly small numbers. A per-row percentage error explodes on zeros, and MAE alone can't be compared across busy and quiet periods. The weekday rush hours are also reported separately, since that's when rebalancing matters.

**The monthly lifecycle** (`lifecycle.py`). When a new month M arrives:
1. **Monitor:** score the current champion on M, a month it has never seen. Compute the drift (PSI) of M's features against the champion's training data, using the profile saved with the model.
2. **Challenge:** train a new model on the 12 months before M and score it on M. It started at 6 months; the real-data run showed why that was wrong (below).
3. **Gate:** the challenger becomes champion only if it beats the champion on M by at least 1% and beats the seasonal-naive baseline. Both are scored on the same unseen month.

The model registered is exactly the one that was evaluated; nothing is refit after the gate. The trade-off: the champion never trained on the newest month. Refitting on everything after the gate would use one more month of data, but would ship a model nobody scored. Running the lifecycle over the last 3 months in order is also a rolling-origin backtest.

**Serving: a bundle, not the registry.** The pipeline exports the `@champion` models to a bundle:
- the boosters, in LightGBM's own text format;
- a 35-day snapshot of the three tables the features read;
- forecasts for every day that snapshot supports, precomputed with the same `features.build()`;
- a manifest with versions, training window, test error, git SHA and data fingerprint.

The API loads only the bundle. It needs no MLflow, dbt or warehouse at serving time, so the image is small, and serving can't break because the training side is down. A test checks that the precomputed table equals a live recompute.

**Every request is a lookup.** At first, earlier days were computed on demand. Under load, the 10% of requests that needed that ate the CPU, and p50 for every route rose to about 50 ms. Precomputing all six servable days at export (a few seconds per day) made every request a lookup. The on-demand path stays for days outside the table, and the snapshot rejects days it can't support.

**The 40 ms that wasn't the app.** After that change, the server logged 4–5 ms per request, but clients measured about 48 ms on keep-alive connections. Uvicorn without `httptools` uses the pure-Python h11 parser, which ran into the classic Nagle and delayed-ACK stall. `uvicorn[standard]` took p50 from 49 ms to 5 ms and p99 from 62 ms to 13 ms at 100 req/s. Measure from the client, not only the server.

**Readiness ignores staleness, on purpose.** Every pod serves the same bundle. If old data failed readiness, all pods would leave the load balancer together, and "old forecasts" would become "no forecasts". Staleness goes to the `api_bundle_data_age_days` metric and `stale` in `/readyz` instead.

**One image per bundle.** Code and model ship together, tagged `data-<last day>-<sha>`, so what's running is never ambiguous and a rollback is a tag change. The alternative, mounting bundles into a long-lived image, saves builds but makes "what's serving?" a question about two things instead of one.

**Why 12 months of training, not 6.** With 6 months, a model tested on November had been trained on May–October: no cold weather, no short days, no Thanksgiving. On real November 2026, error rose 28% over October, and forecasts ran 18% high. Monitoring flagged both temperature drift (PSI 0.46) and the champion's error growing past 1.2× its own test error. A 12-month window cut November error by 7% and the bias to about 2%, with no loss in September or October. The cost: training takes about 2.5× longer. Both runs are in `results/`.

**Drift on temperature is noisy.** Temperature shifts with the seasons every year, so its PSI alone isn't a reason to retrain; it was flagged in October too, when the champion's error was fine. The retrain flag needs drift *or* an error increase. If I ran this for real, I'd alert on error first and use drift to explain it.

## Limits, stated plainly

- **Weather:** the model trains on *observed* weather at the hour being forecast. At serving time, tomorrow's weather isn't known yet, so the API uses each region's average for that hour over the past week. A production system would use a weather forecast. Backtest errors are therefore slightly better than a true day-ahead forecast would get.
- **No dock counts:** the trip files don't include station capacity or live bike counts (those are in the GBFS feed, not ingested here). So `/at-risk` ranks expected drain, not "will be empty at 8 am".
- **Monthly cadence:** Lyft publishes trips monthly, so the model is retrained monthly. Day-to-day forecasts can only use data up to the end of the last published month. A live system would ingest trips daily.
- **One machine:** DuckDB, the MLflow registry in SQLite and the API read the same files. That's fine for one pipeline and one API, but not for many writers.
