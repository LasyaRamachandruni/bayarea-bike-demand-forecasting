# Runbook

How this runs in production, what can go wrong, and what to do.

## How it runs

| What | Where | When |
|---|---|---|
| Pipeline: ingest → dbt → lifecycle → bundle → image → load test → publish | GitHub Actions, `Pipeline on real data` | 6th of each month, 14:17 UTC; or by hand |
| The API | `ghcr.io/lasyaramachandruni/bayarea-bike-demand-api`, one image per bundle | Kubernetes (`deploy/helm/bike-demand-api`) or `docker run` |
| Model registry and runs | MLflow in `data/mlflow.db`, kept as a workflow artifact | each pipeline run |
| Each run's results | the `pipeline-results` branch | each pipeline run |

**Deploy unit:** one image = one code version + one model bundle. The image tag `data-<last day of data>-<git sha>` says exactly what is inside; `/v1/model` returns the same lineage (model versions, training window, test error, data fingerprint, git SHA).

**Deploy:** `helm upgrade --install api deploy/helm/bike-demand-api --set image.tag=data-2026-11-30-abc1234`. The rollout adds new pods before removing old ones (`maxUnavailable: 0`), and pods only receive traffic once `/readyz` says the bundle is loaded.

**Rollback:** set the previous tag. Every published image stays in GHCR, and nothing outside the image changes between versions.

## Service levels

| | Objective | Measured by |
|---|---|---|
| Availability | 99.5% of `/v1` requests succeed, per 30 days | `api_requests_total` by status |
| Latency | p99 under 50 ms at 100 req/s per pod (measured: 8.5 ms) | `api_request_seconds`; the load test in every pipeline run |
| Freshness | data at most 45 days old | `api_bundle_data_age_days`; `stale` in `/readyz` |
| Forecast quality | WAPE better than "same hour last week" every month | the registry gate refuses anything worse |

## Alerts and what to do

**Pipeline failed** (a GitHub issue is opened automatically on a scheduled run).
Nothing is down: the last good image keeps serving. Open the run's log.
- `SchemaError: missing columns`: Lyft changed the file format. Look at the header in the error, update `TRIP_COLUMNS` and `stg_trips.sql`, and rerun.
- `VolumeError`: a month has far fewer or far more rows than usual. The month was not loaded. Check the source file. If Lyft re-publishes a fixed file, the next run picks it up, because its ETag changes. If the count is real (a strike, a system change), rerun with `--allow-volume-anomaly`.
- A dbt test failed: the log names the test.
  - `every_bronze_row_accounted_for` means a rule in `trips_checked` is broken.
  - `quarantine_rate_below_5_percent` means a month's data is bad; look at `silver.trips_quarantine` grouped by `rules_broken`.
- The Open-Meteo or S3 download failed after retries: a transient outage. Rerun later.

**Monitoring flagged the champion** (issue: "Monitoring: champion flagged on the latest month").
The champion's error on the newest month grew past 1.2× its own test error, or a feature's PSI was above 0.25.
1. Read the issue: which target, how much worse, which features drifted, and what the gate decided.
2. If the gate already promoted a better challenger, the next image has it. Nothing to do.
3. If the challenger also lost, the world changed in a way neither model has seen. That's what happened in November 2026 with a 6-month window (see the README). Look at bias in `results/lifecycle.json`: a large positive bias means the model is forecasting a busier month than happened. Options are a longer training window, a new feature (for example, a known event), or accepting it for a month while the new data enters training.
4. Temperature PSI alone is seasonal and expected in spring and autumn. Act on the error, and use drift to explain it.

**`api_bundle_data_age_days` above 45.** The monthly pipeline hasn't published a new image. Check the last scheduled run. The API keeps serving the old bundle: forecasts are for a past "next day", so they can't be used for planning until a new image is deployed.

**Latency or errors on the API.** Every request is a lookup in a precomputed table, so slowness means CPU starvation or a code change.
- Check `api_request_seconds` by route, and pod CPU against its limit.
- The HPA adds pods at 70% CPU.
- If p99 jumped after a deploy, roll back to the previous tag.
- If uvicorn is running without `httptools` (the pure-Python parser), every keep-alive request gets about 40 ms slower. The image pins `uvicorn[standard]` for this reason.

## Running things by hand

```bash
bikedemand ingest --months 16          # idempotent: unchanged months are skipped
bikedemand transform                   # dbt build + all data tests
bikedemand replay --last 1             # monitor, challenge and gate on the newest month
bikedemand export                      # a new bundle from whatever is @champion now
make image && docker run -p 8000:8000 bike-demand-api
python scripts/loadtest.py --rate 100 --duration 60
```

To force a specific model into production, move the alias in MLflow, then export and build:
`mlflow.MlflowClient().set_registered_model_alias("bike-departures", "champion", "<version>")`. Record why in the version's tags.

## Streaming side

| What | Where | When |
|---|---|---|
| Collection: live feed → Redpanda → Iceberg + Redis | `collect-live` workflow | every 6 hours, hourly chunks |
| Durable history | `live-events` release, one Parquet file per hour | after each chunk |
| Model training | `train-live` workflow; results on the `stream-results` branch | daily |

- **The processor restarted.** Nothing to do. It resumes from the offsets in the Iceberg snapshot. Expect one burst of `duplicate` events: the collector republishes the current snapshot when it starts.
- **`stream_consumer_lag_messages` keeps growing.** The processor can't keep up. Check `stream_commit_seconds`. Many small Iceberg commits are the usual cause; raise `batch_max_seconds`, and compact the table.
- **`stream_event_age_seconds` above 10 minutes.** The feed or the collector stopped. Check the collector's `poll_errors` in its summary line. The risk API reports `stale: true` in `/readyz` rather than going unready.
- **Many `too_late` events.** One partition is far behind the others, or the collector clock is off. Compare `collected_at` with `event_time` in bronze.
