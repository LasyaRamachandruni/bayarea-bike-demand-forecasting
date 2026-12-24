# Streaming: will this station run out of bikes in the next 30 minutes?

The batch side forecasts tomorrow from monthly trip files. It can't see how many bikes are at a station *now*, because the trip files have no dock counts. This side reads Bay Wheels' live GBFS feed (`gbfs.lyft.com/gbfs/2.3/bay/en/station_status.json`), which has bikes and docks for every station, and answers an operational question: which stations are about to run empty?

```mermaid
flowchart LR
  feed[("GBFS feed<br/>every station, now")] -->|poll every 30 s| col["collector<br/>publishes check-ins only"]
  col -->|key = station_id| k[("Kafka / Redpanda<br/>bike.station_status<br/>bike.station_info (compacted)")]
  k --> proc["processor<br/>micro-batches"]
  proc -->|data + Kafka offsets<br/>in ONE commit| ice[("Iceberg<br/>bike.status_events<br/>bike.station_info")]
  proc -->|after the commit| redis[("Redis<br/>last 75 min per station")]
  ice -->|export hourly| rel[("GitHub release<br/>live-events/*.parquet")]
  rel --> train["train<br/>LightGBM, empty in 30 min"]
  redis --> api["risk API<br/>/v1/risk"]
  train --> api
```

## Exactly once, without Kafka transactions

The processor never commits offsets to Kafka. The next offset per partition is written into the Iceberg snapshot's properties, **in the same commit as the data**. On start, the processor reads them back from the table and seeks there.
- A crash before the commit loses nothing: the offsets didn't move, so the batch is read again.
- A crash after the commit duplicates nothing: the offsets moved with the data.

`test_exactly_once_across_crashes` kills the processor between reading a batch and committing it, restarts it with a new consumer, and checks that every (partition, offset) is in the table exactly once. `test_kafka_exactly_once` runs the same test against a real broker (Redpanda) in CI.

The online store (Redis) is written only after the commit. A replay can write the same rows again, and Redis sorted sets make that a no-op.

## What the processor makes of each event

Every message lands in bronze (`bike.status_events`) with an `issue` column, so nothing is dropped silently.

| issue | meaning | goes to the online state? |
|---|---|---|
| *(none)* | a new check-in | yes |
| `duplicate` | same station and `last_reported` as the newest seen. Every collector restart republishes the current snapshot, so these are expected | no |
| `late` | older than the station's newest check-in, but within the allowed lateness (10 min): reports arriving out of order | yes, inserted in time order |
| `too_late` | older than the watermark minus the allowed lateness | no |
| `invalid` | unparseable, negative counts, more e-bikes than bikes | no |

**Watermark per partition.** The first version used one global watermark: the newest event time seen. Reading three partitions one after another, it marked 942 of 1,481 good events in a test run as too late, because one partition had already moved the watermark past the others. The watermark is now the minimum over the partitions' newest event times, as in Flink, so a partition that's behind holds it back instead of losing its events.

## Features and labels

**One code path.** `station_frame()` turns a station's check-ins into one row per minute, and `add_features()` computes every feature from that minute and earlier. Training runs them over weeks; the API runs them over the 75 minutes in Redis and takes the last row. `test_online_features_equal_offline` checks, minute by minute, that the API's features equal the training features.

**Features:**
- bikes, e-bikes and docks, and how full the station is;
- the change in bikes over the last 5, 15, 30 and 60 minutes;
- the hour's minimum and maximum bikes, and how often the count changed;
- minutes since the last change;
- how much of the last hour is known;
- time of day and day of week;
- the station itself, as a categorical feature.

**Gaps are unknown, not "nothing happened".** A station's state carries forward for at most 15 minutes after a check-in. A collector outage, a crash, or the minute between two collection jobs becomes missing data. The label (`empty_30`: the station hits 0 bikes within 30 minutes) is defined only when:
- the station has bikes now;
- at least 90% of the past hour is known;
- at least 90% of the next 30 minutes is known.

`test_labels_and_gaps` covers a station running out, and a collector outage around it.

**Evaluation is by time, against what a crew would do without a model.** The test set is the last quarter of the period, with a 30-minute gap before it. The two rules to beat are "fewest bikes first" and "where the 30-minute trend lands". The metrics:
- average precision, since running out is the rarer class;
- calibration;
- precision@20: of the 20 stations flagged at each moment, the share that really ran out. That is the number a rebalancing dispatcher cares about.

## Running it for free

Kafka, Iceberg and Redis all run inside a GitHub Actions job (`collect-live`). A job can run for up to 6 hours, so the workflow runs every 6 hours, in hourly chunks.
- Each chunk restarts the collector and the processor. That puts restart handling (offsets from the table, the republished snapshot counted as duplicates) through real use every hour.
- After each chunk, the hour's committed events are exported to Parquet and uploaded to the `live-events` release, the durable history.
- `train-live` rebuilds the lake from every file each day. Loading is idempotent: (station, event time, read time) identifies a row across collection runs, since each run's Kafka offsets start again from 0.
- The gaps between jobs are real. The coverage rules above are why they don't turn into false "nothing changed" labels.

## Status

- **Done:** the pipeline, the tests (exactly once against Redpanda included) and the live smoke test in CI.
- **Result on 2.6 days of live data (2026-12-24):**
  - average precision 0.126, against 0.033–0.037 for the two rules;
  - precision@20 0.054, against 0.049 for "fewest bikes first";
  - 207 run-outs in a test set that is mostly night;
  - probabilities about 2× too high. Full table in the README.
- **Next:** calibrate on a held-out day, and evaluate busy hours separately.
- **Collection gaps:** GitHub runs the scheduled jobs late, so about 4 of every 6 hours are collected. The coverage rules keep the gaps out of the labels.
- The numbers in tests and in `bikestream simulate` come from a simulated feed and say nothing about real stations.
