"""Command line for the streaming side.

    bikestream collect --minutes 60        # live GBFS feed -> Kafka
    bikestream process --minutes 60        # Kafka -> Iceberg + online store (exactly once)
    bikestream run --minutes 60            # both, in one process (two threads)
    bikestream export --out events.parquet --since 2026-12-21T00:00:00Z
    bikestream load events/*.parquet       # rebuild the lake from exported files (idempotent)
    bikestream train                       # "empty in 30 minutes" model -> data/stream/model
    bikestream simulate --days 4           # the whole thing on a simulated feed, no network

Kafka is used when KAFKA_BOOTSTRAP is set, Redis when REDIS_URL is set; otherwise
in-memory stand-ins (one process only).
"""

from __future__ import annotations

import argparse
import json
import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .broker import KafkaConsumer, KafkaProducer, MemoryLog, ensure_topics
from .collector import Collector
from .config import INFO_TOPIC, STATUS_TOPIC, Settings
from .gbfs import HttpFeed, SimulatedFeed
from .lake import EVENTS_ARROW, Lake
from .online import MemoryOnline, RedisOnline
from .processor import Processor, load_info


def _setup_logging() -> None:
    try:
        from bikedemand import logs

        logs.setup()
    except ImportError:
        logging.basicConfig(level=logging.INFO)


def _broker(s: Settings, memory: MemoryLog | None = None):
    if s.kafka:
        ensure_topics(s.kafka, {STATUS_TOPIC: {"retention.ms": str(7 * 86400 * 1000)},
                                INFO_TOPIC: {"cleanup.policy": "compact"}})
        return (lambda: KafkaProducer(s.kafka)), (lambda: KafkaConsumer(s.kafka, s.group_id))
    log = memory or MemoryLog()
    return log.producer, log.consumer


def _online(s: Settings):
    return RedisOnline(s.redis_url) if s.redis_url else MemoryOnline()


def export(lake: Lake, out: Path, since: str | None) -> int:
    t = lake.table("status_events")
    if t.current_snapshot() is None:
        rows = EVENTS_ARROW.empty_table()
    elif since:
        # pyiceberg wants "+00:00", not "Z"
        when = datetime.fromisoformat(since.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat()
        rows = t.scan(row_filter=f"processed_at >= '{when}'").to_arrow()
    else:
        rows = t.scan().to_arrow()
    out.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(rows.cast(EVENTS_ARROW), out, compression="zstd")
    return rows.num_rows


def load(lake: Lake, files: list[Path]) -> dict:
    """Load exported files into the events table, skipping rows already there.

    Files from different collection runs come from different Kafka clusters, so
    (partition, offset) isn't a global key; (station_id, event_time, collected_at)
    is, for one physical read of the feed."""
    t = lake.table("status_events")
    key_cols = ["station_id", "event_time", "collected_at"]
    existing = set()
    if t.current_snapshot():
        cur = t.scan(selected_fields=tuple(key_cols)).to_arrow()
        existing = set(zip(*(cur[c].to_pylist() for c in key_cols), strict=True))
    added = skipped = 0
    for f in sorted(files):
        rows = pq.read_table(f).cast(EVENTS_ARROW)
        keys = list(zip(*(rows[c].to_pylist() for c in key_cols), strict=True))
        mask = [k not in existing for k in keys]
        new = rows.filter(pa.array(mask))
        existing.update(k for k, m in zip(keys, mask, strict=True) if m)
        if new.num_rows:
            t.append(new, snapshot_properties={"bikestream.loaded_from": f.name})
            t = lake.table("status_events")
        added += new.num_rows
        skipped += rows.num_rows - new.num_rows
    return {"files": len(files), "added": added, "skipped_already_loaded": skipped}


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="bikestream")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("collect", "process", "run"):
        p = sub.add_parser(name)
        p.add_argument("--minutes", type=float, default=60)
        p.add_argument("--interval", type=float, default=30, help="seconds between feed polls")
        p.add_argument("--metrics-port", type=int, default=0)
    p = sub.add_parser("export")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--since")
    p = sub.add_parser("load")
    p.add_argument("files", nargs="+", type=Path)
    p = sub.add_parser("train")
    p.add_argument("--out", type=Path)
    p = sub.add_parser("simulate")
    p.add_argument("--days", type=float, default=4)
    p.add_argument("--stations", type=int, default=60)
    a = ap.parse_args(argv)
    _setup_logging()
    s = Settings().ensure()

    if a.cmd in ("collect", "process", "run"):
        if a.metrics_port:
            from prometheus_client import start_http_server

            start_http_server(a.metrics_port)
        producer, consumer = _broker(s)
        seconds = a.minutes * 60
        lake = Lake(s) if a.cmd != "collect" else None
        threads = []
        if a.cmd in ("collect", "run"):
            col = Collector(HttpFeed(s.gbfs_base), producer())
            def collect() -> None:
                st = col.run(seconds, a.interval)
                ages = sorted(st.feed_age_s) or [0.0]
                print(json.dumps({"summary": "collector", "polls": st.polls, "poll_errors": st.poll_errors,
                                  "events": st.events, "unchanged": st.unchanged, "stations": len(col.last_seen),
                                  "feed_age_p50_s": round(ages[len(ages) // 2], 1)}), flush=True)

            threads.append(threading.Thread(target=collect, name="collector"))
        if a.cmd in ("process", "run"):
            assert lake is not None
            proc = Processor(s, lake, consumer(), _online(s))

            def process() -> None:
                assert lake is not None
                time.sleep(5 if a.cmd == "run" else 0)
                proc.start()
                res = proc.run(seconds + (20 if a.cmd == "run" else 0))
                totals: dict[str, int] = {}
                for r in res:
                    for k, v in r.by_issue.items():
                        totals[k] = totals.get(k, 0) + v
                print(json.dumps({"summary": "processor", "batches": len(res), "events": totals}), flush=True)
                print(json.dumps({"summary": "station_info", "stations": load_info(lake, consumer())}), flush=True)

            threads.append(threading.Thread(target=process, name="processor"))
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    elif a.cmd == "export":
        print(json.dumps({"rows": export(Lake(s), a.out, a.since), "out": str(a.out)}))
    elif a.cmd == "load":
        print(json.dumps(load(Lake(s), a.files)))
    elif a.cmd == "train":
        from .train import train

        meta = train(Lake(s), a.out or s.home / "model")
        print(json.dumps({"data": meta["data"], "metrics": meta["metrics"]}, indent=2))
    elif a.cmd == "simulate":
        log = MemoryLog()
        feed = SimulatedFeed(n_stations=a.stations)
        col = Collector(feed, log.producer(), clock=lambda: feed.now)
        lake = Lake(s)
        proc = Processor(s, lake, log.consumer(), MemoryOnline(), clock=lambda: feed.now)
        proc.start()
        for _ in range(int(a.days * 1440)):
            feed.advance(60)
            col.poll_once()
            if feed.now % 3600 < 60:
                while proc.process_batch().messages:
                    pass
        while proc.process_batch().messages:
            pass
        load_info(lake, log.consumer())
        from .train import train

        meta = train(lake, s.home / "model")
        print(json.dumps({"data": meta["data"], "metrics": meta["metrics"]}, indent=2))
        n = lake.table("status_events").scan().to_arrow()
        print(json.dumps({"events": n.num_rows, "issues": pc.value_counts(n["issue"]).to_pylist()}, default=str))


if __name__ == "__main__":
    main()
