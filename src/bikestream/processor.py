"""Kafka -> Iceberg, exactly once, plus the online state.

Each micro-batch:
1. read up to N messages (or T seconds);
2. classify each one, using per-station state rebuilt from the table on start:
   - invalid     unparseable, or impossible counts;
   - duplicate   same station and last_reported as the newest already seen
                 (a collector restart republishes the current snapshot);
   - late        older than the station's newest check-in, but within the allowed
                 lateness (station reports arriving out of order);
   - too_late    older than the newest event overall minus the allowed lateness;
   - (none)      a new check-in;
3. append all of them to bronze with the next offsets in the same commit;
4. only then, push the usable ones to the online store.

A crash before step 3 loses nothing: the offsets in the table haven't moved,
so the batch is read again. A crash after step 3 duplicates nothing: the
offsets moved with the data. The online store is written after the commit,
and writing the same rows twice changes nothing there.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field

import pyarrow as pa
import pyarrow.compute as pc
from prometheus_client import Counter, Gauge, Histogram

from .broker import Consumer, Message
from .config import STATUS_TOPIC, Settings
from .gbfs import StatusEvent
from .lake import EVENTS_ARROW, Lake, ts
from .online import OnlineStore

log = logging.getLogger("bikestream.processor")

EVENTS = Counter("stream_events_total", "Events processed, by what the processor made of them", ["issue"])
BATCH_SECONDS = Histogram("stream_commit_seconds", "Time to commit one micro-batch to Iceberg",
                          buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10))
END_TO_END = Histogram("stream_end_to_end_seconds", "From the collector reading the feed to the online store",
                       buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60))
LAG = Gauge("stream_consumer_lag_messages", "Messages in Kafka not yet processed")
FRESHNESS = Gauge("stream_event_age_seconds", "Now minus the newest event time processed")


@dataclass
class BatchResult:
    messages: int = 0
    by_issue: dict[str, int] = field(default_factory=dict)
    committed: bool = False


class Processor:
    def __init__(self, s: Settings, lake: Lake, consumer: Consumer, online: OnlineStore,
                 clock: Callable[[], float] = time.time, before_commit: Callable[[], None] | None = None) -> None:
        self.s = s
        self.lake = lake
        self.consumer = consumer
        self.online = online
        self.clock = clock
        self.before_commit = before_commit  # tests use it to simulate a crash
        self.latest: dict[str, int] = {}  # newest accepted last_reported per station
        # Newest event time per Kafka partition. The watermark is the minimum over all
        # partitions, so a partition that's behind (or not read yet) holds it back,
        # instead of its perfectly good events being called "too late".
        self.partition_max: dict[int, int] = {}
        self.partitions: list[int] = []
        self.newest = 0  # newest event time overall, for freshness

    def start(self) -> dict[int, int]:
        offsets = self.lake.committed_offsets()
        self.partitions = self.consumer.assign(STATUS_TOPIC, offsets)
        self._rebuild_state()
        log.info("started", extra={"offsets": offsets, "stations": len(self.latest)})
        return offsets

    def _rebuild_state(self) -> None:
        """Per-station newest check-in and the watermark, from what's committed (recent days only)."""
        t = self.lake.table("status_events")
        if t.current_snapshot() is None:
            return
        since = ts(self.clock() - 3 * 86400).isoformat()
        fields = ("station_id", "event_time", "issue", "kafka_partition")
        rows = t.scan(row_filter=f"event_time >= '{since}'", selected_fields=fields).to_arrow()
        if rows.num_rows == 0:
            rows = t.scan(selected_fields=fields).to_arrow()
        ok = rows.filter(pc.is_null(rows["issue"]))
        if ok.num_rows:
            g = ok.group_by("station_id").aggregate([("event_time", "max")])
            for sid, et in zip(g["station_id"].to_pylist(), g["event_time_max"].to_pylist(), strict=True):
                self.latest[sid] = int(et.timestamp())
        valid = rows.filter(pc.is_valid(rows["event_time"]))
        if valid.num_rows:
            g = valid.group_by("kafka_partition").aggregate([("event_time", "max")])
            for part, et in zip(g["kafka_partition"].to_pylist(), g["event_time_max"].to_pylist(), strict=True):
                self.partition_max[part] = int(et.timestamp())
            self.newest = max(self.partition_max.values())

    @property
    def watermark(self) -> int:
        if not self.partitions or any(p not in self.partition_max for p in self.partitions):
            return 0
        return min(self.partition_max[p] for p in self.partitions)

    def classify(self, m: Message) -> tuple[StatusEvent | None, str | None]:
        """What this message is; called in offset order, so replays classify identically."""
        try:
            ev = StatusEvent.from_json(m.value)
        except (ValueError, TypeError, KeyError):
            return None, "invalid"
        if ev.bikes < 0 or ev.docks < 0 or ev.ebikes > ev.bikes or ev.last_reported <= 0:
            return ev, "invalid"
        newest = self.latest.get(ev.station_id)
        if newest == ev.last_reported:
            return ev, "duplicate"
        if ev.last_reported < self.watermark - self.s.allowed_lateness_s:
            return ev, "too_late"
        if newest is not None and ev.last_reported < newest:
            return ev, "late"
        return ev, None

    def process_batch(self) -> BatchResult:
        msgs = self.consumer.poll_batch(self.s.batch_max_messages, self.s.batch_max_seconds)
        res = BatchResult(messages=len(msgs))
        if not msgs:
            self._gauges()
            return res
        now = self.clock()
        cols: dict[str, list] = {f.name: [] for f in EVENTS_ARROW}
        accepted: list[StatusEvent] = []
        next_offsets: dict[int, int] = {}
        for m in msgs:
            ev, issue = self.classify(m)
            next_offsets[m.partition] = max(next_offsets.get(m.partition, 0), m.offset + 1)
            if ev is not None and issue != "invalid":
                self.partition_max[m.partition] = max(self.partition_max.get(m.partition, 0), ev.last_reported)
                self.newest = max(self.newest, ev.last_reported)
            res.by_issue[issue or "ok"] = res.by_issue.get(issue or "ok", 0) + 1
            if ev is not None and issue is None:
                self.latest[ev.station_id] = ev.last_reported
            if ev is not None and issue in (None, "late"):
                accepted.append(ev)
            cols["station_id"].append(ev.station_id if ev else m.key.decode(errors="replace"))
            cols["event_time"].append(ts(ev.last_reported) if ev and ev.last_reported > 0 else None)
            for name, attr in (("bikes", "bikes"), ("ebikes", "ebikes"), ("bikes_disabled", "bikes_disabled"),
                               ("docks", "docks"), ("docks_disabled", "docks_disabled"),
                               ("is_installed", "is_installed"), ("is_renting", "is_renting"),
                               ("is_returning", "is_returning")):
                cols[name].append(getattr(ev, attr) if ev else None)
            cols["feed_updated"].append(ts(ev.feed_updated) if ev else None)
            cols["collected_at"].append(ts(ev.collected_at) if ev else None)
            cols["processed_at"].append(ts(now))
            cols["kafka_partition"].append(m.partition)
            cols["kafka_offset"].append(m.offset)
            cols["issue"].append(issue)
        table = pa.table(cols, schema=EVENTS_ARROW)

        if self.before_commit:
            self.before_commit()
        start = time.perf_counter()
        self.lake.append_events(table, next_offsets)
        BATCH_SECONDS.observe(time.perf_counter() - start)
        res.committed = True

        by_station: dict[str, list[dict]] = {}
        for ev in accepted:
            by_station.setdefault(ev.station_id, []).append(online_row(ev))
        keep_after = self.newest - self.s.online_history_s
        for sid, rows in by_station.items():
            self.online.add(sid, rows, keep_after)
        done = self.clock()
        for ev in accepted:
            END_TO_END.observe(max(0.0, done - ev.collected_at))
        for k, v in res.by_issue.items():
            EVENTS.labels(k).inc(v)
        self.online.set_meta("processor", {"committed_at": done, "watermark": self.watermark,
                                           "newest_event": self.newest, "stations": len(self.latest)})
        self._gauges()
        log.info("batch", extra={"messages": len(msgs), **res.by_issue})
        return res

    def _gauges(self) -> None:
        try:
            LAG.set(self.consumer.lag())
        except Exception:  # lag is a nice-to-have; never fail a batch over it
            pass
        if self.newest:
            FRESHNESS.set(self.clock() - self.newest)

    def run(self, seconds: float, idle_sleep: float = 1.0) -> list[BatchResult]:
        end = self.clock() + seconds
        results = []
        while self.clock() < end:
            r = self.process_batch()
            results.append(r)
            if r.messages == 0:
                time.sleep(idle_sleep)
        return results


def online_row(ev: StatusEvent) -> dict:
    return {"t": ev.last_reported, "bikes": ev.bikes, "ebikes": ev.ebikes, "docks": ev.docks,
            "capacity": ev.bikes + ev.bikes_disabled + ev.docks + ev.docks_disabled,
            "renting": int(ev.is_renting)}


def load_info(lake: Lake, consumer: Consumer, max_messages: int = 100_000) -> int:
    """Read the compacted station-info topic from the start and upsert it. Idempotent."""
    from .config import INFO_TOPIC
    from .lake import INFO_ARROW

    consumer.assign(INFO_TOPIC, {})
    latest: dict[str, dict] = {}
    while True:
        msgs = consumer.poll_batch(5000, 2.0)
        if not msgs:
            break
        for m in msgs:
            try:
                d = json.loads(m.value)
                latest[d["station_id"]] = d
            except (ValueError, KeyError):
                continue
        if len(latest) >= max_messages:
            break
    if not latest:
        return 0
    now = ts(time.time())
    rows = pa.table({
        "station_id": [d["station_id"] for d in latest.values()],
        "short_name": [d.get("short_name") for d in latest.values()],
        "name": [d.get("name") for d in latest.values()],
        "lat": [float(d["lat"]) if d.get("lat") is not None else None for d in latest.values()],
        "lon": [float(d["lon"]) if d.get("lon") is not None else None for d in latest.values()],
        "capacity": [int(d["capacity"]) if d.get("capacity") is not None else None for d in latest.values()],
        "region_id": [str(d["region_id"]) if d.get("region_id") is not None else None for d in latest.values()],
        "updated_at": [now] * len(latest),
    }, schema=INFO_ARROW)
    lake.upsert_info(rows)
    return rows.num_rows
