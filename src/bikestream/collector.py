"""Poll the GBFS feed and publish one event per station check-in.

Each poll returns every station. Only stations whose last_reported changed
since the previous poll are published, keyed by station_id so all of one
station's events land in one partition, in order. Station information
(names, capacity) changes rarely and goes to its own compacted topic.

The collector keeps no durable state. After a restart it publishes the
current snapshot again; the processor recognizes those as duplicates.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from .broker import Producer
from .config import INFO_TOPIC, STATUS_TOPIC
from .gbfs import Feed, parse_info, parse_status

log = logging.getLogger("bikestream.collector")


@dataclass
class CollectorStats:
    polls: int = 0
    poll_errors: int = 0
    events: int = 0
    unchanged: int = 0
    info_published: int = 0
    feed_age_s: list[float] = field(default_factory=list)


class Collector:
    def __init__(self, feed: Feed, producer: Producer, clock: Callable[[], float] = time.time,
                 info_every_s: float = 3600) -> None:
        self.feed = feed
        self.producer = producer
        self.clock = clock
        self.info_every_s = info_every_s
        self.last_seen: dict[str, int] = {}
        self.last_info = -1e18
        self.stats = CollectorStats()

    def poll_once(self) -> int:
        now = self.clock()
        if now - self.last_info >= self.info_every_s:
            for s in parse_info(self.feed.info()):
                self.producer.send(INFO_TOPIC, s["station_id"].encode(), json.dumps(s).encode())
                self.stats.info_published += 1
            self.last_info = now
        doc = self.feed.status()
        self.stats.polls += 1
        self.stats.feed_age_s.append(now - doc.get("last_updated", now))
        n = 0
        for ev in parse_status(doc, collected_at=now):
            if self.last_seen.get(ev.station_id) == ev.last_reported:
                self.stats.unchanged += 1
                continue
            self.last_seen[ev.station_id] = ev.last_reported
            self.producer.send(STATUS_TOPIC, ev.station_id.encode(), ev.to_json())
            n += 1
        self.producer.flush()
        self.stats.events += n
        return n

    def run(self, seconds: float, interval_s: float = 30, sleep=time.sleep) -> CollectorStats:
        """Poll every `interval_s` for `seconds`. Feed errors back off and retry; they never stop the loop."""
        end = self.clock() + seconds
        backoff = interval_s
        while self.clock() < end:
            started = self.clock()
            try:
                n = self.poll_once()
                backoff = interval_s
                log.info("poll", extra={"events": n, "stations_seen": len(self.last_seen)})
            except Exception as e:  # network, HTTP 5xx, bad JSON
                self.stats.poll_errors += 1
                backoff = min(backoff * 2, 300)
                log.warning("poll failed", extra={"error": str(e)[:200], "retry_in_s": backoff})
            sleep(max(0.0, backoff - (self.clock() - started)))
        return self.stats
