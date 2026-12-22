"""Reading the Bay Wheels GBFS feed, and a simulated feed with the same shape.

station_status.json lists every station's bikes and docks right now, with
`last_reported`: when the station last checked in. A station's state only
changes when last_reported changes, so the collector turns each poll into
events for the stations that reported since the previous poll.
"""

from __future__ import annotations

import json
import math
import random
import time
import urllib.request
from dataclasses import dataclass
from typing import Any, Protocol

STATUS_FIELDS = ("num_bikes_available", "num_ebikes_available", "num_bikes_disabled",
                 "num_docks_available", "num_docks_disabled", "is_installed", "is_renting", "is_returning")


@dataclass(frozen=True)
class StatusEvent:
    station_id: str
    last_reported: int  # event time, unix seconds
    bikes: int
    ebikes: int
    bikes_disabled: int
    docks: int
    docks_disabled: int
    is_installed: bool
    is_renting: bool
    is_returning: bool
    feed_updated: int  # the feed's last_updated when this was read
    collected_at: float  # when the collector read it (processing time)

    def to_json(self) -> bytes:
        return json.dumps(self.__dict__, separators=(",", ":")).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> StatusEvent:
        return cls(**json.loads(raw))


def parse_status(doc: dict, collected_at: float) -> list[StatusEvent]:
    out = []
    for s in doc.get("data", {}).get("stations", []):
        if "station_id" not in s or "last_reported" not in s:
            continue
        out.append(StatusEvent(
            station_id=str(s["station_id"]), last_reported=int(s["last_reported"]),
            bikes=int(s.get("num_bikes_available", 0)), ebikes=int(s.get("num_ebikes_available", 0)),
            bikes_disabled=int(s.get("num_bikes_disabled", 0)), docks=int(s.get("num_docks_available", 0)),
            docks_disabled=int(s.get("num_docks_disabled", 0)), is_installed=bool(s.get("is_installed", 1)),
            is_renting=bool(s.get("is_renting", 1)), is_returning=bool(s.get("is_returning", 1)),
            feed_updated=int(doc.get("last_updated", 0)), collected_at=collected_at))
    return out


def parse_info(doc: dict) -> list[dict]:
    keep = ("station_id", "short_name", "name", "lat", "lon", "capacity", "region_id")
    return [{k: s.get(k) for k in keep} for s in doc.get("data", {}).get("stations", []) if "station_id" in s]


class Feed(Protocol):
    def status(self) -> dict: ...
    def info(self) -> dict: ...


class HttpFeed:
    def __init__(self, base: str, timeout: float = 15) -> None:
        self.base = base.rstrip("/")
        self.timeout = timeout

    def _get(self, name: str) -> dict:
        req = urllib.request.Request(f"{self.base}/{name}.json", headers={"User-Agent": "bikestream/0.1"})
        with urllib.request.urlopen(req, timeout=self.timeout) as r:
            return json.load(r)

    def status(self) -> dict:
        return self._get("station_status")

    def info(self) -> dict:
        return self._get("station_information")


class SimulatedFeed:
    """Stations whose bike counts move with a daily demand cycle; a clock you advance by hand.

    Like the real feed: stations check in at irregular intervals (so last_reported
    lags the feed time), and a few come back with an older last_reported than
    before, as happens when a station's reports arrive out of order.
    """

    def __init__(self, n_stations: int = 40, start: float = 1_798_000_000, seed: int = 0) -> None:
        self.rng = random.Random(seed)
        self.now = start
        self.stations: list[dict[str, Any]] = []
        for i in range(n_stations):
            cap = self.rng.choice([15, 19, 23, 27, 31])
            self.stations.append({
                "station_id": f"sim-{i:03d}", "short_name": f"SF-S{i:02d}", "name": f"Simulated station {i}",
                "lat": 37.77 + self.rng.uniform(-0.03, 0.03), "lon": -122.42 + self.rng.uniform(-0.03, 0.03),
                "capacity": cap, "region_id": "3",
                # commuter stations drain in the morning; residential ones fill
                "bias": self.rng.choice([-1, 1]) * self.rng.uniform(0.2, 1.0),
                "bikes": self.rng.randint(0, cap), "last_reported": int(start) - self.rng.randint(0, 120),
            })

    def advance(self, seconds: float) -> None:
        steps = max(1, int(seconds // 60))
        for _ in range(steps):
            self.now += seconds / steps
            hour = (self.now / 3600 - 8) % 24  # Pacific time, roughly
            rush = math.exp(-((hour - 8.5) ** 2) / 2) + math.exp(-((hour - 17.5) ** 2) / 2)
            for s in self.stations:
                rate = 0.05 + 0.6 * rush
                net = self._poisson(rate * (1 + s["bias"])) - self._poisson(rate * (1 - s["bias"]))
                if hour > 18 and hour < 23:
                    net = -net
                s["bikes"] = max(0, min(s["capacity"], s["bikes"] - net))
                if self.rng.random() < 0.4:  # this station checks in during this minute
                    s["last_reported"] = int(self.now) - self.rng.randint(0, 20)

    def _poisson(self, lam: float) -> int:
        n, p, limit = 0, 1.0, math.exp(-max(lam, 0))
        while True:
            p *= self.rng.random()
            if p <= limit:
                return n
            n += 1

    def status(self) -> dict:
        stations = []
        for s in self.stations:
            ebikes = s["bikes"] // 3
            stations.append({
                "station_id": s["station_id"], "num_bikes_available": s["bikes"], "num_ebikes_available": ebikes,
                "num_bikes_disabled": 0, "num_docks_available": s["capacity"] - s["bikes"], "num_docks_disabled": 0,
                "is_installed": 1, "is_renting": 1, "is_returning": 1, "last_reported": s["last_reported"],
            })
        return {"last_updated": int(self.now), "ttl": 60, "version": "2.3", "data": {"stations": stations}}

    def info(self) -> dict:
        keep = ("station_id", "short_name", "name", "lat", "lon", "capacity", "region_id")
        return {"last_updated": int(self.now), "ttl": 3600, "version": "2.3",
                "data": {"stations": [{k: s[k] for k in keep} for s in self.stations]}}


def wall_clock() -> float:
    return time.time()
