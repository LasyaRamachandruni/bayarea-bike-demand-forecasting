"""The online store: recent state history per station, read by the API to compute live features.

Redis in production (sorted set per station, scored by event time, trimmed to
the feature window); a dict for tests. Both keep the same thing: the last
ONLINE_HISTORY seconds of check-ins per station, so live features are computed
from exactly what offline features are computed from.
"""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Any, Protocol, cast

STATE_FIELDS = ("t", "bikes", "ebikes", "docks", "capacity", "renting")


class OnlineStore(Protocol):
    def add(self, station_id: str, rows: list[dict], keep_after: float) -> None: ...
    def history(self, station_id: str) -> list[dict]: ...
    def stations(self) -> list[str]: ...
    def set_meta(self, key: str, value: dict) -> None: ...
    def get_meta(self, key: str) -> dict | None: ...


class MemoryOnline:
    def __init__(self) -> None:
        self.data: dict[str, list[dict]] = defaultdict(list)
        self.meta: dict[str, dict] = {}

    def add(self, station_id: str, rows: list[dict], keep_after: float) -> None:
        h = self.data[station_id] + rows
        h.sort(key=lambda r: r["t"])
        self.data[station_id] = [r for r in h if r["t"] >= keep_after]

    def history(self, station_id: str) -> list[dict]:
        return list(self.data.get(station_id, []))

    def stations(self) -> list[str]:
        return sorted(k for k, v in self.data.items() if v)

    def set_meta(self, key: str, value: dict) -> None:
        self.meta[key] = value

    def get_meta(self, key: str) -> dict | None:
        return self.meta.get(key)


class RedisOnline:
    def __init__(self, url: str) -> None:
        import redis

        self.r = redis.Redis.from_url(url, socket_timeout=2)

    def add(self, station_id: str, rows: list[dict], keep_after: float) -> None:
        key = f"st:{station_id}"
        pipe = self.r.pipeline()
        pipe.zadd(key, {json.dumps(r, separators=(",", ":")): r["t"] for r in rows})
        pipe.zremrangebyscore(key, "-inf", f"({keep_after}")
        pipe.sadd("stations", station_id)
        pipe.execute()

    def history(self, station_id: str) -> list[dict]:
        return [json.loads(m) for m in cast(list[bytes], self.r.zrange(f"st:{station_id}", 0, -1))]

    def stations(self) -> list[str]:
        return sorted(s.decode() for s in cast(set[bytes], self.r.smembers("stations")))

    def set_meta(self, key: str, value: dict) -> None:
        self.r.set(f"meta:{key}", json.dumps(value))

    def get_meta(self, key: str) -> dict | None:
        raw = cast(Any, self.r.get(f"meta:{key}"))
        return json.loads(raw) if raw else None
