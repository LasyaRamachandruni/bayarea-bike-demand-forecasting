"""Load test the API at a fixed request rate and report latency per route.

Open model: requests start on schedule whether or not earlier ones have
finished, like real traffic, so a slow server shows up as queueing latency
instead of a lower request rate.

The traffic mix:
- 80%: one station's forecast for the next day;
- 10%: the at-risk ranking for a region;
- 10%: a station's forecast for one of the last few days (forecast next to what happened).

    python scripts/loadtest.py --url http://localhost:8000 --rate 50 --duration 60 --out results/load_test.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from datetime import date, timedelta

import httpx


def pct(xs: list[float], p: float) -> float | None:
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p / 100 * len(xs)))], 1)


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8000")
    ap.add_argument("--rate", type=float, default=50, help="requests per second")
    ap.add_argument("--duration", type=float, default=60, help="seconds")
    ap.add_argument("--api-key")
    ap.add_argument("--out")
    a = ap.parse_args()
    headers = {"X-API-Key": a.api_key} if a.api_key else {}

    async with httpx.AsyncClient(base_url=a.url, headers=headers, timeout=30,
                                 limits=httpx.Limits(max_connections=200)) as c:
        model = (await c.get("/v1/model")).json()
        stations = [s["station_id"] for s in (await c.get("/v1/stations")).json()]
        day = date.fromisoformat(model["forecast_day"])
        rng = random.Random(7)

        def pick() -> tuple[str, str, dict]:
            r = rng.random()
            if r < 0.8:
                return "forecast", f"/v1/forecast/{rng.choice(stations)}", {}
            if r < 0.9:
                return "at_risk", "/v1/at-risk", {"region": rng.choice(["san_francisco", "east_bay", "san_jose"])}
            past = day - timedelta(days=rng.randint(1, 4))
            return "forecast_past_day", f"/v1/forecast/{rng.choice(stations)}", {"day": str(past)}

        results: dict[str, list[float]] = {}
        errors: dict[str, int] = {}

        async def one(route: str, path: str, params: dict) -> None:
            t = time.perf_counter()
            try:
                r = await c.get(path, params=params)
                ok = r.status_code == 200
            except httpx.HTTPError:
                ok = False
            ms = (time.perf_counter() - t) * 1000
            if ok:
                results.setdefault(route, []).append(ms)
            else:
                errors[route] = errors.get(route, 0) + 1

        # warm up: first calls load caches and code paths
        await asyncio.gather(*(one(*pick()) for _ in range(20)))
        results.clear()
        errors.clear()

        n = int(a.rate * a.duration)
        start = time.perf_counter()
        tasks = []
        for i in range(n):
            due = start + i / a.rate
            await asyncio.sleep(max(0.0, due - time.perf_counter()))
            tasks.append(asyncio.create_task(one(*pick())))
        await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - start

    all_ms = [x for xs in results.values() for x in xs]
    report = {
        "date": str(date.today()), "target_rate": a.rate, "duration_s": a.duration,
        "requests": n, "achieved_rate": round(n / elapsed, 1), "errors": sum(errors.values()),
        "all": {"p50_ms": pct(all_ms, 50), "p95_ms": pct(all_ms, 95), "p99_ms": pct(all_ms, 99)},
        "routes": {route: {"requests": len(xs) + errors.get(route, 0), "errors": errors.get(route, 0),
                           "p50_ms": pct(xs, 50), "p95_ms": pct(xs, 95), "p99_ms": pct(xs, 99)}
                   for route, xs in sorted(results.items())},
        "bundle": {"forecast_day": model["forecast_day"], "stations": model["stations"],
                   "models": {t: m["version"] for t, m in model["models"].items()}},
    }
    print(json.dumps(report, indent=2))
    if a.out:
        with open(a.out, "w") as f:
            json.dump(report, f, indent=2)


if __name__ == "__main__":
    asyncio.run(main())
