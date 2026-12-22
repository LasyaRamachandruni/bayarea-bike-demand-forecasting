"""The streaming side: collector, exactly-once processing, features, model and live API."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time

import pandas as pd
import pyarrow.compute as pc
import pytest
from fastapi.testclient import TestClient

from bikestream.broker import MemoryLog, Message
from bikestream.collector import Collector
from bikestream.config import STATUS_TOPIC, Settings
from bikestream.features import add_features, add_label, latest_features, station_frame
from bikestream.gbfs import SimulatedFeed, StatusEvent
from bikestream.lake import Lake
from bikestream.online import MemoryOnline
from bikestream.processor import Processor, load_info


def run_feed(feed, collector, minutes: int) -> None:
    for _ in range(minutes):
        feed.advance(60)
        collector.poll_once()


def drain(proc: Processor) -> None:
    while proc.process_batch().messages:
        pass


def events(lake: Lake):
    return lake.table("status_events").scan().to_arrow()


@pytest.fixture
def world(tmp_path):
    s = Settings(home=tmp_path / "stream")
    log = MemoryLog()
    feed = SimulatedFeed(n_stations=20, seed=3)
    col = Collector(feed, log.producer(), clock=lambda: feed.now)
    return s, log, feed, col


def test_collector_publishes_only_check_ins(world):
    s, log, feed, col = world
    col.poll_once()
    first = col.stats.events
    assert first == 20  # every station once
    col.poll_once()  # no time passed: nobody checked in again
    assert col.stats.events == first and col.stats.unchanged == 20
    feed.advance(60)
    col.poll_once()
    assert 0 < col.stats.events - first < 20


def test_exactly_once_across_crashes(world):
    s, log, feed, col = world
    run_feed(feed, col, 180)
    published = sum(len(p) for p in log.topics[STATUS_TOPIC].values())
    s2 = Settings(home=s.home, batch_max_messages=200)

    # crash in the middle of the 3rd batch, after reading but before the commit
    calls = {"n": 0}

    def crash():
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("killed")

    lake = Lake(s2)
    p = Processor(s2, lake, log.consumer(), MemoryOnline(), clock=lambda: feed.now, before_commit=crash)
    p.start()
    with pytest.raises(RuntimeError):
        drain(p)
    assert events(lake).num_rows == 400  # two committed batches

    # restart: a new process, a new consumer; it picks up from the offsets in the table
    p2 = Processor(s2, Lake(s2), log.consumer(), MemoryOnline(), clock=lambda: feed.now)
    p2.start()
    drain(p2)
    rows = events(Lake(s2))
    assert rows.num_rows == published
    pairs = set(zip(rows["kafka_partition"].to_pylist(), rows["kafka_offset"].to_pylist(), strict=True))
    assert len(pairs) == published  # every message once, none twice
    assert pc.count(rows["issue"], mode="only_valid").as_py() == 0  # all clean check-ins

    # and a third start with nothing new reads nothing
    p3 = Processor(s2, Lake(s2), log.consumer(), MemoryOnline(), clock=lambda: feed.now)
    p3.start()
    assert p3.process_batch().messages == 0


def test_duplicates_late_too_late_and_invalid(world):
    s, log, feed, col = world
    run_feed(feed, col, 30)
    lake = Lake(s)
    p = Processor(s, lake, log.consumer(), MemoryOnline(), clock=lambda: feed.now)
    p.start()
    drain(p)  # every partition has been read: the watermark is set
    # a collector restart republishes the current snapshot
    Collector(feed, log.producer(), clock=lambda: feed.now).poll_once()
    sid = "sim-000"
    newest = feed.stations[0]["last_reported"]
    prod = log.producer()

    def send(**over):
        base = StatusEvent(sid, newest, 5, 1, 0, 10, 0, True, True, True, int(feed.now), feed.now).__dict__
        prod.send(STATUS_TOPIC, sid.encode(), json.dumps({**base, **over}).encode())

    send(last_reported=newest - 120)  # out of order, within the allowed lateness
    send(last_reported=newest - 3600)  # an hour behind everything
    send(bikes=-3, last_reported=newest + 30)  # impossible
    prod.send(STATUS_TOPIC, sid.encode(), b"{not json")
    drain(p)
    counts = dict(zip(*pc.value_counts(events(lake)["issue"]).flatten(), strict=True))
    counts = {(k.as_py() if hasattr(k, "as_py") else k): v.as_py() for k, v in counts.items()}
    assert counts["duplicate"] == 20
    assert counts["late"] == 1 and counts["too_late"] == 1 and counts["invalid"] == 2


def history_from(lake: Lake, sid: str) -> pd.DataFrame:
    from bikestream.train import load_events

    ev = load_events(lake)
    return ev[ev.station_id == sid].drop(columns="station_id")


def test_online_features_equal_offline(world):
    """The API's features for 'now' must be exactly the training features for that minute."""
    s, log, feed, col = world
    run_feed(feed, col, 300)
    lake = Lake(s)
    p = Processor(s, lake, log.consumer(), MemoryOnline(), clock=lambda: feed.now)
    p.start()
    drain(p)
    h = history_from(lake, "sim-004")
    offline = add_features(station_frame(h), 4)
    for minute in offline.index[-120::17]:
        t = int(minute.timestamp())
        window = h[(h.t <= t + 59) & (h.t >= t - s.online_history_s)]
        online = latest_features(window.to_dict("records"), 4, minute)
        cols = ["bikes", "fill", "d_bikes_5", "d_bikes_30", "d_bikes_60", "min_bikes_60", "changes_60",
                "coverage_60", "minute_of_day", "station_code"]
        for c in cols:
            got, want = float(online[c].iloc[0]), float(offline.loc[minute, c])
            assert (pd.isna(got) and pd.isna(want)) or got == pytest.approx(want), (minute, c, got, want)


def test_labels_and_gaps():
    t0 = 1_798_000_000 - 1_798_000_000 % 60
    m = lambda minutes: pd.Timestamp(t0 + 60 * minutes, unit="s", tz="UTC")  # noqa: E731
    # 90 minutes steady at 10 bikes, then one bike fewer every 3 minutes until empty at minute 120,
    # then the collector stops for an hour, then 90 more minutes of data
    rows = [{"t": t0 + 180 * i, "bikes": 10 if i < 30 else max(0, 10 - (i - 30)), "ebikes": 0, "docks": 10,
             "capacity": 20, "renting": 1} for i in range(45)]
    rows += [{"t": t0 + 180 * 44 + 3600 + 60 * i, "bikes": 5, "ebikes": 0, "docks": 15, "capacity": 20, "renting": 1}
             for i in range(90)]
    f = add_label(add_features(station_frame(pd.DataFrame(rows)), 0))
    assert f.loc[m(120), "bikes"] == 0
    assert pd.isna(f.loc[m(30), "empty_30"])  # less than an hour of history: no label
    assert f.loc[m(100), "empty_30"] == 1  # 20 minutes before it ran out
    assert f.loc[m(75), "empty_30"] == 0  # 45 minutes before: not within 30
    gap = m(132 + 30)  # inside the collector outage
    assert pd.isna(f.loc[gap, "bikes"]) and pd.isna(f.loc[gap, "empty_30"])
    assert pd.isna(f.loc[m(132 + 60 + 10), "empty_30"])  # just after it: the past hour isn't known yet


@pytest.fixture(scope="module")
def trained(tmp_path_factory):
    home = tmp_path_factory.mktemp("trained")
    s = Settings(home=home)
    log = MemoryLog()
    feed = SimulatedFeed(n_stations=40, seed=11)
    col = Collector(feed, log.producer(), clock=lambda: feed.now)
    lake = Lake(s)
    online = MemoryOnline()
    p = Processor(s, lake, log.consumer(), online, clock=lambda: feed.now)
    p.start()
    for _ in range(3):
        run_feed(feed, col, 1440)
        drain(p)
    load_info(lake, log.consumer())
    from bikestream.train import train

    meta = train(lake, home / "model", log=lambda *a: None)
    return {"s": s, "lake": lake, "online": online, "meta": meta, "feed": feed, "home": home}


def test_model_beats_the_rules(trained):
    m = trained["meta"]["metrics"]
    assert m["model"]["average_precision"] > m["rule_fewest_bikes"]["average_precision"]
    assert m["model"]["average_precision"] > m["trend_30min"]["average_precision"]
    assert trained["meta"]["data"]["test_examples"] > 1000
    assert (trained["home"] / "model" / "empty30.txt").exists()


def test_live_api(trained):
    from bikestream.api import create_app

    info = {r["station_id"]: r for r in trained["lake"].table("station_info").scan().to_arrow().to_pylist()}
    feed = trained["feed"]
    app = create_app(online=trained["online"], model_dir=str(trained["home"] / "model"), clock=lambda: feed.now,
                     info=info)
    with TestClient(app) as c:
        top = c.get("/v1/risk", params={"limit": 5}).json()
        ps = [r["p_empty_30min"] for r in top["stations"]]
        assert len(ps) == 5 and ps == sorted(ps, reverse=True)
        assert top["data_age_s"] is not None and top["data_age_s"] < 120
        one = top["stations"][0]
        by_short = c.get(f"/v1/stations/{one['short_name']}/risk").json()
        assert by_short["station_id"] == one["station_id"] and by_short["p_empty_30min"] == one["p_empty_30min"]
        assert c.get("/v1/stations/NOPE/risk").status_code == 404
        assert c.get("/readyz").json()["stale"] is False
        assert "risk_api_requests_total" in c.get("/metrics").text


def test_export_and_load_are_idempotent(trained, tmp_path):
    from bikestream.cli import export, load

    out = tmp_path / "events.parquet"
    n = export(trained["lake"], out, None)
    assert export(trained["lake"], tmp_path / "since.parquet", "2000-01-01T00:00:00Z") == n  # the workflow's format
    assert export(trained["lake"], tmp_path / "none.parquet", "2999-01-01T00:00:00Z") == 0
    fresh = Lake(Settings(home=tmp_path / "fresh"))
    first = load(fresh, [out])
    again = load(fresh, [out])
    assert first["added"] == n and again["added"] == 0 and again["skipped_already_loaded"] == n


@pytest.fixture
def redis_url():
    if os.environ.get("REDIS_URL"):
        yield os.environ["REDIS_URL"]
        return
    if not shutil.which("redis-server"):
        pytest.skip("no Redis")
    proc = subprocess.Popen(["redis-server", "--port", "6398", "--save", ""], stdout=subprocess.DEVNULL)
    time.sleep(0.3)
    yield "redis://localhost:6398/0"
    proc.terminate()


def test_redis_online_store(redis_url):
    from bikestream.online import RedisOnline

    r = RedisOnline(redis_url)
    r.r.flushdb()
    r.add("a", [{"t": 100, "bikes": 1}, {"t": 200, "bikes": 2}], keep_after=0)
    r.add("a", [{"t": 200, "bikes": 2}, {"t": 300, "bikes": 3}], keep_after=150)  # replayed row: no duplicate
    assert [h["t"] for h in r.history("a")] == [200, 300] and r.stations() == ["a"]
    r.set_meta("processor", {"newest_event": 300})
    assert r.get_meta("processor") == {"newest_event": 300}


@pytest.mark.skipif(not os.environ.get("KAFKA_BOOTSTRAP"), reason="needs Kafka (CI runs Redpanda)")
def test_kafka_exactly_once(tmp_path):
    """Same crash-and-restart test against a real broker."""
    import uuid

    from bikestream import config
    from bikestream.broker import KafkaConsumer, KafkaProducer, ensure_topics

    bootstrap = os.environ["KAFKA_BOOTSTRAP"]
    topic = f"test.status.{uuid.uuid4().hex[:8]}"
    config_topic = config.STATUS_TOPIC
    ensure_topics(bootstrap, {topic: {}})
    feed = SimulatedFeed(n_stations=25, seed=5)
    prod = KafkaProducer(bootstrap)
    import bikestream.collector as collector_mod
    import bikestream.processor as processor_mod

    collector_mod.STATUS_TOPIC = processor_mod.STATUS_TOPIC = topic
    try:
        col = Collector(feed, prod, clock=lambda: feed.now)
        run_feed(feed, col, 120)
        s = Settings(home=tmp_path / "k", batch_max_messages=150, batch_max_seconds=3)
        calls = {"n": 0}

        def crash():
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("killed")

        p = Processor(s, Lake(s), KafkaConsumer(bootstrap, "t1"), MemoryOnline(), clock=lambda: feed.now,
                      before_commit=crash)
        p.start()
        with pytest.raises(RuntimeError):
            drain(p)
        p2 = Processor(s, Lake(s), KafkaConsumer(bootstrap, "t2"), MemoryOnline(), clock=lambda: feed.now)
        p2.start()
        for _ in range(10):
            if p2.process_batch().messages == 0 and p2.consumer.lag() == 0:
                break
        rows = events(Lake(s))
        pairs = set(zip(rows["kafka_partition"].to_pylist(), rows["kafka_offset"].to_pylist(), strict=True))
        assert rows.num_rows == len(pairs) == col.stats.events
    finally:
        collector_mod.STATUS_TOPIC = processor_mod.STATUS_TOPIC = config_topic


def test_message_type():
    m = Message("t", 0, 1, b"k", b"v")
    assert (m.partition, m.offset) == (0, 1)
