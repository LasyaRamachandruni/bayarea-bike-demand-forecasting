"""The message log: Kafka in production, an in-memory log with the same semantics for tests.

The processor never relies on the broker to remember what it has consumed
(no consumer-group commits): the offsets it has processed are stored in the
Iceberg table, in the same commit as the data. On start it seeks to them. So
a crash at any point replays exactly the messages whose data wasn't committed,
and nothing is written twice.
"""

from __future__ import annotations

import zlib
from collections import defaultdict
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    key: bytes
    value: bytes


class Producer(Protocol):
    def send(self, topic: str, key: bytes, value: bytes) -> None: ...
    def flush(self) -> None: ...


class Consumer(Protocol):
    def assign(self, topic: str, start: dict[int, int]) -> list[int]:
        """Read `topic` from the given next offset per partition (others from the start); return its partitions."""
        ...

    def poll_batch(self, max_messages: int, timeout_s: float) -> list[Message]: ...
    def lag(self) -> int: ...
    def close(self) -> None: ...


# ---- in memory ----

class MemoryLog:
    def __init__(self, partitions: int = 3) -> None:
        self.partitions = partitions
        self.topics: dict[str, dict[int, list[Message]]] = defaultdict(lambda: defaultdict(list))

    def partition_for(self, key: bytes) -> int:
        return zlib.crc32(key) % self.partitions  # same key, same partition: per-station order holds

    def producer(self) -> MemoryProducer:
        return MemoryProducer(self)

    def consumer(self) -> MemoryConsumer:
        return MemoryConsumer(self)


class MemoryProducer:
    def __init__(self, log: MemoryLog) -> None:
        self.log = log

    def send(self, topic: str, key: bytes, value: bytes) -> None:
        p = self.log.partition_for(key)
        part = self.log.topics[topic][p]
        part.append(Message(topic, p, len(part), key, value))

    def flush(self) -> None:
        pass


class MemoryConsumer:
    def __init__(self, log: MemoryLog) -> None:
        self.log = log
        self.topic = ""
        self.position: dict[int, int] = {}

    def assign(self, topic: str, start: dict[int, int]) -> list[int]:
        self.topic = topic
        parts = list(range(self.log.partitions))
        self.position = {p: start.get(p, 0) for p in parts}
        return parts

    def poll_batch(self, max_messages: int, timeout_s: float) -> list[Message]:
        out: list[Message] = []
        for p in sorted(self.position):
            msgs = self.log.topics[self.topic][p][self.position[p]:self.position[p] + max_messages - len(out)]
            out.extend(msgs)
            self.position[p] += len(msgs)
            if len(out) >= max_messages:
                break
        return out

    def lag(self) -> int:
        return sum(len(self.log.topics[self.topic][p]) - pos for p, pos in self.position.items())

    def close(self) -> None:
        pass


# ---- Kafka (confluent-kafka) ----

class KafkaProducer:
    def __init__(self, bootstrap: str) -> None:
        from confluent_kafka import Producer as P

        # idempotent: a retried send is written once; acks=all: on every in-sync replica
        self.p = P({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                    "linger.ms": 50, "compression.type": "zstd"})
        self.errors = 0

    def _report(self, err, msg) -> None:
        if err is not None:
            self.errors += 1

    def send(self, topic: str, key: bytes, value: bytes) -> None:
        while True:
            try:
                self.p.produce(topic, key=key, value=value, on_delivery=self._report)
                break
            except BufferError:  # local queue full: let it drain
                self.p.poll(0.5)
        self.p.poll(0)

    def flush(self) -> None:
        left = self.p.flush(30)
        if left or self.errors:
            raise RuntimeError(f"Kafka: {left} messages not delivered, {self.errors} delivery errors")


class KafkaConsumer:
    def __init__(self, bootstrap: str, group_id: str) -> None:
        from confluent_kafka import Consumer as C

        self.c = C({"bootstrap.servers": bootstrap, "group.id": group_id, "enable.auto.commit": False,
                    "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
        self.topic = ""
        self.parts: list[int] = []

    def assign(self, topic: str, start: dict[int, int]) -> list[int]:
        from confluent_kafka import OFFSET_BEGINNING, TopicPartition

        meta = self.c.list_topics(topic, timeout=10).topics[topic]
        if meta.error is not None:
            raise RuntimeError(f"topic {topic}: {meta.error}")
        self.topic, self.parts = topic, sorted(meta.partitions)
        self.c.assign([TopicPartition(topic, p, start.get(p, OFFSET_BEGINNING)) for p in self.parts])
        return self.parts

    def poll_batch(self, max_messages: int, timeout_s: float) -> list[Message]:
        out = []
        for m in self.c.consume(num_messages=max_messages, timeout=timeout_s):
            if m.error() is not None:
                continue  # partition EOF and transient errors; real failures surface as lag
            out.append(Message(m.topic(), m.partition(), m.offset(), m.key() or b"", m.value() or b""))
        return out

    def lag(self) -> int:
        from confluent_kafka import TopicPartition

        total = 0
        for p in self.parts:
            _, high = self.c.get_watermark_offsets(TopicPartition(self.topic, p), timeout=5, cached=False)
            pos = self.c.position([TopicPartition(self.topic, p)])[0].offset
            total += max(0, high - pos) if pos >= 0 else high
        return total

    def close(self) -> None:
        self.c.close()


def ensure_topics(bootstrap: str, topics: dict[str, dict], partitions: int = 3) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=10).topics
    new = [NewTopic(t, num_partitions=partitions, replication_factor=1, config=cfg)
           for t, cfg in topics.items() if t not in existing]
    for t, f in admin.create_topics(new).items() if new else []:
        try:
            f.result()
        except Exception as e:  # created concurrently by another process
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise RuntimeError(f"creating {t}: {e}") from e
