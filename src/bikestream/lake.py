"""Iceberg tables (pyiceberg, SQL catalog, files on local disk or any object store).

bike.status_events   bronze: every Kafka message exactly once, with its partition, offset
                     and what the processor made of it (issue: null, duplicate, late,
                     too_late, invalid). Partitioned by day of event time.
bike.station_info    station names, short names (the trip data's station IDs) and
                     capacity; upserted on station_id.

Each append to status_events carries, in the snapshot's properties, the next
Kafka offset per partition. The data and the offsets commit together, so the
table itself says how far the stream has been read.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from .config import Settings

OFFSETS_PROP = "bikestream.offsets"

EVENTS_SCHEMA = Schema(
    NestedField(1, "station_id", StringType(), required=False),
    NestedField(2, "event_time", TimestamptzType(), required=False),
    NestedField(3, "bikes", IntegerType(), required=False),
    NestedField(4, "ebikes", IntegerType(), required=False),
    NestedField(5, "bikes_disabled", IntegerType(), required=False),
    NestedField(6, "docks", IntegerType(), required=False),
    NestedField(7, "docks_disabled", IntegerType(), required=False),
    NestedField(8, "is_installed", BooleanType(), required=False),
    NestedField(9, "is_renting", BooleanType(), required=False),
    NestedField(10, "is_returning", BooleanType(), required=False),
    NestedField(11, "feed_updated", TimestamptzType(), required=False),
    NestedField(12, "collected_at", TimestamptzType(), required=False),
    NestedField(13, "processed_at", TimestamptzType(), required=False),
    NestedField(14, "kafka_partition", IntegerType(), required=False),
    NestedField(15, "kafka_offset", LongType(), required=False),
    NestedField(16, "issue", StringType(), required=False),
)
EVENTS_ARROW = pa.schema([
    ("station_id", pa.string()), ("event_time", pa.timestamp("us", tz="UTC")),
    ("bikes", pa.int32()), ("ebikes", pa.int32()), ("bikes_disabled", pa.int32()),
    ("docks", pa.int32()), ("docks_disabled", pa.int32()),
    ("is_installed", pa.bool_()), ("is_renting", pa.bool_()), ("is_returning", pa.bool_()),
    ("feed_updated", pa.timestamp("us", tz="UTC")), ("collected_at", pa.timestamp("us", tz="UTC")),
    ("processed_at", pa.timestamp("us", tz="UTC")),
    ("kafka_partition", pa.int32()), ("kafka_offset", pa.int64()), ("issue", pa.string()),
])

INFO_SCHEMA = Schema(
    NestedField(1, "station_id", StringType(), required=True),
    NestedField(2, "short_name", StringType(), required=False),
    NestedField(3, "name", StringType(), required=False),
    NestedField(4, "lat", DoubleType(), required=False),
    NestedField(5, "lon", DoubleType(), required=False),
    NestedField(6, "capacity", IntegerType(), required=False),
    NestedField(7, "region_id", StringType(), required=False),
    NestedField(8, "updated_at", TimestamptzType(), required=False),
    identifier_field_ids=[1],
)
INFO_ARROW = pa.schema([
    pa.field("station_id", pa.string(), nullable=False), ("short_name", pa.string()), ("name", pa.string()),
    ("lat", pa.float64()), ("lon", pa.float64()), ("capacity", pa.int32()), ("region_id", pa.string()),
    ("updated_at", pa.timestamp("us", tz="UTC")),
])


def ts(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, UTC)


class Lake:
    def __init__(self, s: Settings) -> None:
        s.ensure()
        self.catalog = SqlCatalog("bikestream", uri=s.catalog_uri, warehouse=s.warehouse.as_uri())
        self.catalog.create_namespace_if_not_exists("bike")
        self.events = self.catalog.create_table_if_not_exists(
            "bike.status_events", schema=EVENTS_SCHEMA,
            partition_spec=PartitionSpec(PartitionField(2, 1000, DayTransform(), "event_day")))
        self.info = self.catalog.create_table_if_not_exists("bike.station_info", schema=INFO_SCHEMA)

    def committed_offsets(self) -> dict[int, int]:
        """The next offset to read per partition, as of the last commit of status_events."""
        self.events = self.catalog.load_table("bike.status_events")
        snap = self.events.current_snapshot()
        while snap is not None:
            raw = snap.summary.get(OFFSETS_PROP) if snap.summary else None
            if raw:
                return {int(k): int(v) for k, v in json.loads(raw).items()}
            snap = self.events.snapshot_by_id(snap.parent_snapshot_id) if snap.parent_snapshot_id else None
        return {}

    def append_events(self, rows: pa.Table, next_offsets: dict[int, int]) -> None:
        """Data and offsets in one commit: either both are in the table or neither is."""
        merged = {**self.committed_offsets(), **next_offsets}
        self.events.append(rows, snapshot_properties={OFFSETS_PROP: json.dumps(merged, sort_keys=True)})

    def upsert_info(self, rows: pa.Table) -> None:
        if rows.num_rows:
            self.info.upsert(rows)

    def table(self, name: str) -> Table:
        return self.catalog.load_table(f"bike.{name}")
