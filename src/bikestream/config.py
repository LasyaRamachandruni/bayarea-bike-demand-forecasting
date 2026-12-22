"""Settings for the streaming side. Everything has an environment override."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

GBFS_BASE = "https://gbfs.lyft.com/gbfs/2.3/bay/en"
STATUS_TOPIC = "bike.station_status"
INFO_TOPIC = "bike.station_info"


@dataclass(frozen=True)
class Settings:
    home: Path = field(default_factory=lambda: Path(os.environ.get("BIKESTREAM_HOME") or "data/stream").resolve())
    kafka: str = field(default_factory=lambda: os.environ.get("KAFKA_BOOTSTRAP", ""))  # empty: in-memory broker
    redis_url: str = field(default_factory=lambda: os.environ.get("REDIS_URL", ""))  # empty: in-memory online store
    gbfs_base: str = field(default_factory=lambda: os.environ.get("GBFS_BASE", GBFS_BASE))
    group_id: str = "bikestream-processor"
    # Events whose time is more than this behind the newest event seen are "too late"
    # for the online state (they still land in bronze, marked).
    allowed_lateness_s: int = 600
    # Online state keeps this much history per station: enough for the longest feature window.
    online_history_s: int = 75 * 60
    batch_max_messages: int = 5000
    batch_max_seconds: float = 5.0

    @property
    def warehouse(self) -> Path:
        return self.home / "warehouse"

    @property
    def catalog_uri(self) -> str:
        return f"sqlite:///{self.home / 'catalog.db'}"

    def ensure(self) -> Settings:
        self.warehouse.mkdir(parents=True, exist_ok=True)
        return self
