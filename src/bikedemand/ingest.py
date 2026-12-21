"""Raw trip files -> bronze.

Bay Wheels publishes one zip per month in a public S3 bucket. The file names
aren't consistent (`202509-baywheels-tripdata.csv.zip`, `202510-baywheels-tripdata.zip`,
`202609-lyftbikes-tripdata.zip`), so files are found by listing the bucket and
reading the month from the name, not by building names.

- Idempotent: a manifest records each file's ETag; a file is downloaded and
  landed again only if it changed (Lyft sometimes republishes a month).
- Schema contract: a file without the expected columns fails the run, naming
  the missing columns, instead of loading half a table.
- Bronze keeps every value as text, plus the source file and load time. Types
  and validity rules are applied in dbt, where bad rows are quarantined, not lost.
"""

from __future__ import annotations

import io
import json
import re
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

import duckdb

from .config import BUCKET_URL, TRIP_COLUMNS, Paths

MONTH_KEY = re.compile(r"^(\d{6})-[a-z]+-tripdata(\.csv)?\.zip$")


@dataclass(frozen=True)
class SourceFile:
    key: str
    month: str  # YYYYMM
    etag: str
    size: int


class Source(Protocol):
    def list(self) -> list[SourceFile]: ...
    def fetch(self, key: str) -> bytes: ...


def pick_monthly(files: Iterable[SourceFile]) -> dict[str, SourceFile]:
    """One file per month. If a month appears twice, keep the larger file."""
    by_month: dict[str, SourceFile] = {}
    for f in files:
        if f.month not in by_month or f.size > by_month[f.month].size:
            by_month[f.month] = f
    return dict(sorted(by_month.items()))


class S3Source:
    """The public Bay Wheels bucket, read over plain HTTPS (no credentials)."""

    def __init__(self, url: str = BUCKET_URL) -> None:
        self.url = url.rstrip("/")

    def _get(self, url: str, tries: int = 4) -> bytes:
        for attempt in range(tries):
            try:
                with urllib.request.urlopen(url, timeout=120) as r:
                    return r.read()
            except OSError:
                if attempt == tries - 1:
                    raise
                time.sleep(2**attempt)
        raise AssertionError("unreachable")

    def list(self) -> list[SourceFile]:
        ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
        out, token = [], None
        while True:
            q = "?list-type=2" + (f"&continuation-token={urllib.parse.quote(token)}" if token else "")
            root = ET.fromstring(self._get(self.url + q))
            for c in root.findall("s3:Contents", ns):
                key = c.findtext("s3:Key", default="", namespaces=ns)
                m = MONTH_KEY.match(key)
                if m:
                    etag = c.findtext("s3:ETag", default="", namespaces=ns).strip('"')
                    size = int(c.findtext("s3:Size", default="0", namespaces=ns))
                    out.append(SourceFile(key, m.group(1), etag, size))
            if root.findtext("s3:IsTruncated", namespaces=ns) != "true":
                return out
            token = root.findtext("s3:NextContinuationToken", namespaces=ns)

    def fetch(self, key: str) -> bytes:
        return self._get(f"{self.url}/{key}")


class LocalSource:
    """A folder of zips named like the bucket's, for tests and offline runs."""

    def __init__(self, folder: Path) -> None:
        self.folder = Path(folder)

    def list(self) -> list[SourceFile]:
        out = []
        for p in sorted(self.folder.glob("*.zip")):
            m = MONTH_KEY.match(p.name)
            if m:
                out.append(SourceFile(p.name, m.group(1), f"{p.stat().st_mtime_ns}-{p.stat().st_size}", p.stat().st_size))
        return out

    def fetch(self, key: str) -> bytes:
        return (self.folder / key).read_bytes()


class SchemaError(ValueError):
    pass


class VolumeError(ValueError):
    pass


# A month with less than 40% or more than 250% of the typical month's rows is
# more likely a partial or broken export than real demand. Seasonal swings in
# Bay Wheels data stay well inside this band.
VOLUME_BAND = (0.4, 2.5)


def check_volumes(rows_by_month: dict[str, int], months: list[str]) -> list[str]:
    """Months whose row count is far from the median of the others."""
    bad = []
    for m in months:
        others = sorted(v for k, v in rows_by_month.items() if k != m)
        if len(others) < 3:
            continue
        median = others[len(others) // 2]
        ratio = rows_by_month[m] / max(median, 1)
        if not VOLUME_BAND[0] <= ratio <= VOLUME_BAND[1]:
            bad.append(f"{m}: {rows_by_month[m]:,} rows, {ratio:.2f}x the median month ({median:,})")
    return bad


def csv_from_zip(data: bytes) -> tuple[str, bytes]:
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        names = [n for n in z.namelist() if n.endswith(".csv") and not n.startswith("__MACOSX")]
        if len(names) != 1:
            raise SchemaError(f"expected one CSV in the zip, found {names}")
        return names[0], z.read(names[0])


def land_month(con: duckdb.DuckDBPyConnection, csv_path: Path, out: Path, source_key: str) -> int:
    header = csv_path.open("r", encoding="utf-8-sig").readline().strip().split(",")
    header = [h.strip().strip('"') for h in header]
    missing = [c for c in TRIP_COLUMNS if c not in header]
    if missing:
        raise SchemaError(f"{source_key}: missing columns {missing}; got {header}")
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp.parquet")
    cols = ", ".join(f'"{c}"' for c in TRIP_COLUMNS)
    loaded_at = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    con.execute(
        f"""
        COPY (
          SELECT {cols}, ? AS source_file, CAST(? AS TIMESTAMP) AS loaded_at
          FROM read_csv(?, all_varchar = true, header = true)
        ) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)
        """,
        [source_key, loaded_at, str(csv_path)],
    )
    tmp.replace(out)  # readers never see a half-written month
    row = con.execute(f"SELECT count(*) FROM '{out}'").fetchone()
    assert row is not None
    return int(row[0])


def ingest(p: Paths, source: Source, months: int | None = None, start: str | None = None, log=print,
           allow_volume_anomaly: bool = False) -> dict:
    """Download and land the last `months` months (or every month from `start`)."""
    p.ensure()
    manifest_path = p.raw / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    available = pick_monthly(source.list())
    chosen = [m for m in available if not start or m >= start]
    if months:
        chosen = chosen[-months:]
    if not chosen:
        raise RuntimeError("no monthly files found at the source")

    report: dict = {"landed": {}, "unchanged": [], "months": chosen, "volume_anomalies": []}
    con = duckdb.connect()
    for month in chosen:
        f = available[month]
        out = p.bronze / "trips" / f"month={month}" / "trips.parquet"
        if manifest.get(month, {}).get("etag") == f.etag and out.exists():
            report["unchanged"].append(month)
            continue
        log(f"{month}: downloading {f.key} ({f.size / 1e6:.1f} MB)")
        name, csv = csv_from_zip(source.fetch(f.key))
        csv_path = p.raw / f"{month}.csv"
        csv_path.write_bytes(csv)
        rows = land_month(con, csv_path, out, f.key)
        csv_path.unlink()
        # Check the month against the others before recording it: a rejected month is
        # removed and left out of the manifest, so the next run tries it again.
        known = {m: manifest[m]["rows"] for m in chosen if m in manifest and m != month}
        bad = check_volumes({**known, month: rows}, [month])
        if bad:
            report["volume_anomalies"] = report.get("volume_anomalies", []) + bad
            if not allow_volume_anomaly:
                out.unlink()
                manifest.pop(month, None)
                manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True))
                raise VolumeError(f"row count out of the expected band, month not loaded "
                                  f"(rerun with allow_volume_anomaly to load it anyway): {bad[0]}")
        manifest[month] = {"key": f.key, "etag": f.etag, "rows": rows}
        manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True))
        report["landed"][month] = rows
        log(f"{month}: {rows:,} rows -> bronze")
    # Months that fell out of the window are removed, so bronze matches the window.
    for d in (p.bronze / "trips").glob("month=*"):
        if d.name.split("=")[1] not in chosen:
            for part in d.iterdir():
                part.unlink()
            d.rmdir()
    return report
