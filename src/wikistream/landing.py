import hashlib
import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

MS_HOUR = 3_600_000

SCHEMA = pa.schema(
    [
        ("src_offset", pa.int64()),
        ("event_id", pa.string()),
        ("wiki", pa.string()),
        ("type", pa.string()),
        ("namespace", pa.int32()),
        ("editor_key", pa.binary(16)),
        ("bot", pa.bool_()),
        ("minor", pa.bool_()),
        ("event_ts_ms", pa.int64()),
        ("length_old", pa.int64()),
        ("length_new", pa.int64()),
        ("produced_at_ms", pa.int64()),
    ]
)


@dataclass(frozen=True, slots=True)
class LandedFile:
    path: Path
    first: int
    last: int
    event_hour: datetime
    rows: int
    max_event_ms: int
    max_produced_at_ms: int


def to_landing_row(
    record: dict, major: int, src_offset: int, produced_at_ms: int, salt: bytes
) -> dict:
    user = record["user"] if major == 1 else record["editor"]
    event_ts_ms = record["timestamp"] * 1000 if major == 1 else record["event_ts"]
    return {
        "src_offset": src_offset,
        "event_id": record["event_id"],
        "wiki": record["wiki"],
        "type": record["type"],
        "namespace": record["namespace"],
        "editor_key": None if user is None else hashlib.sha256(salt + user.encode()).digest()[:16],
        "bot": record["bot"],
        "minor": record["minor"],
        "event_ts_ms": event_ts_ms,
        "length_old": record["length_old"],
        "length_new": record["length_new"],
        "produced_at_ms": produced_at_ms,
    }


def write_files(
    rows: list[dict], root: Path, stream: str, first: int, last: int
) -> list[LandedFile]:
    by_hour = defaultdict(list)
    for row in rows:
        by_hour[row["event_ts_ms"] // MS_HOUR * MS_HOUR].append(row)
    files = []
    for hour_ms, hour_rows in sorted(by_hour.items()):
        hour = datetime.fromtimestamp(hour_ms // 1000, UTC)
        folder = (
            Path(root) / "wiki-recentchange" / f"event_date={hour:%Y-%m-%d}" / f"hour={hour:%H}"
        )
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{stream}-{first:015d}-{last:015d}.parquet"
        tmp = path.with_suffix(".tmp")
        pq.write_table(pa.Table.from_pylist(hour_rows, schema=SCHEMA), tmp)
        os.replace(tmp, path)
        files.append(
            LandedFile(
                path,
                first,
                last,
                hour,
                len(hour_rows),
                max(r["event_ts_ms"] for r in hour_rows),
                max(r["produced_at_ms"] for r in hour_rows),
            )
        )
    return files
