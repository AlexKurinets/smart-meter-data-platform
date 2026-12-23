"""Head-end block messages: one meter's 4-hour block of 16 interval reads.

Each block is checked on its own, so one malformed block goes to the dead-letter table with
its reason and the rest of the batch still lands.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

READS_PER_BLOCK = 16
STEP = timedelta(minutes=15)


@dataclass(frozen=True)
class Block:
    meter_id: str
    block_start: datetime
    values: tuple[int | None, ...]
    version: int

    def reads(self):
        for i, v in enumerate(self.values):
            if v is not None:
                yield self.block_start + i * STEP, v


@dataclass(frozen=True)
class Rejected:
    reason: str
    meter_id: str | None


def encode(meter_id: str, block_start: datetime, values, version: int = 1, sent_at: datetime | None = None,
           interval_minutes: int = 15) -> bytes:
    return json.dumps({
        "meter_id": meter_id,
        "block_start": block_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "interval_minutes": interval_minutes,
        "values": list(values),
        "version": version,
        "sent_at": (sent_at or block_start + 4 * timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }, separators=(",", ":")).encode()


def parse(raw: bytes | None, known_meters: set[str], partition_days: set[date], tz: ZoneInfo) -> Block | Rejected:
    try:
        doc = json.loads(raw or b"")
    except (ValueError, UnicodeDecodeError):
        return Rejected("bad_json", None)
    if not isinstance(doc, dict):
        return Rejected("bad_json", None)
    meter_id = doc.get("meter_id")
    if not isinstance(meter_id, str) or meter_id not in known_meters:
        return Rejected("unknown_meter", meter_id if isinstance(meter_id, str) else None)
    if doc.get("interval_minutes") != 15:
        return Rejected("bad_interval", meter_id)
    values = doc.get("values")
    if not isinstance(values, list) or len(values) != READS_PER_BLOCK:
        return Rejected("bad_length", meter_id)
    if any(v is not None and (not isinstance(v, int) or isinstance(v, bool)) for v in values):
        return Rejected("bad_value", meter_id)
    version = doc.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or not 1 <= version <= 32767:
        return Rejected("bad_version", meter_id)
    try:
        start = datetime.strptime(doc.get("block_start", ""), "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=ZoneInfo("UTC"))
    except (TypeError, ValueError):
        return Rejected("bad_timestamp", meter_id)
    if start.minute % 15 or start.second:
        return Rejected("misaligned", meter_id)
    first, last = start, start + (READS_PER_BLOCK - 1) * STEP
    if first.astimezone(tz).date() not in partition_days or last.astimezone(tz).date() not in partition_days:
        return Rejected("no_partition", meter_id)
    return Block(meter_id, start, tuple(values), version)
