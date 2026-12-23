"""The versioned merge that makes a second delivery harmless.

A batch is copied into a temporary staging table and merged into core.readings with one
INSERT ... ON CONFLICT. An existing row is overwritten only when the incoming read carries a
higher head-end version, or when the row is an estimate that filled a gap (version 0). The
caller commits the transaction before it commits Kafka offsets, so a crash between the two
replays the batch and the merge finds nothing to change.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import psycopg

from .messages import Block

MERGE_SQL = """
insert into core.readings as r (meter_id, read_at, wh, quality, version, method, received_at)
select distinct on (meter_id, read_at) meter_id, read_at, wh, 'A', version, null, %(received_at)s
from pg_temp.stage_readings
order by meter_id, read_at, version desc
on conflict (meter_id, read_at) do update
    set wh = excluded.wh, quality = 'A', version = excluded.version, method = null,
        received_at = excluded.received_at
    where excluded.version > r.version or (r.quality = 'E' and r.version = 0)
returning read_at
"""


@dataclass
class MergeResult:
    staged: int = 0
    written: int = 0      # inserted, or overwrote an older version or a gap estimate
    days_touched: set[date] = field(default_factory=set)

    @property
    def unchanged(self) -> int:
        return self.staged - self.written


def merge_blocks(conn: psycopg.Connection, blocks: Iterable[Block], tz: ZoneInfo,
                 received_at: datetime) -> MergeResult:
    """Merge inside the caller's transaction; the caller commits."""
    res = MergeResult()
    with conn.cursor() as cur:
        cur.execute("""create temp table if not exists stage_readings
                       (meter_id text, read_at timestamptz, wh integer, version smallint)
                       on commit delete rows""")
        keys = set()
        with cur.copy("copy pg_temp.stage_readings (meter_id, read_at, wh, version) from stdin") as cp:
            for b in blocks:
                for ts, wh in b.reads():
                    cp.write_row((b.meter_id, ts, wh, b.version))
                    keys.add((b.meter_id, ts))
        res.staged = len(keys)
        if not keys:
            return res
        cur.execute(MERGE_SQL, {"received_at": received_at})
        for (ts,) in cur.fetchall():
            res.written += 1
            lt = ts.astimezone(tz)
            res.days_touched.add(lt.date())
            if lt.hour == 0:
                # a read in the first local hour can change how the previous day's last gap is filled
                res.days_touched.add(lt.date() - timedelta(days=1))
    if res.days_touched:
        touch_days(conn, res.days_touched, received_at)
    return res


def touch_days(conn: psycopg.Connection, days: Iterable[date], at: datetime) -> None:
    with conn.cursor() as cur:
        cur.executemany("""insert into ops.day_status (local_day, touched_at) values (%s, %s)
                           on conflict (local_day) do update set touched_at = excluded.touched_at""",
                        [(d, at) for d in sorted(days)])
