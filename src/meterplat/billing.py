"""Billing determinants and hourly rollups for one local day, plus the daily job that drives them.

A meter-day is billable only when every expected interval (92, 96 or 100 depending on daylight
saving) is an actual or an estimated read. Days are processed only when new readings touch
them, so the nightly run handles new days instead of rescanning the month.
"""
from __future__ import annotations

from datetime import UTC, date, datetime

import psycopg

from . import partitions, vee
from .config import Settings
from .db import job
from .timeutil import day_bounds, expected_intervals

ON_PEAK = (16, 21)   # weekdays, 16:00 to 21:00 local, holidays excluded


def billing_day(conn: psycopg.Connection, s: Settings, day: date) -> int:
    start, end = day_bounds(day, s.tz)
    exp = expected_intervals(day, s.tz)
    res = conn.execute("""
        insert into core.billing_days as b
            (meter_id, local_day, intervals_expected, intervals_actual, intervals_estimated, intervals_missing,
             total_wh, on_peak_wh, off_peak_wh, peak_demand_w, billable, computed_at)
        select m.meter_id, %(day)s, %(exp)s,
               count(r.read_at) filter (where r.quality = 'A'),
               count(r.read_at) filter (where r.quality = 'E'),
               %(exp)s - count(r.read_at) filter (where r.quality in ('A', 'E')),
               coalesce(sum(r.wh) filter (where r.quality in ('A', 'E')), 0),
               coalesce(sum(r.wh) filter (where r.quality in ('A', 'E') and %(peak_day)s
                    and extract(hour from r.read_at at time zone %(tz)s) >= %(h0)s
                    and extract(hour from r.read_at at time zone %(tz)s) < %(h1)s), 0),
               0,
               max(r.wh) filter (where r.quality in ('A', 'E')) * 4,
               count(r.read_at) filter (where r.quality in ('A', 'E')) = %(exp)s,
               now()
        from ref.meters m
        left join core.readings r on r.meter_id = m.meter_id and r.read_at >= %(start)s and r.read_at < %(end)s
        group by m.meter_id
        on conflict (meter_id, local_day) do update set
            intervals_expected = excluded.intervals_expected, intervals_actual = excluded.intervals_actual,
            intervals_estimated = excluded.intervals_estimated, intervals_missing = excluded.intervals_missing,
            total_wh = excluded.total_wh, on_peak_wh = excluded.on_peak_wh,
            peak_demand_w = excluded.peak_demand_w, billable = excluded.billable, computed_at = now()
    """, {"day": day, "exp": exp, "start": start, "end": end, "tz": s.tz_name, "h0": ON_PEAK[0],
          "h1": ON_PEAK[1], "peak_day": day.weekday() < 5 and not _is_holiday(conn, day)})
    conn.execute("update core.billing_days set off_peak_wh = total_wh - on_peak_wh where local_day = %s", (day,))
    return res.rowcount


def _is_holiday(conn: psycopg.Connection, day: date) -> bool:
    return conn.execute("select 1 from ref.holidays where day = %s", (day,)).fetchone() is not None


def rollup_day(conn: psycopg.Connection, s: Settings, day: date) -> int:
    start, end = day_bounds(day, s.tz)
    conn.execute("delete from core.usage_hourly where hour_start >= %s and hour_start < %s", (start, end))
    res = conn.execute("""
        insert into core.usage_hourly (meter_id, hour_start, wh, estimated_intervals)
        select meter_id, date_trunc('hour', read_at), sum(wh), count(*) filter (where quality = 'E')
        from core.readings
        where read_at >= %s and read_at < %s and quality in ('A', 'E')
        group by 1, 2
    """, (start, end))
    return res.rowcount


def pending_days(conn: psycopg.Connection, s: Settings) -> list[date]:
    return [r[0] for r in conn.execute("""
        select local_day from ops.day_status
        where (processed_at is null or touched_at > processed_at) and local_day <= %s
        order by local_day
    """, (s.as_of,))]


def run_daily(conn: psycopg.Connection, s: Settings) -> dict:
    """Validate, estimate, compute determinants and rollups for every touched day."""
    with job(conn, "daily") as detail:
        partitions.ensure(conn, s, first=min(s.start, s.first_hot_day))
        have = partitions.existing(conn)
        done, skipped, est = [], [], {"linear": 0, "profile": 0, "class_shape": 0, "not_estimated": 0, "suspect": 0}
        for d in pending_days(conn, s):
            began = datetime.now(UTC)
            if d not in have:
                skipped.append(d.isoformat())   # archived or never created; late reads were dead-lettered
            else:
                counts = vee.run_day(conn, s, d)
                for k, v in counts.items():
                    est[k] += v
                billing_day(conn, s, d)
                rollup_day(conn, s, d)
                done.append(d.isoformat())
            conn.execute("update ops.day_status set processed_at = %s where local_day = %s", (began, d))
            conn.commit()
        detail.update(days=len(done), skipped=skipped, estimates=est)
    return detail
