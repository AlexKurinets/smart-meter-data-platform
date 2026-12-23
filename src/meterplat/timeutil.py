"""Local days, interval grids and hour-of-week slots in the utility's time zone.

A local day runs from local midnight to the next local midnight, so the spring daylight saving
day has 92 fifteen-minute intervals and the autumn one has 100.
"""
from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

INTERVAL = timedelta(minutes=15)
SLOTS_PER_WEEK = 7 * 96


def day_bounds(day: date, tz: ZoneInfo) -> tuple[datetime, datetime]:
    start = datetime.combine(day, time(0), tzinfo=tz).astimezone(UTC)
    end = datetime.combine(day + timedelta(days=1), time(0), tzinfo=tz).astimezone(UTC)
    return start, end


def expected_intervals(day: date, tz: ZoneInfo) -> int:
    start, end = day_bounds(day, tz)
    return int((end - start) / INTERVAL)


def interval_starts(day: date, tz: ZoneInfo) -> list[datetime]:
    start, end = day_bounds(day, tz)
    out, t = [], start
    while t < end:
        out.append(t)
        t += INTERVAL
    return out


def local_day(ts: datetime, tz: ZoneInfo) -> date:
    return ts.astimezone(tz).date()


def week_start(day: date) -> date:
    return day - timedelta(days=day.weekday())


def slot_of(ts: datetime, tz: ZoneInfo, holidays: frozenset[date] = frozenset()) -> int:
    """Hour-of-week slot (0..671) for a 15-minute interval; holidays map to Sunday."""
    lt = ts.astimezone(tz)
    dow = 6 if lt.date() in holidays else lt.weekday()
    return dow * 96 + lt.hour * 4 + lt.minute // 15


def days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]
