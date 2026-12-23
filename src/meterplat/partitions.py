"""Daily partitions of core.readings, cut at local midnight and created ahead of need.

A reading whose day has no partition can't be inserted, so the runway (days of partitions
ahead of as_of) is exported as a metric and alerted on.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta

import psycopg
from psycopg import sql

from .config import Settings
from .timeutil import day_bounds, days

NAME_RE = re.compile(r"^readings_p(\d{8})$")


def partition_name(day: date) -> str:
    return f"readings_p{day:%Y%m%d}"


def existing(conn: psycopg.Connection) -> dict[date, str]:
    rows = conn.execute("""
        select c.relname from pg_inherits i
        join pg_class c on c.oid = i.inhrelid
        join pg_class p on p.oid = i.inhparent
        join pg_namespace n on n.oid = p.relnamespace
        where n.nspname = 'core' and p.relname = 'readings'
    """).fetchall()
    out = {}
    for (name,) in rows:
        m = NAME_RE.match(name)
        if m:
            out[datetime.strptime(m.group(1), "%Y%m%d").date()] = name
    return out


def create(conn: psycopg.Connection, day: date, settings: Settings) -> bool:
    start, end = day_bounds(day, settings.tz)
    name = partition_name(day)
    res = conn.execute(sql.SQL(
        "create table if not exists core.{} partition of core.readings for values from ({}) to ({})"
    ).format(sql.Identifier(name), sql.Literal(start), sql.Literal(end)))
    return res.statusmessage == "CREATE TABLE"


def ensure(conn: psycopg.Connection, settings: Settings, first: date | None = None) -> list[date]:
    """Create any missing partitions from `first` (default: the first hot day) to as_of + ahead_days."""
    have = existing(conn)
    first = first or settings.first_hot_day
    archived = {r[0] for r in conn.execute("select local_day from ops.archive_runs where dropped_at is not null")}
    made = []
    for d in days(first, settings.as_of + timedelta(days=settings.ahead_days)):
        if d not in have and d not in archived:
            create(conn, d, settings)
            made.append(d)
    conn.commit()
    return made


def runway_days(conn: psycopg.Connection, settings: Settings) -> int:
    have = existing(conn)
    d = settings.as_of
    while d + timedelta(days=1) in have:
        d += timedelta(days=1)
    return (d - settings.as_of).days


def maintain(conn: psycopg.Connection, settings: Settings) -> dict:
    from .db import job

    with job(conn, "partitions") as detail:
        made = ensure(conn, settings, first=min(settings.start, settings.first_hot_day))
        detail["created"] = len(made)
        detail["runway_days"] = runway_days(conn, settings)
    return detail
