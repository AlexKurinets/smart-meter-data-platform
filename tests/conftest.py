"""Tests run against a real Postgres 17 server.

TEST_DATABASE_URL is a superuser URL (for example postgresql://postgres:postgres@localhost:5432/postgres).
Each test that asks for `db` gets a freshly created `meters_test` database with the three roles
and the schema applied, exactly as `meterctl db init` does it.
"""
from __future__ import annotations

import os
from datetime import UTC, date, datetime, timedelta
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest

from meterplat import db as dbmod
from meterplat import partitions
from meterplat.config import Settings
from meterplat.timeutil import interval_starts

ADMIN = os.environ.get("TEST_DATABASE_URL")
TEST_DB = "meters_test"


def _url(user: str, password: str, dbname: str) -> str:
    p = urlsplit(ADMIN)
    return urlunsplit((p.scheme, f"{user}:{password}@{p.hostname}:{p.port or 5432}", "/" + dbname, "", ""))


def make_settings(tmp_path, **kw) -> Settings:
    base = dict(
        owner_url=_url("meter_owner", "owner-dev", TEST_DB),
        ingest_url=_url("meter_ingest", "ingest-dev", TEST_DB),
        reader_url=_url("meter_reader", "reader-dev", TEST_DB),
        as_of=date(2026, 11, 29), sim_days=35, sim_meters=60, hot_days=28, ahead_days=7,
        crew_capacity=6, random_slots=4, lake_dir=str(tmp_path / "lake"), backup_dir=str(tmp_path / "backups"),
    )
    base.update(kw)
    return Settings(**base)


def fresh_database(settings: Settings) -> None:
    if not ADMIN:
        pytest.skip("TEST_DATABASE_URL not set")
    with psycopg.connect(ADMIN, autocommit=True) as conn:
        conn.execute(f"drop database if exists {TEST_DB} with (force)")
        conn.execute(f"create database {TEST_DB}")
    p = urlsplit(ADMIN)
    dbmod.init(settings, urlunsplit((p.scheme, p.netloc, "/" + TEST_DB, "", "")))


@pytest.fixture
def settings(tmp_path):
    return make_settings(tmp_path)


@pytest.fixture
def db(settings):
    fresh_database(settings)
    return settings


@pytest.fixture
def owner(db):
    conn = dbmod.connect(db.owner_url)
    yield conn
    conn.close()


def add_meters(conn, rows):
    """rows: (meter_id, feeder_id, rate_class, has_solar, max_wh)"""
    with conn.cursor() as cur:
        for f in {r[1] for r in rows}:
            cur.execute("insert into ref.feeders values (%s, 'SUB-01') on conflict do nothing", (f,))
        cur.executemany("insert into ref.meters values (%s, %s, %s, %s, %s)", rows)
    conn.commit()


def make_partitions(conn, settings, first: date, last: date):
    d = first
    while d <= last:
        partitions.create(conn, d, settings)
        d += timedelta(days=1)
    conn.commit()


def insert_reads(conn, rows, quality="A", version=1):
    """rows: (meter_id, read_at, wh)"""
    with conn.cursor() as cur:
        with cur.copy("copy core.readings (meter_id, read_at, wh, quality, version, received_at) from stdin") as cp:
            now = datetime.now(UTC)
            for m, ts, wh in rows:
                cp.write_row((m, ts, wh, quality, version, now))
    conn.commit()


def day_reads(settings, meter_id, day, fn):
    return [(meter_id, ts, fn(ts)) for ts in interval_starts(day, settings.tz)]
