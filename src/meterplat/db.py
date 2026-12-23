"""Connections, schema setup and the job bookkeeping every scheduled job goes through."""
from __future__ import annotations

import json
import os
import time
from contextlib import contextmanager
from importlib import resources
from urllib.parse import urlsplit, urlunsplit

import psycopg
from psycopg import sql

from .config import Settings

ROLES = ("meter_owner", "meter_ingest", "meter_reader")


def connect(url: str, autocommit: bool = False) -> psycopg.Connection:
    # Every session works in UTC; local days are computed explicitly with the utility's zone.
    return psycopg.connect(url, autocommit=autocommit, options="-c timezone=UTC")


def _user_password(url: str) -> tuple[str, str]:
    parts = urlsplit(url)
    return parts.username or "", parts.password or ""


def _with_db(url: str, dbname: str) -> str:
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc, "/" + dbname, parts.query, parts.fragment))


def db_name(url: str) -> str:
    return urlsplit(url).path.lstrip("/")


def init(settings: Settings, admin_url: str) -> None:
    """Create the three roles, hand the database to meter_owner, then apply the schema as owner."""
    dbname = db_name(settings.owner_url)
    with connect(admin_url, autocommit=True) as conn:
        for url, extra in ((settings.owner_url, "createdb"), (settings.ingest_url, ""),
                           (settings.reader_url, "")):
            user, password = _user_password(url)
            assert user in ROLES, user
            exists = conn.execute("select 1 from pg_roles where rolname = %s", (user,)).fetchone()
            verb = "alter" if exists else "create"
            conn.execute(sql.SQL("{} role {} with login {} password {}").format(
                sql.SQL(verb), sql.Identifier(user), sql.SQL(extra),
                sql.Literal(password)))
        conn.execute(sql.SQL("alter database {} owner to meter_owner").format(
            sql.Identifier(dbname)))
    with connect(_with_db(admin_url, dbname), autocommit=True) as conn:
        try:
            conn.execute("create extension if not exists pg_stat_statements")
        except psycopg.Error:
            pass  # optional: only useful where shared_preload_libraries loads it
        conn.execute("alter schema public owner to meter_owner")
    ddl = resources.files("meterplat").joinpath("schema.sql").read_text(encoding="utf-8")
    with connect(settings.owner_url, autocommit=True) as conn:
        conn.execute(ddl)
        load_reference_days(conn, settings)


def load_reference_days(conn: psycopg.Connection, settings: Settings) -> None:
    names = {"09-07": "Labor Day", "11-26": "Thanksgiving", "12-25": "Christmas", "01-01": "New Year"}
    for d in settings.holidays:
        conn.execute("insert into ref.holidays (day, name) values (%s, %s) on conflict do nothing",
                     (d, names.get(d.strftime("%m-%d"), "Holiday")))


@contextmanager
def job(conn: psycopg.Connection, name: str, lock: bool = True, wait_s: float = 600):
    """Record a run in ops.job_runs and hold an advisory lock so two copies never overlap.

    The exporter turns these rows into last-success timestamps, so a job that stops running
    raises an alert just as a failing one does.
    """
    key = f"meterplat:{name}"
    if lock:
        deadline = time.monotonic() + wait_s
        while not conn.execute("select pg_try_advisory_lock(hashtext(%s))", (key,)).fetchone()[0]:
            if time.monotonic() > deadline:
                raise TimeoutError(f"job {name} is already running")
            time.sleep(1)
    run_id = conn.execute("insert into ops.job_runs (job) values (%s) returning id", (name,)).fetchone()[0]
    conn.commit()
    detail: dict = {"host": os.environ.get("HOSTNAME", "")}
    try:
        yield detail
    except BaseException as exc:
        conn.rollback()
        detail["error"] = repr(exc)[:500]
        conn.execute("update ops.job_runs set finished_at = now(), ok = false, detail = %s where id = %s",
                     (json.dumps(detail, default=str), run_id))
        conn.commit()
        raise
    else:
        conn.execute("update ops.job_runs set finished_at = now(), ok = true, detail = %s where id = %s",
                     (json.dumps(detail, default=str), run_id))
        conn.commit()
    finally:
        if lock:
            conn.execute("select pg_advisory_unlock(hashtext(%s))", (key,))
            conn.commit()
