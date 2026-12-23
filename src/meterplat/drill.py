"""Restore drill: back up, restore into a scratch database, prove the copy matches, tear it down.

The source checksums are taken inside the same snapshot pg_dump uses (pg_export_snapshot plus
pg_dump --snapshot), so consumers writing during the drill can't cause a false mismatch. Every
table gets a row count and a content hash; reading partitions also get a watt-hour total.

Production restores the latest RDS snapshot into a scratch instance; the check and the record
it leaves are the same.
"""
from __future__ import annotations

import json
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from psycopg import sql

from .config import Settings
from .db import connect, db_name, job

CHECK_SCHEMAS = ("ref", "core", "ops", "sim")


def tables(conn: psycopg.Connection) -> list[tuple[str, str]]:
    return conn.execute("""
        select n.nspname, c.relname from pg_class c join pg_namespace n on n.oid = c.relnamespace
        where c.relkind = 'r' and n.nspname = any(%s) and not (n.nspname = 'ops' and c.relname = 'job_runs')
        order by 1, 2
    """, (list(CHECK_SCHEMAS),)).fetchall()


def checksums(conn: psycopg.Connection) -> dict[str, list]:
    out = {}
    for schema, name in tables(conn):
        ident = sql.Identifier(schema, name)
        extra = sql.SQL(", coalesce(sum(wh), 0)") if name.startswith("readings_p") else sql.SQL(", null")
        row = conn.execute(sql.SQL("select count(*), coalesce(sum(hashtext(t::text)::bigint), 0){} from {} t")
                           .format(extra, ident)).fetchone()
        out[f"{schema}.{name}"] = [int(row[0]), int(row[1]), None if row[2] is None else int(row[2])]
    return out


def _url_for(url: str, dbname: str) -> str:
    from urllib.parse import urlsplit, urlunsplit

    p = urlsplit(url)
    return urlunsplit((p.scheme, p.netloc, "/" + dbname, p.query, p.fragment))


def drop_scratch(s: Settings, name: str, attempts: int = 15) -> None:
    """Drop the scratch database. A plain DROP DATABASE cancels autovacuum workers on it by itself;
    WITH (FORCE) would need the right to terminate them, which a non-superuser doesn't have."""
    with connect(s.owner_url, autocommit=True) as ac:
        for attempt in range(attempts):
            try:
                ac.execute(sql.SQL("drop database if exists {}").format(sql.Identifier(name)))
                return
            except psycopg.errors.ObjectInUse:
                if attempt == attempts - 1:
                    raise
                time.sleep(2)


def run(conn: psycopg.Connection, s: Settings) -> dict:
    with job(conn, "drill") as detail:
        started = datetime.now(UTC)
        stamp = started.strftime("%Y%m%d%H%M%S")
        Path(s.backup_dir).mkdir(parents=True, exist_ok=True)
        dump = Path(s.backup_dir) / f"{db_name(s.owner_url)}-{stamp}.dump"
        scratch = f"meters_drill_{stamp}"

        src = connect(s.owner_url)
        src.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        try:
            snap = src.execute("select pg_export_snapshot()").fetchone()[0]
            before = checksums(src)
            t0 = time.monotonic()
            # pg_stat_statements is monitoring state that only a superuser can create; it isn't data.
            subprocess.run(["pg_dump", "--format=custom", f"--snapshot={snap}", f"--file={dump}",
                            "--exclude-extension=pg_stat_statements", f"--dbname={s.owner_url}"],
                           check=True, capture_output=True, text=True)
            dump_s = time.monotonic() - t0
        finally:
            src.rollback()
            src.close()

        with connect(s.owner_url, autocommit=True) as ac:
            ac.execute(sql.SQL("create database {}").format(sql.Identifier(scratch)))
        try:
            t1 = time.monotonic()
            proc = subprocess.run(["pg_restore", "--jobs=2", f"--dbname={_url_for(s.owner_url, scratch)}", str(dump)],
                                  capture_output=True, text=True)
            restore_s = time.monotonic() - t1
            with connect(_url_for(s.owner_url, scratch)) as rc:
                after = checksums(rc)
        finally:
            drop_scratch(s, scratch)
            dump.unlink(missing_ok=True)

        mismatched = sorted(k for k in before.keys() | after.keys() if before.get(k) != after.get(k))
        ok = not mismatched and proc.returncode == 0
        rows = sum(v[0] for v in before.values())
        conn.execute("""insert into ops.drill_runs (started_at, finished_at, ok, dump_seconds, restore_seconds,
                                                    tables_checked, mismatches, detail)
                        values (%s, now(), %s, %s, %s, %s, %s, %s)""",
                     (started, ok, round(dump_s, 2), round(restore_s, 2), len(before), len(mismatched),
                      json.dumps({"rows": rows, "mismatched": mismatched[:20],
                                  "pg_restore_errors": proc.stderr[-1000:] if proc.returncode else ""})))
        conn.commit()
        detail.update(ok=ok, tables=len(before), rows=rows, mismatches=len(mismatched),
                      dump_seconds=round(dump_s, 2), restore_seconds=round(restore_s, 2))
        if not ok:
            raise RuntimeError(f"restore drill failed: {len(mismatched)} mismatched tables, "
                               f"pg_restore exit {proc.returncode}")
    return detail
