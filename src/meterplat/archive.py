"""Verified archiving: closed days leave Postgres only after their Parquet copy checks out.

For each partition older than the hot window, the job writes the day's readings to Parquet,
reads the file back with DuckDB, and compares row count, watt-hour total and count of estimated
reads with Postgres. Readings are integer watt-hours, so the totals compare exactly. Only a
matching copy lets the partition be detached and dropped; a mismatch keeps it and fails the run.

The lake is a local directory here (S3 and Athena in production, behind the same layout:
readings/local_day=YYYY-MM-DD/readings.parquet).
"""
from __future__ import annotations

import hashlib
import os
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from . import partitions
from .config import Settings
from .db import connect, job

SCHEMA = pa.schema([("meter_id", pa.string()), ("read_at", pa.timestamp("us", tz="UTC")), ("wh", pa.int32()),
                    ("quality", pa.string()), ("version", pa.int16()), ("method", pa.string())])


class ArchiveMismatch(RuntimeError):
    pass


def lake_file(lake_dir: str, day: date) -> Path:
    return Path(lake_dir) / "readings" / f"local_day={day.isoformat()}" / "readings.parquet"


def _pg_totals(conn: psycopg.Connection, name: str) -> tuple[int, int, int]:
    row = conn.execute(sql.SQL(
        "select count(*), coalesce(sum(wh), 0), count(*) filter (where quality = 'E') from core.{}"
    ).format(sql.Identifier(name))).fetchone()
    return int(row[0]), int(row[1]), int(row[2])


def parquet_totals(path: Path) -> tuple[int, int, int]:
    row = duckdb.sql(
        f"select count(*), coalesce(sum(wh), 0), count(*) filter (where quality = 'E') "
        f"from read_parquet('{path.as_posix()}')").fetchone()
    return int(row[0]), int(row[1]), int(row[2])


def write_day(conn: psycopg.Connection, name: str, path: Path) -> None:
    cols = {f.name: [] for f in SCHEMA}
    with conn.cursor(name=f"export_{name}") as cur:
        cur.itersize = 50_000
        cur.execute(sql.SQL("select meter_id, read_at, wh, quality, version, method from core.{} order by meter_id, read_at")
                    .format(sql.Identifier(name)))
        for row in cur:
            for f, v in zip(SCHEMA.names, row, strict=True):
                cols[f].append(v)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(pa.table(cols, schema=SCHEMA), tmp, compression="zstd")
    os.replace(tmp, path)


def archive_day(conn: psycopg.Connection, s: Settings, day: date, name: str, writer=write_day) -> dict:
    pending = conn.execute("""select 1 from ops.day_status where local_day = %s
                              and (processed_at is null or touched_at > processed_at)""", (day,)).fetchone()
    if pending:
        return {"day": day.isoformat(), "skipped": "not processed yet"}
    path = lake_file(s.lake_dir, day)
    writer(conn, name, path)
    conn.commit()
    pg = _pg_totals(conn, name)
    pf = parquet_totals(path)
    if pg != pf:
        raise ArchiveMismatch(f"{day}: postgres {pg} != parquet {pf}; partition kept")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    conn.execute("""insert into ops.archive_runs (local_day, rows, wh_sum, estimated_rows, file, sha256, verified_at)
                    values (%s, %s, %s, %s, %s, %s, %s)
                    on conflict (local_day) do update set rows = excluded.rows, wh_sum = excluded.wh_sum,
                        estimated_rows = excluded.estimated_rows, file = excluded.file, sha256 = excluded.sha256,
                        verified_at = excluded.verified_at""",
                 (day, pg[0], pg[1], pg[2], str(path), digest, datetime.now(UTC)))
    conn.commit()
    # DETACH ... CONCURRENTLY can't run inside a transaction block.
    with connect(s.owner_url, autocommit=True) as ac:
        ac.execute(sql.SQL("alter table core.readings detach partition core.{} concurrently")
                   .format(sql.Identifier(name)))
        ac.execute(sql.SQL("drop table core.{}").format(sql.Identifier(name)))
        ac.execute("update ops.archive_runs set dropped_at = now() where local_day = %s", (day,))
    return {"day": day.isoformat(), "rows": pg[0], "wh": pg[1], "estimated": pg[2]}


def run(conn: psycopg.Connection, s: Settings, writer=write_day) -> dict:
    with job(conn, "archive") as detail:
        done = []
        for day, name in sorted(partitions.existing(conn).items()):
            if day >= s.first_hot_day:
                continue
            done.append(archive_day(conn, s, day, name, writer))
        detail["days"] = done
    return detail


def lake_intervals(lake_dir: str, meter_id: str, day: date) -> list[tuple]:
    path = lake_file(lake_dir, day)
    if not path.exists():
        return []
    return duckdb.execute(
        f"select read_at, wh, quality, method from read_parquet('{path.as_posix()}') where meter_id = ? order by read_at",
        [meter_id]).fetchall()


def lake_sql(lake_dir: str, query: str) -> tuple[list[str], list[tuple]]:
    """Run SQL over the lake; the view `readings` covers every archived day."""
    con = duckdb.connect()
    glob = (Path(lake_dir) / "readings" / "*" / "*.parquet").as_posix()
    con.execute(f"create view readings as select * from read_parquet('{glob}', hive_partitioning = true)")
    cur = con.execute(query)
    return [d[0] for d in cur.description], cur.fetchall()
