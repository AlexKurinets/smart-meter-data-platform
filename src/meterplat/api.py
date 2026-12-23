"""Read-only API: portal usage, interval reads (hot or archived), billing, crew dispatch, ops status.

It connects as meter_reader. Usage charts read hourly rollups, never raw intervals. Interval
reads for a day that has been archived come from the Parquet lake instead of Postgres.
"""
from __future__ import annotations

from datetime import date, timedelta

from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.exposition import CONTENT_TYPE_LATEST

from . import archive, partitions
from .config import Settings
from .db import connect
from .metrics import TableCollector
from .timeutil import day_bounds

settings = Settings.from_env()
app = FastAPI(title="smart-meter-data-platform", version="1.0.0")
registry = CollectorRegistry()
registry.register(TableCollector(settings))


def _conn():
    return connect(settings.reader_url)


@app.get("/health")
def health():
    with _conn() as conn:
        conn.execute("select 1")
    return {"ok": True, "as_of": settings.as_of.isoformat()}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)


@app.get("/meters/{meter_id}/usage")
def usage(meter_id: str, start: date, end: date, grain: str = Query("day", pattern="^(hour|day)$")):
    if end < start or (end - start).days > 400:
        raise HTTPException(400, "bad range")
    t0, _ = day_bounds(start, settings.tz)
    _, t1 = day_bounds(end, settings.tz)
    with _conn() as conn:
        if not conn.execute("select 1 from ref.meters where meter_id = %s", (meter_id,)).fetchone():
            raise HTTPException(404, "unknown meter")
        if grain == "hour":
            rows = conn.execute("""select hour_start, wh, estimated_intervals from core.usage_hourly
                                   where meter_id = %s and hour_start >= %s and hour_start < %s order by 1""",
                                (meter_id, t0, t1)).fetchall()
            return {"meter_id": meter_id, "grain": "hour",
                    "rows": [{"hour_start": r[0].isoformat(), "kwh": r[1] / 1000, "estimated_intervals": r[2]}
                             for r in rows]}
        rows = conn.execute("""select (hour_start at time zone %s)::date, sum(wh), sum(estimated_intervals)
                               from core.usage_hourly where meter_id = %s and hour_start >= %s and hour_start < %s
                               group by 1 order by 1""", (settings.tz_name, meter_id, t0, t1)).fetchall()
    return {"meter_id": meter_id, "grain": "day",
            "rows": [{"day": r[0].isoformat(), "kwh": r[1] / 1000, "estimated_intervals": int(r[2])} for r in rows]}


@app.get("/meters/{meter_id}/intervals")
def intervals(meter_id: str, day: date):
    t0, t1 = day_bounds(day, settings.tz)
    with _conn() as conn:
        if not conn.execute("select 1 from ref.meters where meter_id = %s", (meter_id,)).fetchone():
            raise HTTPException(404, "unknown meter")
        hot = day in partitions.existing(conn)
        if hot:
            rows = conn.execute("""select read_at, wh, quality, method from core.readings
                                   where meter_id = %s and read_at >= %s and read_at < %s order by 1""",
                                (meter_id, t0, t1)).fetchall()
    if not hot:
        rows = archive.lake_intervals(settings.lake_dir, meter_id, day)
        if not rows:
            raise HTTPException(404, "day not in Postgres or the lake")
    return {"meter_id": meter_id, "day": day.isoformat(), "source": "postgres" if hot else "lake",
            "rows": [{"read_at": r[0].isoformat(), "wh": r[1], "quality": r[2], "method": r[3]} for r in rows]}


@app.get("/billing/{day}")
def billing(day: date, limit: int = Query(20, le=500)):
    with _conn() as conn:
        tot = conn.execute("""select count(*), count(*) filter (where billable), sum(total_wh),
                                     sum(intervals_estimated), max(intervals_expected)
                              from core.billing_days where local_day = %s""", (day,)).fetchone()
        if not tot[0]:
            raise HTTPException(404, "no determinants for that day")
        held = conn.execute("""select meter_id, intervals_actual, intervals_estimated, intervals_missing
                               from core.billing_days where local_day = %s and not billable
                               order by intervals_missing desc, meter_id limit %s""", (day, limit)).fetchall()
    return {"day": day.isoformat(), "meter_days": tot[0], "billable": tot[1],
            "completeness": round(tot[1] / tot[0], 4), "total_kwh": round((tot[2] or 0) / 1000, 1),
            "estimated_intervals": int(tot[3] or 0), "intervals_expected": tot[4],
            "held_for_review": [{"meter_id": r[0], "actual": r[1], "estimated": r[2], "missing": r[3]} for r in held]}


@app.get("/faults/dispatch")
def dispatch(week: date | None = None):
    with _conn() as conn:
        if week is None:
            week = conn.execute("select max(week_start) from ops.work_orders").fetchone()[0]
            if week is None:
                raise HTTPException(404, "no work orders yet")
        rows = conn.execute("""select meter_id, source, rank, score, reasons, outcome from ops.work_orders
                               where week_start = %s order by source <> 'random' desc, rank nulls last, meter_id""",
                            (week,)).fetchall()
        model = conn.execute("select version, trained_at, n_labels, n_positive from ops.models order by version desc limit 1").fetchone()
    return {"week": week.isoformat(),
            "model": None if model is None else {"version": model[0], "trained_at": model[1].isoformat(),
                                                 "labels": model[2], "positive": model[3]},
            "work_orders": [{"meter_id": r[0], "source": r[1], "rank": r[2],
                             "score": None if r[3] is None else round(r[3], 3), "reasons": r[4], "outcome": r[5]}
                            for r in rows]}


@app.get("/ops/status")
def ops_status():
    s = settings
    with _conn() as conn:
        jobs = conn.execute("""select distinct on (job) job, finished_at, ok, detail from ops.job_runs
                               where finished_at is not null order by job, finished_at desc""").fetchall()
        drill = conn.execute("""select finished_at, ok, restore_seconds, tables_checked, mismatches, detail
                                from ops.drill_runs order by finished_at desc limit 1""").fetchone()
        dl = conn.execute("select reason, count(*) from ops.dead_letters group by 1 order by 2 desc").fetchall()
        arch = conn.execute("""select count(*), min(local_day), max(local_day), sum(rows) from ops.archive_runs
                               where dropped_at is not null""").fetchone()
        have = partitions.existing(conn)
        pending = conn.execute("""select count(*) from ops.day_status where local_day <= %s
                                  and (processed_at is null or touched_at > processed_at)""", (s.as_of,)).fetchone()[0]
    return {
        "as_of": s.as_of.isoformat(),
        "partitions": {"hot": len(have), "first": min(have).isoformat() if have else None,
                       "last": max(have).isoformat() if have else None,
                       "runway_days": (max(have) - s.as_of).days if have else 0},
        "days_pending": pending,
        "jobs": {j: {"finished_at": f.isoformat(), "ok": ok, "detail": d} for j, f, ok, d in jobs},
        "last_drill": None if drill is None else {
            "finished_at": drill[0].isoformat(), "ok": drill[1], "restore_seconds": drill[2],
            "tables_checked": drill[3], "mismatches": drill[4], "rows": drill[5].get("rows")},
        "archive": {"days": arch[0], "first": arch[1].isoformat() if arch[1] else None,
                    "last": arch[2].isoformat() if arch[2] else None, "rows": int(arch[3] or 0)},
        "dead_letters": {r: n for r, n in dl},
        "hot_window_starts": (s.as_of - timedelta(days=s.hot_days - 1)).isoformat(),
    }
