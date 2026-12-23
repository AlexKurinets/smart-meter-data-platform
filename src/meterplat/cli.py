"""meterctl: every operator action, also used by the Compose stack, the CronJobs and the smoke test."""
from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import sys
import time
from datetime import date, timedelta

from .config import Settings
from .db import connect, job


def _print(obj) -> None:
    print(json.dumps(obj, indent=2, default=str))


def cmd_db_init(s: Settings, a) -> None:
    from . import db

    admin = a.admin_url or os.environ.get("METER_ADMIN_URL")
    if not admin:
        sys.exit("set METER_ADMIN_URL or pass --admin-url")
    db.init(s, admin)
    print("schema ready")


def cmd_topic_create(s: Settings, a) -> None:
    from .sim.produce import create_topic

    for attempt in range(30):
        try:
            made = create_topic(s)
            print("topic created" if made else "topic exists")
            return
        except Exception as exc:  # broker still starting
            if attempt == 29:
                raise
            print(f"waiting for kafka: {exc}")
            time.sleep(2)


def cmd_sim_world(s: Settings, a) -> None:
    from . import partitions
    from .sim import world

    w = world.build(s)
    with connect(s.owner_url) as conn:
        world.write_reference(conn, w)
        partitions.ensure(conn, s, first=s.start)
    _print(world.summary(w))


def cmd_sim_produce(s: Settings, a) -> None:
    from .sim.produce import produce

    t0 = time.monotonic()
    n = produce(s, a.phase)
    print(f"produced {n} messages ({a.phase}) in {time.monotonic() - t0:.1f}s")


def cmd_sim_history(s: Settings, a) -> None:
    from .sim import crews

    with connect(s.owner_url) as conn:
        _print(crews.history(conn, s))


def cmd_sim_crews(s: Settings, a) -> None:
    from .sim import crews

    with connect(s.owner_url) as conn:
        print(f"completed {crews.complete(conn, date.fromisoformat(a.week))} work orders")


def cmd_ingest_consume(s: Settings, a) -> None:
    from .ingest.consumer import run

    run(s, idle_exit_s=a.idle_exit)


def cmd_ingest_wait(s: Settings, a) -> None:
    from .ingest.consumer import group_lag

    deadline = time.monotonic() + a.timeout
    while True:
        try:
            lag, total = group_lag(s)
        except Exception as exc:
            lag, total = -1, 0
            print(f"lag unavailable: {exc}")
        if total > 0 and lag == 0:
            print(f"caught up: {total} messages")
            return
        if time.monotonic() > deadline:
            sys.exit(f"timed out with lag {lag}")
        print(f"lag {lag} of {total}")
        time.sleep(3)


def cmd_ingest_checksum(s: Settings, a) -> None:
    with connect(s.reader_url) as conn:
        row = conn.execute("""select count(*), coalesce(sum(wh), 0), count(*) filter (where quality = 'A'),
                                     count(*) filter (where quality = 'E') from core.readings""").fetchone()
        dl = conn.execute("select count(*) from ops.dead_letters").fetchone()[0]
    _print({"readings": row[0], "wh": row[1], "actual": row[2], "estimated": row[3], "dead_letters": dl})


def cmd_partitions(s: Settings, a) -> None:
    from . import partitions

    with connect(s.owner_url) as conn:
        if a.action == "maintain":
            _print(partitions.maintain(conn, s))
        else:
            have = partitions.existing(conn)
            _print({"count": len(have), "first": min(have) if have else None, "last": max(have) if have else None,
                    "runway_days": partitions.runway_days(conn, s)})


def cmd_daily(s: Settings, a) -> None:
    from .billing import run_daily

    with connect(s.owner_url) as conn:
        _print(run_daily(conn, s))


def cmd_archive(s: Settings, a) -> None:
    from . import archive

    with connect(s.owner_url) as conn:
        out = archive.run(conn, s)
    _print({"archived": len([d for d in out["days"] if "rows" in d]), "days": out["days"][:3] + (
        ["..."] if len(out["days"]) > 3 else [])})


def cmd_drill(s: Settings, a) -> None:
    from . import drill

    with connect(s.owner_url) as conn:
        _print(drill.run(conn, s))


def cmd_faults(s: Settings, a) -> None:
    from .faults import features, model
    from .sim import crews

    weeks = features.weeks(s)
    with connect(s.owner_url) as conn:
        if a.action == "features":
            for ws in weeks:
                features.compute_week(conn, s, ws)
            print(f"features for {len(weeks)} weeks")
        elif a.action == "train":
            through = date.fromisoformat(a.week) if a.week else weeks[-2]
            with job(conn, "faults") as d:
                d["model_version"] = model.train(conn, s, through)
            _print(d)
        elif a.action == "dispatch":
            ws = date.fromisoformat(a.week) if a.week else weeks[-1]
            features.compute_week(conn, s, ws)
            _print(model.dispatch(conn, s, ws, "model"))
        elif a.action == "evaluate":
            ws = date.fromisoformat(a.week) if a.week else weeks[-1]
            crews.complete(conn, ws)
            out = model.evaluate(conn, s, ws)
            conn.execute("update ops.models set metrics = metrics || %s where version = (select max(version) from ops.models)",
                         (json.dumps({"evaluation": out}),))
            conn.commit()
            _print(out)


def cmd_lake(s: Settings, a) -> None:
    from .archive import lake_sql

    cols, rows = lake_sql(s.lake_dir, a.query)
    print("\t".join(cols))
    for r in rows[:200]:
        print("\t".join(str(v) for v in r))


def cmd_bench(s: Settings, a) -> None:
    """Time the portal's 30-day usage query against hourly rollups and against raw intervals."""
    from .timeutil import day_bounds

    with connect(s.reader_url) as conn:
        ids = [r[0] for r in conn.execute("select meter_id from ref.meters")]
        rnd = random.Random(1)
        t0, _ = day_bounds(s.as_of - timedelta(days=29), s.tz)
        _, t1 = day_bounds(s.as_of, s.tz)
        q = {
            "hourly_rollup": "select hour_start, wh from core.usage_hourly where meter_id = %s and hour_start >= %s and hour_start < %s",
            "raw_intervals": """select date_trunc('hour', read_at), sum(wh) from core.readings
                                where meter_id = %s and read_at >= %s and read_at < %s and quality in ('A', 'E') group by 1""",
        }
        out = {}
        for name, sql in q.items():
            times = []
            for _ in range(a.n):
                m = rnd.choice(ids)
                st = time.perf_counter()
                conn.execute(sql, (m, t0, t1)).fetchall()
                times.append((time.perf_counter() - st) * 1000)
            times.sort()
            out[name] = {"p50_ms": round(statistics.median(times), 2), "p95_ms": round(times[int(0.95 * (len(times) - 1))], 2)}
    _print(out)


def cmd_schedule(s: Settings, a) -> None:
    """A small stand-in for the CronJobs: partitions and the daily job on an interval."""
    from . import partitions
    from .billing import run_daily

    while True:
        try:
            with connect(s.owner_url) as conn:
                partitions.maintain(conn, s)
                run_daily(conn, s)
        except Exception as exc:
            print(f"scheduled run failed: {exc!r}", flush=True)
        time.sleep(a.interval)


def cmd_seed(s: Settings, a) -> None:
    """The whole synthetic run, in the order production would see it."""
    steps = [
        ("world", lambda: cmd_sim_world(s, a)),
        ("produce main", lambda: cmd_sim_produce(s, argparse.Namespace(phase="main"))),
        ("wait for ingest", lambda: cmd_ingest_wait(s, argparse.Namespace(timeout=a.timeout))),
        ("daily", lambda: cmd_daily(s, a)),
        ("produce late", lambda: cmd_sim_produce(s, argparse.Namespace(phase="late"))),
        ("wait for ingest", lambda: cmd_ingest_wait(s, argparse.Namespace(timeout=a.timeout))),
        ("daily (late reads)", lambda: cmd_daily(s, a)),
        ("rule-list history", lambda: cmd_sim_history(s, a)),
        ("train", lambda: cmd_faults(s, argparse.Namespace(action="train", week=None))),
        ("dispatch", lambda: cmd_faults(s, argparse.Namespace(action="dispatch", week=None))),
        ("evaluate", lambda: cmd_faults(s, argparse.Namespace(action="evaluate", week=None))),
        ("archive", lambda: cmd_archive(s, a)),
        ("drill", lambda: cmd_drill(s, a)),
    ]
    for name, fn in steps:
        t0 = time.monotonic()
        print(f"== {name}", flush=True)
        fn()
        print(f"== {name} done in {time.monotonic() - t0:.1f}s", flush=True)


def main(argv=None) -> None:
    p = argparse.ArgumentParser(prog="meterctl")
    sub = p.add_subparsers(dest="cmd", required=True)

    db = sub.add_parser("db").add_subparsers(dest="action", required=True)
    x = db.add_parser("init")
    x.add_argument("--admin-url")
    x.set_defaults(fn=cmd_db_init)

    t = sub.add_parser("topic").add_subparsers(dest="action", required=True)
    t.add_parser("create").set_defaults(fn=cmd_topic_create)

    sim = sub.add_parser("sim").add_subparsers(dest="action", required=True)
    sim.add_parser("world").set_defaults(fn=cmd_sim_world)
    x = sim.add_parser("produce")
    x.add_argument("--phase", choices=["main", "late"], default="main")
    x.set_defaults(fn=cmd_sim_produce)
    sim.add_parser("history").set_defaults(fn=cmd_sim_history)
    x = sim.add_parser("crews")
    x.add_argument("--week", required=True)
    x.set_defaults(fn=cmd_sim_crews)

    ing = sub.add_parser("ingest").add_subparsers(dest="action", required=True)
    x = ing.add_parser("consume")
    x.add_argument("--idle-exit", type=float, default=None)
    x.set_defaults(fn=cmd_ingest_consume)
    x = ing.add_parser("wait")
    x.add_argument("--timeout", type=float, default=900)
    x.set_defaults(fn=cmd_ingest_wait)
    ing.add_parser("checksum").set_defaults(fn=cmd_ingest_checksum)

    x = sub.add_parser("partitions")
    x.add_argument("action", choices=["maintain", "list"])
    x.set_defaults(fn=cmd_partitions)

    sub.add_parser("daily").set_defaults(fn=cmd_daily)
    sub.add_parser("archive").set_defaults(fn=cmd_archive)
    sub.add_parser("drill").set_defaults(fn=cmd_drill)

    x = sub.add_parser("faults")
    x.add_argument("action", choices=["features", "train", "dispatch", "evaluate"])
    x.add_argument("--week")
    x.set_defaults(fn=cmd_faults)

    x = sub.add_parser("lake")
    x.add_argument("query")
    x.set_defaults(fn=cmd_lake)

    x = sub.add_parser("bench")
    x.add_argument("--n", type=int, default=200)
    x.set_defaults(fn=cmd_bench)

    x = sub.add_parser("schedule")
    x.add_argument("--interval", type=float, default=300)
    x.set_defaults(fn=cmd_schedule)

    x = sub.add_parser("seed")
    x.add_argument("--timeout", type=float, default=1200)
    x.set_defaults(fn=cmd_seed)

    a = p.parse_args(argv)
    a.fn(Settings.from_env(), a)


if __name__ == "__main__":
    main()
