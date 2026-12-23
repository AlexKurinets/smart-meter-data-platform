"""Validation, estimation and editing (VEE) for one local day.

Validation marks an actual read suspect (S) when it is negative on a meter without solar, or
above the service's physical maximum (for example a 65,535 Wh register glitch). The original
value goes to core.read_edits.

Estimation fills every slot in the day that has no valid actual read:
  - a run of up to 4 slots (one hour) with valid actual reads on both sides: straight line;
  - a longer run: the meter's own median for that hour of the week over the previous 4 weeks
    (holidays use Sunday), or its rate class's shape for the day when its history is thin;
  - nothing when the meter has had no valid actual read for more than 7 days; those meter-days
    stay incomplete for the billing team.

Estimates are written with quality E and never overwrite an actual read. Rerunning a day gives
the same result, so a day can be reprocessed whenever late reads touch it.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

import numpy as np
import psycopg

from .config import Settings
from .timeutil import INTERVAL, SLOTS_PER_WEEK, day_bounds, slot_of, week_start

NONE, ACT, SUS, EST = 0, 1, 2, 3
MARGIN = 4


def holidays(conn: psycopg.Connection) -> frozenset[date]:
    return frozenset(r[0] for r in conn.execute("select day from ref.holidays"))


def meters(conn: psycopg.Connection) -> list[tuple[str, bool, int, str]]:
    return conn.execute(
        "select meter_id, has_solar, max_wh_per_interval, rate_class from ref.meters order by meter_id").fetchall()


def ensure_profiles(conn: psycopg.Connection, s: Settings, ws: date, hol: frozenset[date]) -> dict[str, np.ndarray]:
    """Hour-of-week median profiles for week `ws`, from the 4 weeks before it (cached in a table)."""
    have = conn.execute("select meter_id, profile from core.meter_profiles where week_start = %s", (ws,)).fetchall()
    if have:
        return {m: np.array([np.nan if v is None else v for v in p], dtype=float) for m, p in have}
    p0, _ = day_bounds(ws - timedelta(weeks=s.profile_weeks), s.tz)
    p1, _ = day_bounds(ws, s.tz)
    rows = conn.execute("""
        with src as (
            select meter_id, read_at at time zone %(tz)s as lt, wh
            from core.readings
            where quality = 'A' and read_at >= %(p0)s and read_at < %(p1)s
        )
        select meter_id,
               (case when lt::date = any(%(hol)s) then 6 else extract(isodow from lt)::int - 1 end) * 96
                 + extract(hour from lt)::int * 4 + extract(minute from lt)::int / 15 as slot,
               percentile_cont(0.5) within group (order by wh) as med,
               count(*) as n
        from src group by 1, 2
    """, {"tz": s.tz_name, "p0": p0, "p1": p1, "hol": list(hol)}).fetchall()
    prof: dict[str, np.ndarray] = {}
    for m, slot, med, n in rows:
        arr = prof.setdefault(m, np.full(SLOTS_PER_WEEK, np.nan))
        if n >= 2:
            arr[int(slot)] = med
    # Cache only once the four weeks behind the profile are settled; while readings for them are
    # still arriving, use the profile for this run and compute it again next time.
    unsettled = conn.execute("""select 1 from ops.day_status where local_day >= %s and local_day < %s
                                and (processed_at is null or touched_at > processed_at) limit 1""",
                             (ws - timedelta(weeks=s.profile_weeks), ws)).fetchone()
    if unsettled:
        return prof
    with conn.cursor() as cur:
        cur.executemany(
            "insert into core.meter_profiles values (%s, %s, %s) on conflict do nothing",
            [(m, ws, [None if np.isnan(v) else float(v) for v in arr]) for m, arr in prof.items()])
    return prof


def run_day(conn: psycopg.Connection, s: Settings, day: date) -> dict:
    tz = s.tz
    hol = holidays(conn)
    ms = meters(conn)
    idx = {m[0]: i for i, m in enumerate(ms)}
    solar = np.array([m[1] for m in ms])
    max_wh = np.array([m[2] for m in ms], dtype=float)
    rclass = np.array([m[3] for m in ms])
    start, end = day_bounds(day, tz)
    n_slots = int((end - start) / INTERVAL)
    g0 = start - MARGIN * INTERVAL
    G = n_slots + 2 * MARGIN
    times = [g0 + k * INTERVAL for k in range(G)]

    vals = np.full((len(ms), G), np.nan)
    qual = np.zeros((len(ms), G), dtype=np.int8)
    ver = np.zeros((len(ms), G), dtype=np.int16)
    code = {"A": ACT, "S": SUS, "E": EST}
    for m, ts, wh, q, v in conn.execute(
            "select meter_id, read_at, wh, quality, version from core.readings where read_at >= %s and read_at < %s",
            (g0, end + MARGIN * INTERVAL)):
        i = idx.get(m)
        if i is None:
            continue
        k = int((ts - g0) / INTERVAL)
        vals[i, k], qual[i, k], ver[i, k] = wh, code[q], v

    # 1. Validation.
    invalid = (qual == ACT) & (((vals < 0) & ~solar[:, None]) | (vals > max_wh[:, None]))
    in_day = np.zeros(G, bool)
    in_day[MARGIN:MARGIN + n_slots] = True
    to_flag = np.argwhere(invalid & in_day[None, :])
    if len(to_flag):
        rows = [(ms[i][0], times[k], int(vals[i, k]), int(ver[i, k]),
                 "negative" if vals[i, k] < 0 else "over_max") for i, k in to_flag]
        with conn.cursor() as cur:
            cur.executemany("""
                insert into core.read_edits (meter_id, read_at, original_wh, original_version, reason)
                values (%s, %s, %s, %s, %s)
                on conflict (meter_id, read_at) do update set original_wh = excluded.original_wh,
                    original_version = excluded.original_version, reason = excluded.reason, logged_at = now()
            """, rows)
            cur.executemany(
                "update core.readings set quality = 'S' where meter_id = %s and read_at = %s and quality = 'A'",
                [(r[0], r[1]) for r in rows])
    valid = (qual == ACT) & ~invalid

    # The 7-day rule needs each meter's last valid actual read before the day.
    last_before = {m: ts for m, ts in conn.execute("""
        select meter_id, max(read_at) from core.readings
        where quality = 'A' and read_at >= %s and read_at < %s group by meter_id
    """, (start - timedelta(days=s.estimate_max_days + 1), g0))}

    # Rate-class shape for the day (fallback when a meter's own profile is thin).
    day_cols = slice(MARGIN, MARGIN + n_slots)
    vday = np.where(valid[:, day_cols], vals[:, day_cols], np.nan)
    class_shape: dict[str, np.ndarray] = {}
    class_level: dict[str, float] = {}
    for rc in set(rclass):
        sel = vday[rclass == rc]
        if np.isfinite(sel).any():
            with np.errstate(all="ignore"):
                class_shape[rc] = np.nanmedian(sel, axis=0)
                class_level[rc] = float(np.nanmedian(sel))
    profiles = ensure_profiles(conn, s, week_start(day), hol)
    slots = [slot_of(t, tz, hol) for t in times]

    est: list[tuple[str, datetime, int, str]] = []
    counts = {"linear": 0, "profile": 0, "class_shape": 0, "not_estimated": 0, "suspect": len(to_flag)}
    for i in range(len(ms)):
        need = in_day & ~valid[i]
        if not need.any():
            continue
        m = ms[i][0]
        k = MARGIN
        while k < MARGIN + n_slots:
            if valid[i, k]:
                k += 1
                continue
            a = k
            while a - 1 >= 0 and not valid[i, a - 1]:
                a -= 1
            b = k
            while b + 1 < G and not valid[i, b + 1]:
                b += 1
            run_len = b - a + 1
            left_ok, right_ok = a - 1 >= 0, b + 1 < G
            day_ks = [j for j in range(max(a, MARGIN), min(b, MARGIN + n_slots - 1) + 1)]
            if run_len <= s.interp_max_intervals and left_ok and right_ok:
                y0, y1 = vals[i, a - 1], vals[i, b + 1]
                for j in day_ks:
                    frac = (j - (a - 1)) / (run_len + 1)
                    est.append((m, times[j], int(round(y0 + (y1 - y0) * frac)), "linear"))
                    counts["linear"] += 1
            else:
                prof = profiles.get(m)
                level = 1.0
                own = vday[i]
                if np.isfinite(own).sum() >= 24 and class_level.get(rclass[i]):
                    level = float(np.nanmedian(own)) / class_level[rclass[i]] if class_level[rclass[i]] else 1.0
                for j in day_ks:
                    prior = [t for t in (last_before.get(m),) if t is not None]
                    lastv = np.flatnonzero(valid[i, :j])
                    if len(lastv):
                        prior.append(times[lastv[-1]])
                    if not prior or times[j] - max(prior) > timedelta(days=s.estimate_max_days):
                        counts["not_estimated"] += 1
                        continue
                    v = prof[slots[j]] if prof is not None else np.nan
                    method = "profile"
                    if not np.isfinite(v):
                        shape = class_shape.get(rclass[i])
                        v = shape[j - MARGIN] * level if shape is not None else np.nan
                        method = "class_shape"
                    if not np.isfinite(v):
                        counts["not_estimated"] += 1
                        continue
                    est.append((m, times[j], int(round(v)), method))
                    counts[method] += 1
            k = min(b, MARGIN + n_slots - 1) + 1

    if est:
        with conn.cursor() as cur:
            cur.execute("""create temp table if not exists stage_est
                           (meter_id text, read_at timestamptz, wh integer, method text) on commit drop""")
            with cur.copy("copy pg_temp.stage_est from stdin") as cp:
                for row in est:
                    cp.write_row(row)
            cur.execute("""
                insert into core.readings as r (meter_id, read_at, wh, quality, version, method, received_at)
                select meter_id, read_at, wh, 'E', 0, method, now() from pg_temp.stage_est
                on conflict (meter_id, read_at) do update
                    set wh = excluded.wh, quality = 'E', method = excluded.method
                    where r.quality <> 'A'
            """)
    return counts
