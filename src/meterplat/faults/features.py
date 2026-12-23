"""One feature row per meter and week, computed from readings only.

Ratios compare the week with the meter's own previous three weeks, and level_vs_feeder divides
that change by the median change on the same feeder, so a feeder-wide weather swing doesn't
look like one household cutting its use. Comparisons with a meter's own history can't see a
bypass that was already in place before that history starts, so evening_ratio_vs_peers compares
the meter's load shape (evening over overnight) with meters of the same rate class on the same
feeder. This module never reads the sim schema.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta

import numpy as np
import psycopg

from ..config import Settings
from ..timeutil import day_bounds, expected_intervals

FEATURES = ["zero_share", "longest_zero_run", "negative_reads", "suspect_estimated_share",
            "evening_ratio_vs_own", "overnight_vs_own", "level_vs_own", "level_vs_feeder",
            "evening_ratio_vs_peers"]
NEAR_ZERO_DAY_WH = 3000


def weeks(s: Settings) -> list[date]:
    first = s.start - timedelta(days=s.start.weekday())
    out, w = [], first
    while w <= s.as_of:
        out.append(w)
        w += timedelta(weeks=1)
    return out


def compute_week(conn: psycopg.Connection, s: Settings, ws: date) -> int:
    tz = s.tz_name
    w0, _ = day_bounds(ws, s.tz)
    w1, _ = day_bounds(ws + timedelta(days=7), s.tz)
    p0, _ = day_bounds(ws - timedelta(weeks=3), s.tz)
    meters = conn.execute("select meter_id, feeder_id, rate_class from ref.meters order by meter_id").fetchall()
    exp_week = sum(expected_intervals(ws + timedelta(days=i), s.tz) for i in range(7))

    agg = defaultdict(lambda: defaultdict(float))
    rows = conn.execute("""
        select meter_id, read_at >= %(w0)s as cur,
               sum(wh) filter (where quality in ('A', 'E')) as wh_sum,
               count(*) filter (where quality in ('A', 'E')) as n_ae,
               count(*) filter (where quality = 'A') as n_act,
               count(*) filter (where quality = 'A' and wh = 0) as zeros,
               count(*) filter (where quality in ('S', 'E')) as n_se,
               sum(wh) filter (where quality in ('A', 'E')
                   and extract(hour from read_at at time zone %(tz)s) between 17 and 20) as ev_sum,
               count(*) filter (where quality in ('A', 'E')
                   and extract(hour from read_at at time zone %(tz)s) between 17 and 20) as ev_n,
               sum(wh) filter (where quality in ('A', 'E')
                   and extract(hour from read_at at time zone %(tz)s) between 1 and 4) as on_sum,
               count(*) filter (where quality in ('A', 'E')
                   and extract(hour from read_at at time zone %(tz)s) between 1 and 4) as on_n
        from core.readings
        where read_at >= %(p0)s and read_at < %(w1)s
        group by 1, 2
    """, {"w0": w0, "w1": w1, "p0": p0, "tz": tz}).fetchall()
    for m, cur, wh_sum, n_ae, n_act, zeros, n_se, ev_sum, ev_n, on_sum, on_n in rows:
        key = "c" if cur else "p"
        a = agg[m]
        a[key + "wh"] += wh_sum or 0
        a[key + "n"] += n_ae
        a[key + "act"] += n_act
        a[key + "zero"] += zeros
        a[key + "se"] += n_se
        a[key + "ev"] += ev_sum or 0
        a[key + "evn"] += ev_n
        a[key + "on"] += on_sum or 0
        a[key + "onn"] += on_n

    daily = conn.execute("""
        select meter_id, (read_at at time zone %(tz)s)::date as d,
               sum(wh) filter (where quality in ('A', 'E')) as total,
               bool_or(quality = 'A' and wh < 0) as neg
        from core.readings where read_at >= %(w0)s and read_at < %(w1)s group by 1, 2
    """, {"w0": w0, "w1": w1, "tz": tz}).fetchall()
    edits = conn.execute("""
        select meter_id, (read_at at time zone %(tz)s)::date, count(*) from core.read_edits
        where reason = 'negative' and read_at >= %(w0)s and read_at < %(w1)s group by 1, 2
    """, {"w0": w0, "w1": w1, "tz": tz}).fetchall()
    neg_reads: dict[str, int] = defaultdict(int)
    neg_days: dict[str, set] = defaultdict(set)
    for m, d, c in edits:
        neg_reads[m] += c
        neg_days[m].add(d)
    near_zero: dict[str, int] = defaultdict(int)
    for m, d, total, neg in daily:
        if total is not None and total < NEAR_ZERO_DAY_WH:
            near_zero[m] += 1
        if neg:
            neg_days[m].add(d)

    longest: dict[str, int] = {}
    cur_m, run, prev = None, 0, None
    for m, ts in conn.execute("""
            select meter_id, read_at from core.readings
            where quality = 'A' and wh = 0 and read_at >= %s and read_at < %s order by meter_id, read_at""",
            (w0, w1)):
        if m != cur_m:
            cur_m, run, prev = m, 0, None
        run = run + 1 if prev is not None and ts - prev == timedelta(minutes=15) else 1
        prev = ts
        longest[m] = max(longest.get(m, 0), run)

    def ratio(x, y):
        return x / y if y and y > 0 and x is not None else np.nan

    out = {}
    for m, feeder, rclass in meters:
        a = agg.get(m, {})
        cmean = ratio(a.get("cwh", 0), a.get("cn", 0))
        pmean = ratio(a.get("pwh", 0), a.get("pn", 0))
        cev, con = ratio(a.get("cev", 0), a.get("cevn", 0)), ratio(a.get("con", 0), a.get("conn", 0))
        pev, pon = ratio(a.get("pev", 0), a.get("pevn", 0)), ratio(a.get("pon", 0), a.get("ponn", 0))
        out[m] = {
            "feeder": feeder,
            "peers": (feeder, rclass),
            "evening_ratio": ratio(cev, con),
            "zero_share": ratio(a.get("czero", 0), a.get("cact", 0)),
            "longest_zero_run": longest.get(m, 0),
            "negative_reads": neg_reads.get(m, 0),
            # share of the week's intervals without a valid actual read: suspect, estimated or missing
            "suspect_estimated_share": max(0.0, 1 - a.get("cact", 0) / exp_week),
            "evening_ratio_vs_own": ratio(ratio(cev, con), ratio(pev, pon)),
            "overnight_vs_own": ratio(con, pon),
            "level_vs_own": ratio(cmean, pmean),
            "rule_score": float(near_zero.get(m, 0) + len(neg_days.get(m, ()))),
        }
    by_feeder: dict[str, list[float]] = defaultdict(list)
    for f in out.values():
        if np.isfinite(f["level_vs_own"]):
            by_feeder[f["feeder"]].append(f["level_vs_own"])
    med = {k: float(np.median(v)) for k, v in by_feeder.items() if v}
    by_peers: dict[tuple, list[float]] = defaultdict(list)
    for f in out.values():
        if np.isfinite(f["evening_ratio"]):
            by_peers[f["peers"]].append(f["evening_ratio"])
    peer_med = {k: float(np.median(v)) for k, v in by_peers.items() if len(v) >= 5}
    for f in out.values():
        f["level_vs_feeder"] = ratio(f["level_vs_own"], med.get(f["feeder"]))
        f["evening_ratio_vs_peers"] = ratio(f["evening_ratio"], peer_med.get(f["peers"]))

    def clean(v):
        return None if v is None or (isinstance(v, float) and not np.isfinite(v)) else float(v)

    with conn.cursor() as cur:
        cur.executemany(f"""
            insert into core.meter_weeks (meter_id, week_start, {", ".join(FEATURES)}, rule_score)
            values (%s, %s, {", ".join(["%s"] * len(FEATURES))}, %s)
            on conflict (meter_id, week_start) do update set
            {", ".join(f"{c} = excluded.{c}" for c in FEATURES)}, rule_score = excluded.rule_score
        """, [(m, ws, *[clean(f[c]) for c in FEATURES], f["rule_score"]) for m, f in out.items()])
    conn.commit()
    return len(out)


def matrix(conn: psycopg.Connection, ws: date) -> tuple[list[str], np.ndarray, np.ndarray]:
    rows = conn.execute(f"""
        select meter_id, {", ".join(FEATURES)}, rule_score from core.meter_weeks
        where week_start = %s order by meter_id
    """, (ws,)).fetchall()
    ids = [r[0] for r in rows]
    X = np.array([[np.nan if v is None else v for v in r[1:1 + len(FEATURES)]] for r in rows], dtype=float)
    rule = np.array([r[-1] for r in rows], dtype=float)
    return ids, X.reshape(len(ids), len(FEATURES)), rule
