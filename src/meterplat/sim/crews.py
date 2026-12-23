"""Simulated field crews and the old rule list's work-order history.

Crews report what the simulator knows to be true at the end of the inspected week. History
replays the years before the model: each week the old rule list's top meters, plus the random
inspections, are sent out and completed.
"""
from __future__ import annotations

from datetime import date, timedelta

import psycopg

from ..config import Settings
from ..faults import features, model


def complete(conn: psycopg.Connection, ws: date) -> int:
    truth = {m: (k, d) for m, k, d in conn.execute("select meter_id, kind, starts_on from sim.meter_faults")}
    end = ws + timedelta(days=6)
    rows = conn.execute("select meter_id from ops.work_orders where week_start = %s and outcome is null",
                        (ws,)).fetchall()
    updates = []
    for (m,) in rows:
        f = truth.get(m)
        if f and f[1] <= end:
            outcome = "tamper" if f[0] == "bypass" else "fault"
        else:
            outcome = "no_issue"
        updates.append((outcome, ws + timedelta(days=9), m, ws))
    with conn.cursor() as cur:
        cur.executemany("update ops.work_orders set outcome = %s, completed_on = %s where meter_id = %s and week_start = %s",
                        updates)
    conn.commit()
    return len(updates)


def history(conn: psycopg.Connection, s: Settings) -> list[dict]:
    """Rule-list dispatch and crew outcomes for every week except the last."""
    out = []
    for ws in features.weeks(s)[:-1]:
        features.compute_week(conn, s, ws)
        d = model.dispatch(conn, s, ws, "rule")
        d["completed"] = complete(conn, ws)
        out.append(d)
    return out
