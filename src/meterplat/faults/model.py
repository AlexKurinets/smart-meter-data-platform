"""Weekly fault and tamper ranking: gradient-boosted trees trained on crews' work orders.

Each week the crews get the top `crew_capacity` meters plus `random_slots` drawn at random
from everyone else. Rule-list work orders only ever label meters the old rules picked, so a
model trained on them alone learns where crews were already sent; the random visits supply
labels the rules never produce and an honest estimate of what the ranking misses.

Dispatch skips meters with a confirmed fault (already scheduled for replacement) and meters
visited in the last `revisit_weeks` weeks.
"""
from __future__ import annotations

import io
import json
from datetime import date, timedelta

import joblib
import numpy as np
import psycopg
from sklearn.ensemble import HistGradientBoostingClassifier

from ..config import Settings
from .features import FEATURES, matrix

# Direction in which each feature looks suspicious, for the reasons shown to crews.
DIRECTION = {"zero_share": 1, "longest_zero_run": 1, "negative_reads": 1, "suspect_estimated_share": 1,
             "evening_ratio_vs_own": -1, "overnight_vs_own": -1, "level_vs_own": -1, "level_vs_feeder": -1,
             "evening_ratio_vs_peers": -1}
LABELS = {"zero_share": "share of exact-zero reads", "longest_zero_run": "longest exact-zero run (intervals)",
          "negative_reads": "negative reads without solar", "suspect_estimated_share": "share not actual",
          "evening_ratio_vs_own": "evening/overnight vs own last 3 weeks",
          "overnight_vs_own": "overnight level vs own last 3 weeks",
          "level_vs_own": "use vs own last 3 weeks", "level_vs_feeder": "use change vs feeder median",
          "evening_ratio_vs_peers": "evening/overnight vs same class on feeder"}


def new_model() -> HistGradientBoostingClassifier:
    return HistGradientBoostingClassifier(max_depth=3, learning_rate=0.08, max_iter=250, min_samples_leaf=4,
                                          l2_regularization=1.0, class_weight="balanced", random_state=0)


def excluded(conn: psycopg.Connection, ws: date, revisit_weeks: int) -> set[str]:
    rows = conn.execute("""
        select meter_id from ops.work_orders
        where week_start < %(ws)s and (outcome in ('fault', 'tamper') or week_start >= %(since)s)
    """, {"ws": ws, "since": ws - timedelta(weeks=revisit_weeks)})
    return {r[0] for r in rows}


def labelled(conn: psycopg.Connection, through: date, sources: tuple[str, ...]) -> tuple[np.ndarray, np.ndarray, list]:
    rows = conn.execute(f"""
        select w.source, w.outcome, {", ".join("f." + c for c in FEATURES)}
        from ops.work_orders w join core.meter_weeks f using (meter_id, week_start)
        where w.outcome is not null and w.week_start <= %s and w.source = any(%s)
    """, (through, list(sources))).fetchall()
    X = np.array([[np.nan if v is None else v for v in r[2:]] for r in rows], dtype=float).reshape(len(rows), len(FEATURES))
    y = np.array([r[1] in ("fault", "tamper") for r in rows], dtype=int)
    return X, y, [r[0] for r in rows]


def fit(conn: psycopg.Connection, through: date, sources=("rule", "model", "random")):
    X, y, src = labelled(conn, through, sources)
    if len(set(y)) < 2:
        raise RuntimeError(f"need both outcomes to train; have {len(y)} labels, {int(y.sum())} positive")
    model = new_model().fit(X, y)
    by_source = {s: {"labels": src.count(s), "positive": int(sum(yy for yy, ss in zip(y, src, strict=True) if ss == s))}
                 for s in sorted(set(src))}
    return model, {"n_labels": len(y), "n_positive": int(y.sum()), "by_source": by_source}


def train(conn: psycopg.Connection, s: Settings, through: date) -> int:
    model, info = fit(conn, through)
    buf = io.BytesIO()
    joblib.dump(model, buf)
    first = conn.execute("select min(week_start) from ops.work_orders where outcome is not null").fetchone()[0]
    version = conn.execute("""
        insert into ops.models (label_weeks, n_labels, n_positive, features, metrics, artifact)
        values (%s, %s, %s, %s, %s, %s) returning version
    """, (f"{first} to {through}", info["n_labels"], info["n_positive"], FEATURES,
          json.dumps({"by_source": info["by_source"]}), buf.getvalue())).fetchone()[0]
    conn.commit()
    return version


def latest(conn: psycopg.Connection):
    row = conn.execute("select version, artifact from ops.models order by version desc limit 1").fetchone()
    if row is None:
        raise RuntimeError("no model trained yet")
    return row[0], joblib.load(io.BytesIO(row[1]))


def reasons(X: np.ndarray, row: np.ndarray, k: int = 2) -> list[str]:
    med = np.nanmedian(X, axis=0)
    mad = np.nanmedian(np.abs(X - med), axis=0)
    mad = np.where(np.isfinite(mad) & (mad > 1e-9), mad, np.nanstd(X, axis=0) + 1e-9)
    z = np.array([DIRECTION[f] * (row[j] - med[j]) / mad[j] if np.isfinite(row[j]) else -np.inf
                  for j, f in enumerate(FEATURES)])
    top = np.argsort(-z)[:k]
    return [f"{LABELS[FEATURES[j]]}: {row[j]:.2f}" for j in top if np.isfinite(z[j]) and z[j] > 1]


def rank(conn: psycopg.Connection, ws: date, source: str, model=None) -> list[tuple[str, float, list[str]]]:
    ids, X, rule = matrix(conn, ws)
    if source == "rule":
        order = sorted(range(len(ids)), key=lambda i: (-rule[i], ids[i]))
        return [(ids[i], float(rule[i]), []) for i in order if rule[i] > 0]
    p = model.predict_proba(X)[:, 1]
    order = sorted(range(len(ids)), key=lambda i: (-p[i], ids[i]))
    return [(ids[i], float(p[i]), reasons(X, X[i])) for i in order]


def dispatch(conn: psycopg.Connection, s: Settings, ws: date, source: str) -> dict:
    model_version = None
    model = None
    if source == "model":
        model_version, model = latest(conn)
    skip = excluded(conn, ws, s.revisit_weeks)
    ranked = [r for r in rank(conn, ws, source, model) if r[0] not in skip][: s.crew_capacity]
    chosen = {r[0] for r in ranked}
    rest = sorted(m for (m,) in conn.execute("select meter_id from ref.meters") if m not in chosen and m not in skip)
    rng = np.random.default_rng(int(ws.strftime("%Y%m%d")))
    rand = list(rng.choice(rest, size=min(s.random_slots, len(rest)), replace=False)) if rest else []
    with conn.cursor() as cur:
        cur.executemany("""insert into ops.work_orders (meter_id, week_start, source, rank, score, reasons)
                           values (%s, %s, %s, %s, %s, %s) on conflict do nothing""",
                        [(m, ws, source, i + 1, sc, json.dumps(rs)) for i, (m, sc, rs) in enumerate(ranked)]
                        + [(str(m), ws, "random", None, None, "[]") for m in rand])
    conn.commit()
    return {"week": ws.isoformat(), "source": source, "ranked": len(ranked), "random": len(rand),
            "model_version": model_version}


def evaluate(conn: psycopg.Connection, s: Settings, ws: date) -> dict:
    """Compare the model, a rule-labels-only model and the old rule list on week `ws`.

    The simulator knows which meters are faulty, so this reads sim.meter_faults: an evaluation
    production could only approximate from crew outcomes and the random visits.
    """
    truth = {m: (k, d) for m, k, d in conn.execute("select meter_id, kind, starts_on from sim.meter_faults")}
    week_end = ws + timedelta(days=6)

    def is_fault(m):
        f = truth.get(m)
        return f is not None and f[1] <= week_end

    skip = excluded(conn, ws, s.revisit_weeks)
    k = s.crew_capacity
    _, model = latest(conn)
    through = ws - timedelta(weeks=1)
    rule_only, rule_info = fit(conn, through, sources=("rule",))
    lists = {
        "model": [r[0] for r in rank(conn, ws, "model", model) if r[0] not in skip][:k],
        "model_rule_labels_only": [r[0] for r in rank(conn, ws, "model", rule_only) if r[0] not in skip][:k],
        "rule_list": [r[0] for r in rank(conn, ws, "rule") if r[0] not in skip][:k],
    }
    findable = [m for m in truth if is_fault(m) and m not in skip]
    out = {"week": ws.isoformat(), "crew_capacity": k, "findable_faults": len(findable),
           "findable_by_kind": _by_kind(findable, truth), "rule_only_labels": rule_info}
    for name, ids in lists.items():
        hits = [m for m in ids if is_fault(m)]
        out[name] = {"precision": round(len(hits) / k, 3) if k else None, "hits": len(hits),
                     "hits_by_kind": _by_kind(hits, truth)}
    wo = conn.execute("select source, outcome from ops.work_orders where week_start = %s and outcome is not null",
                      (ws,)).fetchall()
    rnd = [o for src, o in wo if src == "random"]
    out["random_slots"] = {"visits": len(rnd), "faults_found": sum(o != "no_issue" for o in rnd)}
    return out


def _by_kind(ids, truth) -> dict[str, int]:
    out: dict[str, int] = {}
    for m in ids:
        out[truth[m][0]] = out.get(truth[m][0], 0) + 1
    return out
