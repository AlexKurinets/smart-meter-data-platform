"""The whole pipeline on a small synthetic world, without a broker: produce -> ingest -> daily ->
late reads -> rule-list history -> train -> dispatch -> evaluate -> archive -> drill -> API."""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from meterplat import archive, billing, drill, partitions
from meterplat.db import connect
from meterplat.faults import features, model
from meterplat.ingest.consumer import Ingestor, Msg
from meterplat.sim import crews, world
from meterplat.sim.produce import messages

from .conftest import fresh_database, make_settings


def ingest_phase(s, phase: str) -> int:
    with connect(s.ingest_url, autocommit=True) as conn:
        ing = Ingestor(s, conn)
        batch, n = [], 0
        for i, (_, value) in enumerate(messages(s, phase)):
            batch.append(Msg(0, i, value))
            if len(batch) == 500:
                ing.process(batch)
                n += len(batch)
                batch = []
        if batch:
            ing.process(batch)
            n += len(batch)
    return n


@pytest.fixture(scope="module")
def pipeline(tmp_path_factory):
    s = make_settings(tmp_path_factory.mktemp("e2e"))
    fresh_database(s)
    w = world.build(s)
    out = {"settings": s, "world": w}
    with connect(s.owner_url) as conn:
        world.write_reference(conn, w)
        partitions.ensure(conn, s, first=s.start)
    out["main_messages"] = ingest_phase(s, "main")
    with connect(s.owner_url) as conn:
        out["daily_1"] = billing.run_daily(conn, s)
        out["estimates_before_late"] = conn.execute("select count(*) from core.readings where quality = 'E'").fetchone()[0]
    out["late_messages"] = ingest_phase(s, "late")
    with connect(s.owner_url) as conn:
        out["pending_after_late"] = len(billing.pending_days(conn, s))
        out["daily_2"] = billing.run_daily(conn, s)
        out["history"] = crews.history(conn, s)
        weeks = features.weeks(s)
        out["model_version"] = model.train(conn, s, weeks[-2])
        features.compute_week(conn, s, weeks[-1])
        out["dispatch"] = model.dispatch(conn, s, weeks[-1], "model")
        crews.complete(conn, weeks[-1])
        out["evaluation"] = model.evaluate(conn, s, weeks[-1])
        out["readings_before_archive"] = conn.execute("select count(*) from core.readings").fetchone()[0]
        out["archive"] = archive.run(conn, s)
        if shutil.which("pg_dump"):
            out["drill"] = drill.run(conn, s)
    return out


def test_world_is_deterministic_and_has_every_kind_of_trouble(pipeline):
    s, w = pipeline["settings"], pipeline["world"]
    again = world._build_cached.__wrapped__(s.sim_seed, s.sim_meters, s.start, s.as_of, s.tz_name, tuple(s.holidays))
    assert (again.values == w.values).all()
    other = world._build_cached.__wrapped__(s.sim_seed + 1, s.sim_meters, s.start, s.as_of, s.tz_name, tuple(s.holidays))
    assert not (other.values == w.values).all()
    kinds = {k for k, _ in w.faults.values()}
    assert kinds == {"flatline", "reversed", "bypass"}
    assert {c[1] for c in w.confounders} == {"vacant", "vacation"}


def test_late_phase_is_disjoint_from_main(pipeline):
    s = pipeline["settings"]
    main = {v for _, v in messages(s, "main")}
    late = {v for _, v in messages(s, "late")}
    assert late and not (late & main)
    assert pipeline["late_messages"] == len(late)


def test_ingest_dead_letters_malformed_blocks_only(pipeline):
    s = pipeline["settings"]
    with connect(s.owner_url) as conn:
        reasons = dict(conn.execute("select reason, count(*) from ops.dead_letters group by 1").fetchall())
        dupes = conn.execute("""select count(*) from (select meter_id, read_at from core.readings
                                group by 1, 2 having count(*) > 1) d""").fetchone()[0]
    assert set(reasons) <= {"bad_length", "misaligned", "unknown_meter", "bad_json"}
    assert dupes == 0


def test_late_reads_replace_estimates_and_reprocess_their_days(pipeline):
    assert pipeline["pending_after_late"] > 0
    assert pipeline["daily_2"]["days"] == pipeline["pending_after_late"]
    s = pipeline["settings"]
    with connect(s.owner_url) as conn:
        after = conn.execute("select count(*) from core.readings where quality = 'E'").fetchone()[0]
        stale = conn.execute("""select count(*) from core.billing_days b join ops.day_status d using (local_day)
                                where b.computed_at < d.touched_at""").fetchone()[0]
    assert after < pipeline["estimates_before_late"]
    assert stale == 0


def test_estimation_and_billing_cover_almost_every_meter_day(pipeline):
    s = pipeline["settings"]
    est = pipeline["daily_1"]["estimates"]
    assert est["linear"] > 0 and est["profile"] > 0 and est["suspect"] > 0
    with connect(s.owner_url) as conn:
        total, billable = conn.execute("select count(*), count(*) filter (where billable) from core.billing_days").fetchone()
        dst = conn.execute("select distinct intervals_expected from core.billing_days where local_day = '2026-11-01'").fetchall()
    assert billable / total > 0.97
    assert dst == [(100,)]


def test_rule_history_dispatches_every_week_but_the_last(pipeline):
    s = pipeline["settings"]
    weeks = features.weeks(s)
    assert [h["week"] for h in pipeline["history"]] == [w.isoformat() for w in weeks[:-1]]
    with connect(s.owner_url) as conn:
        open_orders = conn.execute("select count(*) from ops.work_orders where outcome is null").fetchone()[0]
        sources = dict(conn.execute("select source, count(*) from ops.work_orders group by 1").fetchall())
    assert open_orders == 0
    assert set(sources) == {"rule", "random", "model"}


def test_dispatch_skips_confirmed_faults_and_recent_visits(pipeline):
    s = pipeline["settings"]
    last = features.weeks(s)[-1]
    with connect(s.owner_url) as conn:
        skip = model.excluded(conn, last, s.revisit_weeks)
        sent = {r[0] for r in conn.execute("select meter_id from ops.work_orders where week_start = %s", (last,))}
        reasons = conn.execute("select reasons from ops.work_orders where week_start = %s and source = 'model' and rank = 1",
                               (last,)).fetchone()[0]
    assert skip and not (skip & sent)
    assert pipeline["dispatch"]["ranked"] == s.crew_capacity
    assert isinstance(reasons, list)


def test_evaluation_reports_each_list(pipeline):
    ev = pipeline["evaluation"]
    for name in ("model", "model_rule_labels_only", "rule_list"):
        assert 0 <= ev[name]["precision"] <= 1
    assert ev["findable_faults"] >= ev["model"]["hits"]


def test_features_never_read_the_simulator_truth():
    src = (Path(features.__file__)).read_text()
    assert "sim." not in src


def test_archive_verifies_then_drops_old_partitions(pipeline):
    s = pipeline["settings"]
    archived = [d for d in pipeline["archive"]["days"] if "rows" in d]
    assert len(archived) == (s.first_hot_day - s.start).days
    with connect(s.owner_url) as conn:
        have = partitions.existing(conn)
        runs = conn.execute("select local_day, rows, wh_sum, file from ops.archive_runs order by 1").fetchall()
    assert min(have) == s.first_hot_day
    for _day, rows, wh_sum, file in runs:
        assert archive.parquet_totals(Path(file))[:2] == (rows, wh_sum)
    cols, rows = archive.lake_sql(s.lake_dir, "select count(*) from readings")
    assert rows[0][0] == sum(r[1] for r in runs)


@pytest.mark.skipif(not shutil.which("pg_dump"), reason="pg_dump not installed")
def test_restore_drill_matches_every_table(pipeline):
    d = pipeline["drill"]
    assert d["ok"] and d["mismatches"] == 0 and d["tables"] > 20
    s = pipeline["settings"]
    with connect(s.owner_url) as conn:
        scratch = conn.execute("select count(*) from pg_database where datname like 'meters_drill_%'").fetchone()[0]
    assert scratch == 0


def test_api_endpoints_and_metrics(pipeline):
    from fastapi.testclient import TestClient

    from meterplat import api

    s = pipeline["settings"]
    api.settings = s
    api.registry = api.CollectorRegistry()
    api.registry.register(api.TableCollector(s))
    c = TestClient(api.app)
    assert c.get("/health").json()["ok"]
    with connect(s.owner_url) as conn:
        meter = conn.execute("""select meter_id from core.billing_days where billable and local_day in (%s, %s)
                                group by 1 having count(*) = 2 order by 1 limit 1""", (s.start, s.as_of)).fetchone()[0]
    r = c.get(f"/meters/{meter}/usage", params={"start": s.first_hot_day.isoformat(), "end": s.as_of.isoformat()})
    assert r.status_code == 200 and len(r.json()["rows"]) == s.hot_days
    hot = c.get(f"/meters/{meter}/intervals", params={"day": s.as_of.isoformat()}).json()
    assert hot["source"] == "postgres" and len(hot["rows"]) >= 90
    cold = c.get(f"/meters/{meter}/intervals", params={"day": s.start.isoformat()}).json()
    assert cold["source"] == "lake" and len(cold["rows"]) >= 90
    b = c.get(f"/billing/{s.as_of.isoformat()}").json()
    assert b["meter_days"] == s.sim_meters
    st = c.get("/ops/status").json()
    assert st["partitions"]["runway_days"] == s.ahead_days and st["archive"]["days"] > 0
    assert c.get("/faults/dispatch").json()["work_orders"]
    text = c.get("/metrics").text
    for name in ("meter_partitions_runway_days", "meter_billing_completeness_ratio",
                 'meter_job_last_success_timestamp_seconds{job="daily"}', "meter_archive_days",
                 "meter_exporter_db_up 1.0"):
        assert name in text, name
    assert c.get("/meters/MTR-999999/usage", params={"start": "2026-11-01", "end": "2026-11-02"}).status_code == 404
