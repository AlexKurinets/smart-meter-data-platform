"""Prometheus exporter for state that lives in tables: job runs, partitions, billing, drills.

Batch jobs record their runs in ops.job_runs, and this collector turns the rows into
last-success timestamps on every scrape. That way an alert can fire on a job that silently
stopped running, not only on one that failed.
"""
from __future__ import annotations

from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily

from . import partitions
from .config import Settings
from .db import connect

JOBS = ("partitions", "daily", "archive", "drill", "faults")


class TableCollector:
    def __init__(self, settings: Settings):
        self.s = settings

    def collect(self):
        up = GaugeMetricFamily("meter_exporter_db_up", "1 if the exporter could read Postgres")
        try:
            with connect(self.s.reader_url) as conn:
                yield from self._collect(conn)
            up.add_metric([], 1)
        except Exception:
            up.add_metric([], 0)
        yield up

    def _collect(self, conn):
        s = self.s
        g = GaugeMetricFamily("meter_partitions_runway_days", "Days of readings partitions after as_of")
        g.add_metric([], partitions.runway_days(conn, s))
        yield g

        hot = GaugeMetricFamily("meter_partitions_hot", "Readings partitions held in Postgres")
        hot.add_metric([], len(partitions.existing(conn)))
        yield hot

        row = conn.execute("""select count(*) filter (where billable), count(*) from core.billing_days
                              where local_day = %s""", (s.as_of,)).fetchone()
        comp = GaugeMetricFamily("meter_billing_completeness_ratio", "Share of as_of meter-days that are billable")
        if row[1]:
            comp.add_metric([], row[0] / row[1])
        yield comp

        pend = GaugeMetricFamily("meter_days_pending", "Local days touched by new readings and not yet processed")
        pend.add_metric([], conn.execute("""select count(*) from ops.day_status where local_day <= %s
            and (processed_at is null or touched_at > processed_at)""", (s.as_of,)).fetchone()[0])
        yield pend

        last_ok = GaugeMetricFamily("meter_job_last_success_timestamp_seconds", "Last successful run", labels=["job"])
        last_fail = GaugeMetricFamily("meter_job_last_run_failed", "1 if the job's most recent run failed",
                                      labels=["job"])
        for job, ts in conn.execute("""select job, extract(epoch from max(finished_at)) from ops.job_runs
                                       where ok group by job"""):
            last_ok.add_metric([job], float(ts))
        for job, ok in conn.execute("""select distinct on (job) job, ok from ops.job_runs
                                       where finished_at is not null order by job, finished_at desc"""):
            last_fail.add_metric([job], 0.0 if ok else 1.0)
        yield last_ok
        yield last_fail

        drill = conn.execute("""select extract(epoch from finished_at), restore_seconds, mismatches, ok
                                from ops.drill_runs order by finished_at desc limit 1""").fetchone()
        d_ok = GaugeMetricFamily("meter_drill_last_success_timestamp_seconds", "Last successful restore drill")
        ok_ts = conn.execute("select extract(epoch from max(finished_at)) from ops.drill_runs where ok").fetchone()[0]
        if ok_ts is not None:
            d_ok.add_metric([], float(ok_ts))
        yield d_ok
        d_rs = GaugeMetricFamily("meter_drill_restore_seconds", "Restore time in the most recent drill")
        d_mm = GaugeMetricFamily("meter_drill_mismatches", "Mismatched tables in the most recent drill")
        if drill:
            d_rs.add_metric([], float(drill[1] or 0))
            d_mm.add_metric([], float(drill[2]))
        yield d_rs
        yield d_mm

        arch = GaugeMetricFamily("meter_archive_days", "Days archived to the lake and dropped from Postgres")
        arch.add_metric([], conn.execute("select count(*) from ops.archive_runs where dropped_at is not null").fetchone()[0])
        yield arch

        dl = CounterMetricFamily("meter_dead_letters", "Dead-lettered blocks recorded in Postgres", labels=["reason"])
        for reason, n in conn.execute("select reason, count(*) from ops.dead_letters group by reason"):
            dl.add_metric([reason], n)
        yield dl
