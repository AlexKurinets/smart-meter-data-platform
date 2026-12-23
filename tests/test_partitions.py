from datetime import UTC, date, datetime, timedelta

from meterplat import partitions
from meterplat.timeutil import day_bounds, expected_intervals, slot_of

from .conftest import add_meters, insert_reads


def test_local_days_follow_daylight_saving(settings):
    tz = settings.tz
    assert expected_intervals(date(2026, 11, 1), tz) == 100   # fall back: 25 hours
    assert expected_intervals(date(2026, 3, 8), tz) == 92     # spring forward: 23 hours
    assert expected_intervals(date(2026, 11, 2), tz) == 96
    start, end = day_bounds(date(2026, 11, 1), tz)
    assert start == datetime(2026, 11, 1, 5, tzinfo=UTC)
    assert end == datetime(2026, 11, 2, 6, tzinfo=UTC)


def test_holidays_use_the_sunday_profile_slots(settings):
    thanksgiving = datetime(2026, 11, 26, 20, 0, tzinfo=UTC)   # 14:00 local, a Thursday
    hol = frozenset({date(2026, 11, 26)})
    assert slot_of(thanksgiving, settings.tz) == 3 * 96 + 14 * 4
    assert slot_of(thanksgiving, settings.tz, hol) == 6 * 96 + 14 * 4


def test_partitions_are_cut_at_local_midnight_and_created_ahead(owner, db):
    made = partitions.ensure(owner, db, first=date(2026, 10, 30))
    assert date(2026, 11, 1) in made
    assert partitions.runway_days(owner, db) == db.ahead_days
    add_meters(owner, [("MTR-000001", "FDR-001", "residential", False, 12000)])
    # 05:30 UTC on Nov 1 is 00:30 CDT: the first half hour of local Nov 1, not Oct 31.
    insert_reads(owner, [("MTR-000001", datetime(2026, 11, 1, 5, 30, tzinfo=UTC), 120),
                         ("MTR-000001", datetime(2026, 11, 2, 5, 30, tzinfo=UTC), 130)])
    rows = dict(owner.execute(
        "select wh, tableoid::regclass::text from core.readings order by read_at").fetchall())
    assert rows == {120: "core.readings_p20261101", 130: "core.readings_p20261101"}
    # 05:30 UTC on Nov 2 is 23:30 CST on Nov 1: still local Nov 1, because Nov 1 had 25 hours.


def test_maintain_records_a_job_run_and_is_idempotent(owner, db):
    first = partitions.maintain(owner, db)
    second = partitions.maintain(owner, db)
    assert first["created"] > 0 and second["created"] == 0
    assert second["runway_days"] == db.ahead_days
    runs = owner.execute("select count(*) from ops.job_runs where job = 'partitions' and ok").fetchone()[0]
    assert runs == 2


def test_runway_counts_only_contiguous_days(owner, db):
    partitions.ensure(owner, db, first=db.as_of - timedelta(days=2))
    owner.execute(f"drop table core.{partitions.partition_name(db.as_of + timedelta(days=3))}")
    owner.commit()
    assert partitions.runway_days(owner, db) == 2
