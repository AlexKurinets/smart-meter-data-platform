from datetime import date, timedelta

import pytest

from meterplat import billing, vee
from meterplat.timeutil import interval_starts

from .conftest import add_meters, insert_reads, make_partitions

M, SOLAR, OTHER, DEAD = "MTR-000001", "MTR-000002", "MTR-000003", "MTR-000004"
TARGET = date(2026, 11, 18)          # a Wednesday
THANKSGIVING = date(2026, 11, 26)


def pattern(settings, extra_sunday=0):
    """Wh depends on the local quarter-hour of the day; Sundays are higher, so holiday handling shows."""
    def f(ts):
        lt = ts.astimezone(settings.tz)
        return 100 + lt.hour * 4 + lt.minute // 15 + (extra_sunday if lt.weekday() == 6 else 0)
    return f


@pytest.fixture
def history(owner, db):
    add_meters(owner, [(M, "FDR-001", "residential", False, 12000), (SOLAR, "FDR-001", "residential", True, 12000),
                       (OTHER, "FDR-001", "residential", False, 12000), (DEAD, "FDR-001", "residential", False, 12000)])
    first = TARGET - timedelta(days=35)
    make_partitions(owner, db, first, THANKSGIVING + timedelta(days=1))
    f = pattern(db, extra_sunday=50)
    rows = []
    d = first
    while d <= THANKSGIVING + timedelta(days=1):
        for ts in interval_starts(d, db.tz):
            for m in (M, SOLAR, OTHER):
                rows.append((m, ts, f(ts)))
            if d < TARGET - timedelta(days=9):
                rows.append((DEAD, ts, f(ts)))      # DEAD stops reporting 9 days before TARGET
        d += timedelta(days=1)
    insert_reads(owner, rows)
    return f


def target_slots(db, day=TARGET):
    return interval_starts(day, db.tz)


def delete(owner, meter, slots):
    owner.execute("delete from core.readings where meter_id = %s and read_at = any(%s)", (meter, slots))
    owner.commit()


def reads(owner, meter, day=TARGET):
    from zoneinfo import ZoneInfo

    s = interval_starts(day, ZoneInfo("America/Chicago"))
    return {ts: (wh, q, method) for ts, wh, q, method in owner.execute(
        "select read_at, wh, quality, method from core.readings where meter_id = %s and read_at >= %s and read_at <= %s",
        (meter, s[0], s[-1]))}


def test_short_gap_is_interpolated_and_long_gap_uses_the_hour_of_week_profile(owner, db, history):
    slots = target_slots(db)
    owner.execute("update core.readings set wh = 400 where meter_id = %s and read_at = %s", (M, slots[39]))
    owner.commit()
    delete(owner, M, slots[40:43])          # 3 intervals between a 400 and the pattern value at slot 43
    delete(owner, M, slots[60:80])          # 5 hours
    counts = vee.run_day(owner, db, TARGET)
    owner.commit()
    r = reads(owner, M)
    y0, y1 = 400, history(slots[43])
    for k, j in enumerate(range(40, 43), start=1):
        assert r[slots[j]] == (round(y0 + (y1 - y0) * k / 4), "E", "linear")
    for j in range(60, 80):
        assert r[slots[j]] == (history(slots[j]), "E", "profile")   # the meter's own median for that slot
    assert counts["linear"] == 3 and counts["profile"] == 20


def test_suspect_reads_are_logged_and_estimated_but_solar_negatives_are_real(owner, db, history):
    slots = target_slots(db)
    owner.execute("update core.readings set wh = -250 where meter_id in (%s, %s) and read_at = %s", (M, SOLAR, slots[50]))
    owner.execute("update core.readings set wh = 65535 where meter_id = %s and read_at = %s", (M, slots[70]))
    owner.commit()
    counts = vee.run_day(owner, db, TARGET)
    owner.commit()
    r = reads(owner, M)
    assert r[slots[50]][1] == "E" and r[slots[70]][1] == "E"
    assert reads(owner, SOLAR)[slots[50]] == (-250, "A", None)
    edits = owner.execute("select read_at, original_wh, reason from core.read_edits order by read_at").fetchall()
    assert edits == [(slots[50], -250, "negative"), (slots[70], 65535, "over_max")]
    assert counts["suspect"] == 2


def test_no_estimate_after_seven_days_without_an_actual_read(owner, db, history):
    counts = vee.run_day(owner, db, TARGET)
    owner.commit()
    assert reads(owner, DEAD) == {}
    assert counts["not_estimated"] == len(target_slots(db))
    billing.billing_day(owner, db, TARGET)
    row = owner.execute("select billable, intervals_missing from core.billing_days where meter_id = %s", (DEAD,)).fetchone()
    assert row == (False, 96)


def test_rerunning_a_day_is_idempotent(owner, db, history):
    slots = target_slots(db)
    delete(owner, M, slots[10:30])
    owner.execute("update core.readings set wh = -5 where meter_id = %s and read_at = %s", (M, slots[5]))
    owner.commit()
    vee.run_day(owner, db, TARGET)
    owner.commit()
    first = reads(owner, M)
    vee.run_day(owner, db, TARGET)
    owner.commit()
    assert reads(owner, M) == first
    assert owner.execute("select count(*) from core.read_edits").fetchone()[0] == 1


def test_holiday_gaps_use_the_sunday_profile(owner, db, history):
    slots = target_slots(db, THANKSGIVING)
    delete(owner, M, slots[48:60])
    owner.execute("insert into ref.holidays values (%s, 'Thanksgiving') on conflict do nothing", (THANKSGIVING,))
    owner.commit()
    vee.run_day(owner, db, THANKSGIVING)
    owner.commit()
    r = reads(owner, M, THANKSGIVING)
    assert all(r[slots[j]] == (history(slots[j]) + 50, "E", "profile") for j in range(48, 60))


def test_billing_determinants_time_of_use_and_completeness(owner, db, history):
    delete(owner, M, target_slots(db)[0:2])
    vee.run_day(owner, db, TARGET)
    billing.billing_day(owner, db, TARGET)
    owner.commit()
    row = owner.execute("""select intervals_expected, intervals_actual, intervals_estimated, billable,
                                  total_wh, on_peak_wh, off_peak_wh, peak_demand_w
                           from core.billing_days where meter_id = %s and local_day = %s""", (OTHER, TARGET)).fetchone()
    on_peak = sum(100 + h * 4 + q for h in range(16, 21) for q in range(4))
    total = sum(100 + h * 4 + q for h in range(24) for q in range(4))
    assert row == (96, 96, 0, True, total, on_peak, total - on_peak, (100 + 23 * 4 + 3) * 4)
    m = owner.execute("select intervals_actual, intervals_estimated, billable from core.billing_days where meter_id = %s",
                      (M,)).fetchone()
    assert m == (94, 2, True)
    # Thanksgiving has no on-peak hours.
    vee.run_day(owner, db, THANKSGIVING)
    owner.execute("insert into ref.holidays values (%s, 'Thanksgiving') on conflict do nothing", (THANKSGIVING,))
    billing.billing_day(owner, db, THANKSGIVING)
    owner.commit()
    assert owner.execute("select sum(on_peak_wh) from core.billing_days where local_day = %s",
                         (THANKSGIVING,)).fetchone()[0] == 0


def test_daylight_saving_day_expects_100_intervals(owner, db):
    add_meters(owner, [(M, "FDR-001", "residential", False, 12000)])
    day = date(2026, 11, 1)
    make_partitions(owner, db, day, day)
    insert_reads(owner, [(M, ts, 10) for ts in interval_starts(day, db.tz)])
    billing.billing_day(owner, db, day)
    owner.commit()
    assert owner.execute("select intervals_expected, intervals_actual, billable, total_wh from core.billing_days").fetchone() \
        == (100, 100, True, 1000)


def test_daily_job_processes_only_touched_days(owner, db, history):
    owner.execute("insert into ops.day_status values (%s, now(), null), (%s, now() - interval '1 hour', now())",
                  (TARGET, TARGET - timedelta(days=1)))
    owner.commit()
    out = billing.run_daily(owner, db.with_(as_of=THANKSGIVING))
    assert out["days"] == 1
    assert owner.execute("select count(distinct local_day) from core.billing_days").fetchone()[0] == 1
    assert owner.execute("select count(*) from core.usage_hourly").fetchone()[0] == 3 * 24   # DEAD has nothing
    again = billing.run_daily(owner, db.with_(as_of=THANKSGIVING))
    assert again["days"] == 0
