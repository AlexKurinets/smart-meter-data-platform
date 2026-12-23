from datetime import UTC, date, datetime, timedelta

import psycopg
import pytest

from meterplat.db import connect
from meterplat.ingest.consumer import Ingestor, Msg
from meterplat.ingest.merge import merge_blocks
from meterplat.ingest.messages import Block, Rejected, encode, parse

from .conftest import add_meters, make_partitions

M1, M2 = "MTR-000001", "MTR-000002"
T0 = datetime(2026, 11, 10, 6, 0, tzinfo=UTC)   # 00:00 local (CST) on Nov 10


@pytest.fixture
def ingest(owner, db):
    add_meters(owner, [(M1, "FDR-001", "residential", False, 12000), (M2, "FDR-001", "residential", True, 12000)])
    make_partitions(owner, db, date(2026, 11, 8), date(2026, 11, 12))
    conn = connect(db.ingest_url, autocommit=True)
    yield conn
    conn.close()


def blk(meter=M1, start=T0, base=100, version=1, values=None):
    return Block(meter, start, tuple(values if values is not None else [base + i for i in range(16)]), version)


def merge(conn, db, blocks):
    with conn.transaction():
        return merge_blocks(conn, blocks, db.tz, datetime.now(UTC))


def table(conn):
    return conn.execute("select read_at, wh, quality, version from core.readings order by meter_id, read_at").fetchall()


def test_replaying_a_batch_changes_nothing(ingest, db):
    first = merge(ingest, db, [blk(), blk(M2)])
    assert (first.written, first.unchanged) == (32, 0)
    before = table(ingest)
    again = merge(ingest, db, [blk(), blk(M2)])
    assert (again.written, again.unchanged) == (0, 32)
    assert table(ingest) == before


def test_higher_version_wins_and_a_stale_replay_is_ignored(ingest, db):
    merge(ingest, db, [blk(base=100)])
    r = merge(ingest, db, [blk(base=200, version=2)])
    assert r.written == 16
    r = merge(ingest, db, [blk(base=100, version=1)])      # the version-1 replay arrives after the correction
    assert r.unchanged == 16
    assert {wh for _, wh, _, v in table(ingest)} == {200 + i for i in range(16)}


def test_an_actual_read_replaces_a_gap_estimate_but_not_an_edited_suspect(ingest, owner, db):
    owner.execute("""insert into core.readings (meter_id, read_at, wh, quality, version, method) values
                     (%s, %s, 999, 'E', 0, 'profile'), (%s, %s, 999, 'E', 1, 'profile')""",
                  (M1, T0, M1, T0 + timedelta(minutes=15)))
    owner.commit()
    r = merge(ingest, db, [blk(base=100)])
    rows = {ts: (wh, q) for ts, wh, q, _ in table(ingest)}
    assert rows[T0] == (100, "A")                              # gap estimate (version 0) replaced
    assert rows[T0 + timedelta(minutes=15)] == (999, "E")      # estimate of a suspect version-1 read kept
    assert r.written == 15 and r.unchanged == 1


def test_duplicate_block_inside_one_batch(ingest, db):
    r = merge(ingest, db, [blk(), blk(), blk(base=300, version=2)])
    assert r.staged == 16 and r.written == 16
    assert {wh for _, wh, _, _ in table(ingest)} == {300 + i for i in range(16)}


def test_missing_values_leave_gaps(ingest, db):
    vals = [100] * 16
    vals[3] = vals[4] = None
    r = merge(ingest, db, [blk(values=vals)])
    assert r.written == 14


def test_days_touched_include_the_previous_day_for_a_first_hour_read(ingest, db):
    r = merge(ingest, db, [blk(start=T0)])
    assert r.days_touched == {date(2026, 11, 9), date(2026, 11, 10)}
    status = ingest.execute("select local_day from ops.day_status order by 1").fetchall()
    assert [d for (d,) in status] == [date(2026, 11, 9), date(2026, 11, 10)]


def test_parse_rejects_each_malformed_block_with_a_reason(db):
    known, days = {M1}, {date(2026, 11, 10)}
    tz = db.tz
    assert isinstance(parse(encode(M1, T0, [1] * 16), known, days, tz), Block)
    cases = {
        "bad_json": b'{"meter_id": "MTR-0000',
        "unknown_meter": encode("MTR-999999", T0, [1] * 16),
        "bad_length": encode(M1, T0, [1] * 15),
        "misaligned": encode(M1, T0.replace(minute=7), [1] * 16),
        "bad_interval": encode(M1, T0, [1] * 16, interval_minutes=5),
        "bad_value": encode(M1, T0, [1.5] * 16),
        "no_partition": encode(M1, T0 + timedelta(days=5), [1] * 16),
    }
    for reason, raw in cases.items():
        out = parse(raw, known, days, tz)
        assert isinstance(out, Rejected) and out.reason == reason, (reason, out)


def test_ingestor_batch_dead_letters_and_offsets(ingest, owner, db):
    ing = Ingestor(db, ingest)
    msgs = [Msg(0, 10, encode(M1, T0, [5] * 16)), Msg(0, 11, encode(M1, T0, [5] * 15)),
            Msg(1, 7, encode(M2, T0, [6] * 16)), Msg(1, 8, b"not json")]
    offsets = ing.process(msgs)
    assert offsets == {0: 12, 1: 9}
    assert ingest.execute("select count(*) from core.readings").fetchone()[0] == 32
    reasons = owner.execute("select reason, kafka_partition, kafka_offset from ops.dead_letters order by id").fetchall()
    assert reasons == [("bad_length", 0, 11), ("bad_json", 1, 8)]
    # A crash after the database commit and before the offset commit redelivers the batch.
    ing.process(msgs)
    assert ingest.execute("select count(*), sum(wh) from core.readings").fetchone() == (32, 16 * 5 + 16 * 6)


def test_ingest_role_cannot_touch_what_it_does_not_own(ingest):
    for stmt in ("select * from sim.meter_faults", "delete from core.readings",
                 "drop table core.readings_p20261110", "select * from core.billing_days"):
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            ingest.execute(stmt)


def test_ingestor_refuses_a_connection_that_is_not_autocommit(db, ingest):
    with connect(db.ingest_url) as conn, pytest.raises(ValueError):
        Ingestor(db, conn)


def test_a_committed_batch_is_visible_to_other_sessions(ingest, db):
    Ingestor(db, ingest).process([Msg(0, 1, encode(M1, T0, [7] * 16))])
    with connect(db.reader_url) as other:
        assert other.execute("select count(*) from core.readings").fetchone()[0] == 16


def test_reader_role_is_read_only(db, owner):
    with connect(db.reader_url) as reader:
        assert reader.execute("select count(*) from core.readings").fetchone()[0] == 0
        for stmt in ("insert into ref.feeders values ('x', 'y')", "select * from sim.confounders",
                     "update ops.job_runs set ok = true"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                reader.execute(stmt)
            reader.rollback()
