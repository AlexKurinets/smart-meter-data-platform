"""Archiving refuses to drop a partition whose Parquet copy doesn't match Postgres."""
from datetime import date

import pytest

from meterplat import archive, partitions
from meterplat.db import connect

from .conftest import fresh_database, make_settings


def test_archive_keeps_the_partition_when_the_copy_does_not_match(tmp_path):
    s = make_settings(tmp_path, as_of=date(2026, 11, 29), sim_days=3, hot_days=1)
    fresh_database(s)
    with connect(s.owner_url) as conn:
        conn.execute("insert into ref.feeders values ('F', 'S')")
        conn.execute("insert into ref.meters values ('MTR-000001', 'F', 'residential', false, 12000)")
        partitions.ensure(conn, s, first=s.start)
        conn.execute("""insert into core.readings (meter_id, read_at, wh, quality, version)
                        select 'MTR-000001', g, 100, 'A', 1 from generate_series(
                        '2026-11-27 06:00+00'::timestamptz, '2026-11-27 07:00+00', '15 minutes') g""")
        conn.commit()

        def lossy(c, name, path):
            archive.write_day(c, name, path)
            import pyarrow.parquet as pq
            t = pq.read_table(path)
            pq.write_table(t.slice(1), path)

        with pytest.raises(archive.ArchiveMismatch):
            archive.run(conn, s, writer=lossy)
        assert date(2026, 11, 27) in partitions.existing(conn)
        assert conn.execute("select ok from ops.job_runs where job = 'archive'").fetchone()[0] is False
