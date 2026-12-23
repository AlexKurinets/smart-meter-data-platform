"""Settings, read once from METER_* environment variables.

Every job works relative to ``as_of``, the last complete local day. Production sets it to
yesterday; the synthetic world pins it so a run is reproducible.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from zoneinfo import ZoneInfo


def _env(name: str, default: str) -> str:
    return os.environ.get(f"METER_{name}", default)


@dataclass(frozen=True)
class Settings:
    # Three database roles: the jobs own the schema, ingest writes readings, readers read.
    owner_url: str = "postgresql://meter_owner:owner-dev@localhost:5632/meters"
    ingest_url: str = "postgresql://meter_ingest:ingest-dev@localhost:5632/meters"
    reader_url: str = "postgresql://meter_reader:reader-dev@localhost:5632/meters"

    kafka_bootstrap: str = "localhost:19092"
    topic: str = "meter-blocks"
    topic_partitions: int = 6
    consumer_group: str = "meter-ingest"
    batch_max: int = 500           # messages per batch
    batch_timeout_s: float = 1.0   # or one second of traffic, whichever comes first

    tz_name: str = "America/Chicago"
    as_of: date = date(2026, 11, 29)
    sim_days: int = 84
    sim_meters: int = 800
    sim_seed: int = 7

    hot_days: int = 70             # partitions kept in Postgres (production: 13 months)
    ahead_days: int = 14           # partitions created ahead of as_of
    runway_alert_days: int = 3

    interp_max_intervals: int = 4  # one hour
    estimate_max_days: int = 7
    profile_weeks: int = 4

    crew_capacity: int = 20        # model (or rule-list) slots a week (production: 50)
    random_slots: int = 12         # random inspections a week (production: 10)
    revisit_weeks: int = 4

    lake_dir: str = "/lake"
    backup_dir: str = "/backups"
    metrics_port: int = 9101

    holidays: tuple[date, ...] = field(default_factory=lambda: (
        date(2026, 9, 7), date(2026, 11, 26), date(2026, 12, 25), date(2027, 1, 1)))

    @property
    def tz(self) -> ZoneInfo:
        return ZoneInfo(self.tz_name)

    @property
    def start(self) -> date:
        return self.as_of - timedelta(days=self.sim_days - 1)

    @property
    def first_hot_day(self) -> date:
        return self.as_of - timedelta(days=self.hot_days - 1)

    def with_(self, **kw) -> Settings:
        return replace(self, **kw)

    @classmethod
    def from_env(cls) -> Settings:
        d = cls()
        return cls(
            owner_url=_env("OWNER_URL", d.owner_url),
            ingest_url=_env("INGEST_URL", d.ingest_url),
            reader_url=_env("READER_URL", d.reader_url),
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP", d.kafka_bootstrap),
            topic=_env("TOPIC", d.topic),
            topic_partitions=int(_env("TOPIC_PARTITIONS", str(d.topic_partitions))),
            consumer_group=_env("CONSUMER_GROUP", d.consumer_group),
            batch_max=int(_env("BATCH_MAX", str(d.batch_max))),
            batch_timeout_s=float(_env("BATCH_TIMEOUT_S", str(d.batch_timeout_s))),
            tz_name=_env("TZ_NAME", d.tz_name),
            as_of=date.fromisoformat(_env("AS_OF", d.as_of.isoformat())),
            sim_days=int(_env("SIM_DAYS", str(d.sim_days))),
            sim_meters=int(_env("SIM_METERS", str(d.sim_meters))),
            sim_seed=int(_env("SIM_SEED", str(d.sim_seed))),
            hot_days=int(_env("HOT_DAYS", str(d.hot_days))),
            ahead_days=int(_env("AHEAD_DAYS", str(d.ahead_days))),
            crew_capacity=int(_env("CREW_CAPACITY", str(d.crew_capacity))),
            random_slots=int(_env("RANDOM_SLOTS", str(d.random_slots))),
            lake_dir=_env("LAKE_DIR", d.lake_dir),
            backup_dir=_env("BACKUP_DIR", d.backup_dir),
            metrics_port=int(_env("METRICS_PORT", str(d.metrics_port))),
        )
