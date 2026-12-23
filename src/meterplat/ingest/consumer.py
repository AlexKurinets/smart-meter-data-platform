"""Kafka consumer: batch, merge, commit Postgres, then commit offsets.

Messages are keyed by meter ID, so one meter's blocks always reach the same consumer in order.
Offsets are committed only after the database transaction commits. Auto-commit is off.
"""
from __future__ import annotations

import logging
import os
import signal
import time
from dataclasses import dataclass
from datetime import UTC, datetime

import psycopg
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from ..config import Settings
from ..db import connect
from ..partitions import existing
from .merge import merge_blocks
from .messages import Block, Rejected, parse

log = logging.getLogger("meterplat.consumer")

BLOCKS = Counter("meter_ingest_blocks_total", "Blocks consumed, by result", ["result"])
READS = Counter("meter_ingest_reads_total", "Interval reads staged, by merge result", ["result"])
DEAD = Counter("meter_ingest_dead_letters_total", "Blocks sent to the dead-letter table", ["reason"])
BATCH_SECONDS = Histogram("meter_ingest_batch_seconds", "Time to merge and commit one batch",
                          buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
LAG = Gauge("meter_ingest_lag_messages", "Messages behind the high watermark", ["partition"])
LAST_COMMIT = Gauge("meter_ingest_last_commit_timestamp_seconds", "When offsets were last committed")


@dataclass
class Msg:
    """The parts of a Kafka message the ingestor needs (lets tests run without a broker)."""
    partition: int
    offset: int
    value: bytes | None


class Ingestor:
    def __init__(self, settings: Settings, conn: psycopg.Connection):
        # Autocommit, so `conn.transaction()` below is a real BEGIN ... COMMIT and never a savepoint
        # inside a transaction some earlier query left open. Offsets must follow a real commit.
        if not conn.autocommit:
            raise ValueError("the ingest connection must be in autocommit mode")
        self.s = settings
        self.conn = conn
        self.known = {r[0] for r in conn.execute("select meter_id from ref.meters")}
        self._refresh_partitions()

    def _refresh_partitions(self) -> None:
        self.partition_days = set(existing(self.conn))
        self._refreshed = time.monotonic()

    def process(self, msgs: list[Msg]) -> dict[int, int]:
        """Merge one batch in one transaction and return the next offset to commit per partition."""
        if time.monotonic() - self._refreshed > 60:
            self._refresh_partitions()
        blocks: list[Block] = []
        dead: list[tuple[Msg, Rejected]] = []
        for m in msgs:
            out = parse(m.value, self.known, self.partition_days, self.s.tz)
            if isinstance(out, Rejected) and out.reason == "no_partition":
                self._refresh_partitions()   # a partition may have been created since the last look
                out = parse(m.value, self.known, self.partition_days, self.s.tz)
            if isinstance(out, Rejected):
                dead.append((m, out))
            else:
                blocks.append(out)
        now = datetime.now(UTC)
        with self.conn.transaction():
            res = merge_blocks(self.conn, blocks, self.s.tz, now)
            if dead:
                with self.conn.cursor() as cur:
                    cur.executemany(
                        """insert into ops.dead_letters (kafka_partition, kafka_offset, meter_id, reason, payload)
                           values (%s, %s, %s, %s, %s)""",
                        [(m.partition, m.offset, r.meter_id, r.reason,
                          (m.value or b"").decode("utf-8", "replace")[:4000]) for m, r in dead])
        BLOCKS.labels("accepted").inc(len(blocks))
        BLOCKS.labels("dead_letter").inc(len(dead))
        for _, r in dead:
            DEAD.labels(r.reason).inc()
        READS.labels("written").inc(res.written)
        READS.labels("unchanged").inc(res.unchanged)
        offsets: dict[int, int] = {}
        for m in msgs:
            offsets[m.partition] = max(offsets.get(m.partition, -1), m.offset + 1)
        return offsets


def run(settings: Settings, idle_exit_s: float | None = None) -> None:
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    start_http_server(settings.metrics_port)
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": settings.consumer_group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
        "client.id": os.environ.get("HOSTNAME", "meter-consumer"),
    })
    stopping = False

    def _stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    consumer.subscribe([settings.topic])
    conn = None
    crash_after = int(os.environ.get("METER_CRASH_AFTER_DB_COMMIT", "0"))  # for replay drills only
    batches = 0
    last_msg = time.monotonic()
    last_lag = 0.0
    try:
        while not stopping:
            if conn is None or conn.closed:
                conn = connect(settings.ingest_url, autocommit=True)
                ingestor = Ingestor(settings, conn)
            raw = consumer.consume(num_messages=settings.batch_max, timeout=settings.batch_timeout_s)
            msgs = []
            for m in raw:
                if m.error():
                    log.warning("kafka error: %s", m.error())
                    continue
                msgs.append(Msg(m.partition(), m.offset(), m.value()))
            if time.monotonic() - last_lag > 5:
                _update_lag(consumer, TopicPartition)
                last_lag = time.monotonic()
            if not msgs:
                if idle_exit_s and time.monotonic() - last_msg > idle_exit_s:
                    break
                continue
            last_msg = time.monotonic()
            t0 = time.monotonic()
            try:
                offsets = ingestor.process(msgs)
            except psycopg.OperationalError:
                log.exception("database unavailable; the batch will be redelivered")
                conn.close()
                _rewind(consumer, msgs, TopicPartition, settings.topic)
                time.sleep(2)
                continue
            batches += 1
            if crash_after and batches >= crash_after:
                log.error("METER_CRASH_AFTER_DB_COMMIT reached: exiting before the offset commit")
                os._exit(3)
            try:
                consumer.commit(offsets=[TopicPartition(settings.topic, p, o) for p, o in offsets.items()],
                                asynchronous=False)
            except KafkaException as exc:
                # e.g. a rebalance took the partition away; the new owner replays and the merge absorbs it
                log.warning("offset commit failed: %s", exc)
            LAST_COMMIT.set_to_current_time()
            BATCH_SECONDS.observe(time.monotonic() - t0)
    finally:
        consumer.close()
        if conn is not None:
            conn.close()


def _rewind(consumer, msgs: list[Msg], TopicPartition, topic: str) -> None:
    first: dict[int, int] = {}
    for m in msgs:
        first[m.partition] = min(first.get(m.partition, m.offset), m.offset)
    for p, o in first.items():
        consumer.seek(TopicPartition(topic, p, o))


def _update_lag(consumer, TopicPartition) -> None:
    try:
        assigned = consumer.assignment()
        if not assigned:
            return
        positions = consumer.position(assigned)
        for tp in positions:
            lo, hi = consumer.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=2,
                                                    cached=False)
            pos = tp.offset if tp.offset >= 0 else lo
            LAG.labels(str(tp.partition)).set(max(0, hi - pos))
    except Exception as exc:  # metrics must never stop ingest
        log.debug("lag update failed: %s", exc)


def group_lag(settings: Settings) -> tuple[int, int]:
    """(total lag, total messages) for the consumer group, read from committed offsets."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": settings.consumer_group,
                  "enable.auto.commit": False})
    try:
        md = c.list_topics(settings.topic, timeout=10)
        parts = [TopicPartition(settings.topic, p) for p in md.topics[settings.topic].partitions]
        committed = c.committed(parts, timeout=10)
        lag = total = 0
        for tp in committed:
            lo, hi = c.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=10)
            total += hi - lo
            pos = tp.offset if tp.offset >= 0 else lo
            lag += max(0, hi - pos)
        return lag, total
    finally:
        c.close()
