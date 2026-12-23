"""Turn the synthetic world into head-end block messages, with the faults real head-ends have.

All decisions are drawn up front from per-purpose generators, so the `main` and `late` phases
(two separate processes) agree exactly on which blocks are late.

What the stream contains besides clean blocks:
  - single missing reads and short runs of 2 to 4 (dropped radio packets: interpolated later)
  - whole blocks never sent, and multi-day outages per meter (profile estimates, or none past 7 days)
  - 65,535 Wh register glitches (validation marks them suspect)
  - identical re-sends, version-2 corrections, and stale version-1 replays after a correction
  - blocks held back until the late phase (they replace estimates and reprocess their days)
  - malformed copies: bad length, misaligned start, unknown meter, broken JSON (dead letters)
"""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass

import numpy as np

from ..config import Settings
from ..ingest.messages import READS_PER_BLOCK, encode
from .world import World, build, rng_for

SPIKE = 65_535


@dataclass
class Plan:
    n_blocks: int
    skip: np.ndarray        # (meters, blocks) never sent
    late: np.ndarray        # held for the late phase
    dup: np.ndarray         # identical re-send later in the stream
    corr: np.ndarray        # version-2 correction later in the stream
    stale: np.ndarray       # version-1 replay after the correction
    malformed: np.ndarray   # an extra malformed copy (kind 1..4)
    null_mask: np.ndarray   # (meters, intervals) reads missing inside a block
    spike_mask: np.ndarray


def plan(settings: Settings, world: World) -> Plan:
    n = len(world.meters)
    t = len(world.times)
    nb = -(-t // READS_PER_BLOCK)
    r = rng_for(settings, "produce")
    skip = r.random((n, nb)) < 0.008
    # multi-day outages: about 0.6% of meters lose 2 to 10 days of blocks
    out_r = rng_for(settings, "outages")
    blocks_per_day = 6
    for i in np.flatnonzero(out_r.random(n) < 0.006):
        length = int(out_r.integers(2, 11)) * blocks_per_day
        b0 = int(out_r.integers(blocks_per_day * 3, max(blocks_per_day * 4, nb - length)))
        skip[i, b0:b0 + length] = True
    late = (~skip) & (r.random((n, nb)) < 0.005)
    dup = (~skip) & (r.random((n, nb)) < 0.01)
    corr = (~skip) & (r.random((n, nb)) < 0.002)
    stale = corr & (r.random((n, nb)) < 0.3)
    mal = np.where(r.random((n, nb)) < 0.0005, r.integers(1, 5, (n, nb)), 0)
    nulls = r.random((n, t)) < 0.003
    starts = np.argwhere(r.random((n, t)) < 0.0005)
    lens = r.integers(2, 5, len(starts))
    for (i, j), ln in zip(starts, lens, strict=True):
        nulls[i, j:j + ln] = True
    spikes = r.random((n, t)) < 0.0002
    return Plan(nb, skip, late, dup, corr, stale, mal, nulls, spikes)


def _block_values(world: World, p: Plan, i: int, b: int) -> list[int | None]:
    j0 = b * READS_PER_BLOCK
    out: list[int | None] = []
    for j in range(j0, j0 + READS_PER_BLOCK):
        if j >= len(world.times) or p.null_mask[i, j]:
            out.append(None)
        elif p.spike_mask[i, j]:
            out.append(SPIKE)
        else:
            out.append(int(world.values[i, j]))
    return out


def messages(settings: Settings, phase: str = "main") -> Iterator[tuple[str, bytes]]:
    """Yield (key, value) in stream order for one phase."""
    world = build(settings)
    p = plan(settings, world)
    n = len(world.meters)
    order_r = rng_for(settings, "order")
    later: dict[int, list[tuple[str, bytes]]] = defaultdict(list)
    for b in range(p.n_blocks):
        start = world.times[b * READS_PER_BLOCK]
        for i in order_r.permutation(n):
            m = world.meters[i].meter_id
            if p.skip[i, b]:
                continue
            vals = _block_values(world, p, i, b)
            if phase == "late":
                if p.late[i, b]:
                    yield m, encode(m, start, vals, 1)
                continue
            if p.late[i, b]:
                continue
            yield m, encode(m, start, vals, 1)
            if p.dup[i, b]:
                later[b + 1 + int(order_r.integers(0, 12))].append((m, encode(m, start, vals, 1)))
            if p.corr[i, b]:
                fixed = [None if v is None else int(round(v * order_r.uniform(0.95, 1.05))) for v in vals]
                d = b + 1 + int(order_r.integers(0, 12))
                later[d].append((m, encode(m, start, fixed, 2)))
                if p.stale[i, b]:
                    later[d + 1 + int(order_r.integers(0, 6))].append((m, encode(m, start, vals, 1)))
            kind = int(p.malformed[i, b])
            if kind == 1:
                yield m, encode(m, start, vals[:15], 1)
            elif kind == 2:
                yield m, encode(m, start.replace(minute=7), vals, 1)
            elif kind == 3:
                yield "MTR-999999", encode("MTR-999999", start, vals, 1)
            elif kind == 4:
                yield m, b'{"meter_id": "' + m.encode() + b'", "values": [1, 2'
        if phase == "main":
            yield from later.pop(b, [])
    if phase == "main":
        for d in sorted(later):
            yield from later[d]


def produce(settings: Settings, phase: str = "main") -> int:
    from confluent_kafka import Producer

    prod = Producer({"bootstrap.servers": settings.kafka_bootstrap, "linger.ms": 50,
                     "batch.num.messages": 10000, "compression.type": "zstd",
                     "enable.idempotence": True, "queue.buffering.max.messages": 500000})
    sent = 0
    for key, value in messages(settings, phase):
        while True:
            try:
                prod.produce(settings.topic, key=key.encode(), value=value)
                break
            except BufferError:
                prod.poll(0.5)
        sent += 1
        if sent % 5000 == 0:
            prod.poll(0)
    prod.flush(60)
    return sent


def create_topic(settings: Settings) -> bool:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    if settings.topic in admin.list_topics(timeout=15).topics:
        return False
    fut = admin.create_topics([NewTopic(settings.topic, num_partitions=settings.topic_partitions,
                                        replication_factor=1)])[settings.topic]
    fut.result(30)
    return True
