"""A synthetic service territory: feeders, meters, load shapes, weather, faults and confounders.

Everything is drawn from one seed, so two processes (the main produce and the late produce)
build the identical world. Every meter ID, feeder and figure is made up.

Faults are what crews should find: a flatlined register (exact zeros while the meter still
reports), reversed wiring (negative reads on a meter without solar) and a bypass (the heavy
loads stop registering, so evening use drops while the overnight base stays). Confounders
look like faults to the old rule list but aren't: vacant homes with the main breaker off, and
vacations, where use falls to standby for a week or so. Solar meters read negative at midday
legitimately.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from functools import lru_cache

import numpy as np

from ..config import Settings
from ..timeutil import days, interval_starts


@dataclass(frozen=True)
class Meter:
    meter_id: str
    feeder_id: str
    rate_class: str
    has_solar: bool
    max_wh: int


@dataclass
class World:
    meters: list[Meter]
    feeders: list[tuple[str, str]]
    faults: dict[str, tuple[str, date]]
    confounders: list[tuple[str, str, date, date]]
    times: list           # UTC interval starts, start .. as_of
    day_of: np.ndarray    # local day index of each interval
    values: np.ndarray    # registered Wh per meter and interval (int32)

    def index(self) -> dict[str, int]:
        return {m.meter_id: i for i, m in enumerate(self.meters)}


def _g(h, mu, sd):
    return np.exp(-0.5 * ((h - mu) / sd) ** 2)


def rng_for(settings: Settings, purpose: str) -> np.random.Generator:
    return np.random.default_rng([settings.sim_seed, sum(map(ord, purpose)) * 7919 + len(purpose)])


def build(settings: Settings) -> World:
    return _build_cached(settings.sim_seed, settings.sim_meters, settings.start, settings.as_of,
                         settings.tz_name, tuple(settings.holidays))


@lru_cache(maxsize=2)
def _build_cached(seed, n, start, as_of, tz_name, holidays) -> World:
    from zoneinfo import ZoneInfo

    s = Settings(sim_seed=seed, sim_meters=n, as_of=as_of, sim_days=(as_of - start).days + 1, tz_name=tz_name)
    tz = ZoneInfo(tz_name)
    rng = rng_for(s, "world")

    n_feeders = max(4, n // 40)
    feeders = [(f"FDR-{i + 1:03d}", f"SUB-{i // 5 + 1:02d}") for i in range(n_feeders)]
    feeder_of = rng.permutation(np.arange(n) % n_feeders)
    commercial = rng.random(n) < 0.15
    solar = (~commercial) & (rng.random(n) < 0.09)
    meters = [Meter(f"MTR-{i + 1:06d}", feeders[feeder_of[i]][0],
                    "small_commercial" if commercial[i] else "residential", bool(solar[i]),
                    50_000 if commercial[i] else 12_000) for i in range(n)]

    # Time grid in local terms.
    dlist = days(start, as_of)
    times, day_of = [], []
    for di, d in enumerate(dlist):
        ts = interval_starts(d, tz)
        times += ts
        day_of += [di] * len(ts)
    day_of = np.array(day_of)
    local = [t.astimezone(tz) for t in times]
    h = np.array([lt.hour + lt.minute / 60 for lt in local])
    holiday_set = set(holidays)
    weekend = np.array([lt.weekday() >= 5 or lt.date() in holiday_set for lt in local])
    nd = len(dlist)
    temp = 22 - 16 * np.arange(nd) / max(1, nd - 1) + rng.normal(0, 2.5, nd)
    sunny = rng.uniform(0.2, 1.0, nd)
    cdd = np.maximum(0, temp - 20)[day_of]
    hdd = np.maximum(0, 16 - temp)[day_of]

    scale = rng.lognormal(0, 0.35, n)
    shift = rng.uniform(-1.0, 1.0, n)[:, None]
    heat_share = rng.uniform(0, 1, n)[:, None]
    hh = h[None, :] - shift
    wk = weekend[None, :]
    res = np.where(
        wk,
        0.25 + 0.35 * _g(hh, 9.5, 1.5) + 0.45 * _g(hh, 14, 3) + 1.0 * _g(hh, 19.0, 2.2),
        0.25 + 0.55 * _g(hh, 7.0, 1.0) + 0.25 * _g(hh, 13, 3) + 1.0 * _g(hh, 19.5, 2.0),
    )
    res = res + 0.12 * cdd[None, :] * _g(hh, 16, 3) + heat_share * 0.10 * hdd[None, :] * (0.6 + 0.4 * _g(hh, 6.5, 2))
    open_ = 1 / (1 + np.exp(-(h - 7.5) * 3)) * (1 / (1 + np.exp((h - 18) * 3)))
    com = 0.8 + np.where(weekend, 0.25, 1.0)[None, :] * (4.0 * open_[None, :] + 0.3 * cdd[None, :] * open_[None, :])
    load = np.where(commercial[:, None], com * 3.0, res) * scale[:, None]
    gen_shape = np.clip(np.sin(np.pi * (h - 6.8) / (17.2 - 6.8)), 0, None) ** 1.3
    cap = rng.uniform(2.5, 5.0, n)[:, None] * solar[:, None]
    gen = cap * sunny[day_of][None, :] * gen_shape[None, :]
    noise = rng.lognormal(0, 0.2, load.shape)
    kw = load * noise - gen
    values = np.rint(kw * 250).astype(np.int64)
    base_wh = (0.25 * 250 * scale)[:, None]

    # Faults and confounders on disjoint meters.
    order = rng.permutation(n)
    taken: set[int] = set()

    def pick(mask, share):
        cand = [i for i in order if mask[i] and i not in taken]
        k = int(round(share * n))
        chosen = cand[:k]
        taken.update(chosen)
        return chosen

    residential_nonsolar = (~commercial) & (~solar)
    faults: dict[str, tuple[str, date]] = {}
    first_day = 14

    def start_day(pre_existing_share=0.0):
        if rng.random() < pre_existing_share:
            return 0
        return int(rng.integers(first_day, nd - 3))

    for i in pick(np.ones(n, bool), 0.025):
        sd = start_day()
        values[i, day_of >= sd] = 0
        faults[meters[i].meter_id] = ("flatline", dlist[sd])
    for i in pick(~solar, 0.02):
        sd = start_day()
        sel = day_of >= sd
        values[i, sel] = -np.abs(values[i, sel])
        faults[meters[i].meter_id] = ("reversed", dlist[sd])
    for i in pick(residential_nonsolar, 0.07):
        sd = start_day(pre_existing_share=0.4)
        sel = day_of >= sd
        b = 1.3 * base_wh[i, 0]
        v = values[i, sel].astype(float)
        values[i, sel] = np.rint(np.minimum(v, b) + 0.3 * np.maximum(0, v - b)).astype(np.int64)
        faults[meters[i].meter_id] = ("bypass", dlist[sd])

    confounders = []
    for i in pick(~commercial, 0.01):
        values[i, :] = 0
        confounders.append((meters[i].meter_id, "vacant", dlist[0], dlist[-1]))
    for i in pick(~commercial, 0.06):
        sd = int(rng.integers(7, nd - 5))
        ln = int(rng.integers(5, 11))
        ed = min(nd - 1, sd + ln - 1)
        sel = (day_of >= sd) & (day_of <= ed)
        standby = np.clip(rng.normal(25, 6, sel.sum()) * scale[i] ** 0.3, 5, None)
        values[i, sel] = np.rint(standby).astype(np.int64)
        confounders.append((meters[i].meter_id, "vacation", dlist[sd], dlist[ed]))

    values = np.clip(values, -40_000, 60_000).astype(np.int32)
    return World(meters, feeders, faults, confounders, times, day_of, values)


def write_reference(conn, world: World) -> None:
    """Load ref.feeders / ref.meters and the simulator's ground truth (sim schema)."""
    with conn.cursor() as cur:
        cur.executemany("insert into ref.feeders values (%s, %s) on conflict do nothing", world.feeders)
        cur.executemany(
            """insert into ref.meters values (%s, %s, %s, %s, %s) on conflict (meter_id) do update
               set feeder_id = excluded.feeder_id, rate_class = excluded.rate_class,
                   has_solar = excluded.has_solar, max_wh_per_interval = excluded.max_wh_per_interval""",
            [(m.meter_id, m.feeder_id, m.rate_class, m.has_solar, m.max_wh) for m in world.meters])
        cur.execute("delete from sim.meter_faults")
        cur.execute("delete from sim.confounders")
        cur.executemany("insert into sim.meter_faults values (%s, %s, %s)",
                        [(k, kind, d) for k, (kind, d) in world.faults.items()])
        cur.executemany("insert into sim.confounders values (%s, %s, %s, %s)", world.confounders)
    conn.commit()


def fault_active(faults: dict[str, tuple[str, date]], meter_id: str, on: date) -> str | None:
    f = faults.get(meter_id)
    if f and f[1] <= on:
        return f[0]
    return None


def summary(world: World) -> dict:
    kinds: dict[str, int] = {}
    for kind, _ in world.faults.values():
        kinds[kind] = kinds.get(kind, 0) + 1
    conf: dict[str, int] = {}
    for _, kind, _, _ in world.confounders:
        conf[kind] = conf.get(kind, 0) + 1
    return {"meters": len(world.meters), "feeders": len(world.feeders), "intervals": len(world.times),
            "faults": kinds, "confounders": conf,
            "solar": sum(m.has_solar for m in world.meters)}

