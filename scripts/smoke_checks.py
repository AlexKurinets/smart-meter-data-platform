"""API and Prometheus checks, run inside the Compose network by scripts/smoke.sh."""
from __future__ import annotations

import json
import os
import time
import urllib.parse
import urllib.request
from datetime import date, timedelta

API = os.environ.get("SMOKE_API", "http://api:8000")
PROM = os.environ.get("SMOKE_PROM", "http://prometheus:9090")


def get(url: str, **params):
    if params:
        url += "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.loads(r.read())


def main() -> None:
    st = get(f"{API}/ops/status")
    as_of = date.fromisoformat(st["as_of"])
    assert st["partitions"]["runway_days"] == 14, st["partitions"]
    assert st["days_pending"] == 0, st["days_pending"]
    assert st["archive"]["days"] > 0, st["archive"]
    assert st["last_drill"]["ok"] and st["last_drill"]["mismatches"] == 0, st["last_drill"]
    for job in ("partitions", "daily", "archive", "drill", "faults"):
        assert st["jobs"][job]["ok"], (job, st["jobs"][job])
    print("ops status ok:", {k: st[k] for k in ("partitions", "archive", "dead_letters")})

    bill = get(f"{API}/billing/{as_of.isoformat()}")
    assert bill["meter_days"] > 0 and 0.9 < bill["completeness"] <= 1, bill
    print("billing", as_of, "completeness", bill["completeness"])

    archived = date.fromisoformat(st["archive"]["first"])
    disp = get(f"{API}/faults/dispatch")
    assert disp["work_orders"], disp
    meter = disp["work_orders"][0]["meter_id"]
    cold = get(f"{API}/meters/{meter}/intervals", day=archived.isoformat())
    hot = get(f"{API}/meters/{meter}/intervals", day=as_of.isoformat())
    assert cold["source"] == "lake" and hot["source"] == "postgres", (cold["source"], hot["source"])
    use = get(f"{API}/meters/{meter}/usage", start=(as_of - timedelta(days=29)).isoformat(), end=as_of.isoformat())
    assert len(use["rows"]) >= 25, len(use["rows"])
    print("intervals from lake and postgres, usage rows:", len(use["rows"]))

    # Prometheus: both scrape jobs up, rules loaded, table metrics present.
    deadline = time.monotonic() + 120
    while True:
        targets = get(f"{PROM}/api/v1/targets")["data"]["activeTargets"]
        up = {}
        for t in targets:
            up.setdefault(t["labels"]["job"], []).append(t["health"])
        if up.get("meter-api") == ["up"] and up.get("meter-consumer", []).count("up") >= 2:
            break
        if time.monotonic() > deadline:
            raise AssertionError(f"targets not up: {up}")
        time.sleep(5)
    rules = [r["name"] for g in get(f"{PROM}/api/v1/rules")["data"]["groups"] for r in g["rules"]]
    assert {"MeterIngestStalled", "MeterPartitionRunwayLow", "MeterRestoreDrillStale"} <= set(rules), rules
    runway = get(f"{PROM}/api/v1/query", query="meter_partitions_runway_days")["data"]["result"]
    assert runway and float(runway[0]["value"][1]) == 14, runway
    firing = [a["labels"]["alertname"] for a in get(f"{PROM}/api/v1/alerts")["data"]["alerts"] if a["state"] == "firing"]
    print("prometheus ok: targets", up, "rules", len(rules), "firing", firing)


if __name__ == "__main__":
    main()
