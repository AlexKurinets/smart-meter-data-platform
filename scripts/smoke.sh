#!/usr/bin/env bash
# End-to-end check of the running Compose stack. Runs every sequence the README documents:
# seed, a full replay of the topic (with a consumer rebalance), API and Prometheus checks, a lake
# query, the portal benchmark, and a second archive and drill run.
set -euo pipefail
cd "$(dirname "$0")/.."
run() { docker compose run --rm -T jobs "$@"; }
out="$(mktemp -d)"

echo "== seed"
run meterctl seed

echo "== replay the whole topic through a rebalanced consumer group"
run meterctl ingest checksum > "$out/before.json"
docker compose stop consumer
docker compose exec -T redpanda rpk group seek meter-ingest --to start -X brokers=localhost:9092
docker compose up -d --wait --no-deps --scale consumer=3 consumer
run meterctl ingest wait --timeout 900
run meterctl ingest checksum > "$out/after.json"
docker compose up -d --wait --no-deps --scale consumer=2 consumer
cat "$out/before.json" "$out/after.json"
run python - "$(cat "$out/before.json")" "$(cat "$out/after.json")" <<'EOF'
import json, sys
before, after = json.loads(sys.argv[1]), json.loads(sys.argv[2])
for k in ("readings", "wh", "actual", "estimated"):
    assert before[k] == after[k], (k, before[k], after[k])
assert after["dead_letters"] > before["dead_letters"], "replayed blocks for archived days should dead-letter"
print("replay changed nothing:", {k: after[k] for k in ("readings", "wh")})
EOF

echo "== lake, benchmark, archive and drill again"
run meterctl lake "select count(*) as reads, count(distinct local_day) as days from readings" | tee "$out/lake.txt"
run meterctl bench --n 50
run meterctl archive
run meterctl drill > "$out/drill.json"
cat "$out/drill.json"

echo "== API and Prometheus"
run python - < scripts/smoke_checks.py
echo "smoke passed"
