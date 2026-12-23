# smart-meter-data-platform

A data platform for smart-meter interval readings. Head-end blocks arrive on Kafka, and an idempotent consumer merges them into Postgres, partitioned by the utility's local day. The consumer commits offsets only after the database commits, so a replay changes nothing. Scheduled jobs then validate and estimate the readings, compute billing determinants and hourly rollups, rank meters for field inspection with a gradient-boosted model, and archive closed days to Parquet. A partition is dropped only after its archive copy has been verified. A weekly drill restores a backup into a scratch database and proves every table matches. Prometheus alerts fire on symptoms, and the cloud environment is described in Terraform and Kubernetes manifests.

This is a reference implementation of the architecture behind a platform I built for a mid-sized regional electric utility. The production build is under NDA, so a few integrations are abstracted behind adapters: Redpanda stands in for Amazon MSK (same Kafka protocol), a local directory and DuckDB stand in for the S3 lake and Athena, pg_dump and pg_restore stand in for RDS snapshot restores, and environment variables stand in for Secrets Manager. It runs on synthetic data, and every company, place, person, phone number and figure in it is made up.

[![ci](https://github.com/AlexKurinets/smart-meter-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/AlexKurinets/smart-meter-data-platform/actions/workflows/ci.yml)

## Architecture

```mermaid
flowchart LR
    HE[Head-end simulator<br/>4-hour blocks per meter] -->|keyed by meter ID| K[(Kafka topic<br/>meter-blocks)]
    K --> C1[consumer]
    K --> C2[consumer]
    C1 -->|COPY to staging, versioned merge,<br/>commit, then offsets| PG[(Postgres 17<br/>core.readings partitioned<br/>by local day)]
    C2 --> PG
    C1 -.->|malformed blocks| DL[(ops.dead_letters)]
    PG --> D[daily job<br/>validate, estimate,<br/>determinants, rollups]
    D --> PG
    PG --> F[fault ranking<br/>features, GBT, dispatch]
    F --> WO[(ops.work_orders)]
    PG --> A[archive job<br/>Parquet, verify, detach, drop]
    A --> L[(lake/readings/local_day=...)]
    PG --> R[restore drill<br/>pg_dump --snapshot, pg_restore,<br/>checksum every table]
    PG --> API[API<br/>usage, intervals, billing,<br/>dispatch, ops, /metrics]
    L --> API
    API --> P[Prometheus<br/>alert rules]
    C1 -.->|/metrics| P
    C2 -.->|/metrics| P
```

Three database roles: `meter_ingest` can write readings, dead letters and day status and nothing else; `meter_owner` owns the schema, the partitions and the jobs; `meter_reader` serves the API and analysts. The simulator's ground truth lives in a `sim` schema that only the owner can read, and the feature code never touches it.

## Design decisions

**A second delivery is harmless, so offsets can follow the commit.** Each batch is copied into a temporary staging table and merged with one `INSERT ... ON CONFLICT` on (meter, interval) that overwrites a row only when the incoming read has a higher head-end version, or when the row is an estimate that filled a gap (`src/meterplat/ingest/merge.py`). The consumer commits Kafka offsets only after Postgres commits (`src/meterplat/ingest/consumer.py`), and the ingest connection runs in autocommit so that commit is a real one, never a savepoint inside a transaction some earlier query left open. A crash between the two commits replays the batch and the merge finds nothing to change. The smoke test replays the whole topic through a rebalanced, three-consumer group and checks that the readings' count and watt-hour total don't move.

**Each block is checked on its own.** A malformed block (wrong length, misaligned start, unknown meter, broken JSON, or a day with no partition) goes to `ops.dead_letters` with its reason, and the rest of the batch lands (`src/meterplat/ingest/messages.py`). Rejecting the whole batch would let one bad block from a head-end firmware change stall a partition.

**Partitions are cut at local midnight.** `core.readings` has one partition per local day (`src/meterplat/partitions.py`), so the fall daylight saving day holds 25 hours (100 intervals) and the spring one 23 (92). Billing expects that count instead of 96. Partitions are created 14 days ahead, and the runway is an alert, because a reading with no partition to land in is rejected.

**Estimates never overwrite actuals, and late actuals replace estimates.** The daily job (`src/meterplat/vee.py`) marks negative reads on meters without solar and reads above the service's physical limit as suspect, and logs the originals to `core.read_edits`. It interpolates gaps of up to an hour that have actual reads on both sides. Longer gaps get the meter's own median for that hour of the week over the previous four weeks, with holidays using the Sunday profile, or the rate class's shape when history is thin. Nothing is estimated once a meter has gone more than seven days without an actual read. A read that lands in an already processed day marks that day for reprocessing (`ops.day_status`), so the bill for that day is recomputed.

**Readings are integer watt-hours, so archive checks are exact.** The archive job (`src/meterplat/archive.py`) writes a day to Parquet, reads it back with DuckDB and compares row count, watt-hour total and estimated-read count with Postgres. Only a matching copy lets the partition be detached (`DETACH PARTITION ... CONCURRENTLY`) and dropped. A mismatch keeps the partition and fails the run, and a test plants one.

**The drill checksums inside the dump's own snapshot.** `src/meterplat/drill.py` opens a repeatable-read transaction, exports its snapshot, takes a row count and content hash of every table (plus a watt-hour total per reading partition), and runs `pg_dump --snapshot` with that snapshot. Consumers writing during the drill therefore can't cause a false mismatch. It restores into a scratch database, compares every table, records the restore time in `ops.drill_runs` and drops the scratch database.

**Jobs leave a record, so a job that stops raises an alert.** Every scheduled job takes an advisory lock (so two copies can't overlap) and writes `ops.job_runs` (`src/meterplat/db.py`). The API's `/metrics` collector (`src/meterplat/metrics.py`) turns those rows into last-success timestamps, which means an alert fires when a job stopped running, not only when it failed. Partition runway, billing completeness, drill age and drill mismatches work the same way. The consumers export lag, batch latency and dead-letter counts directly.

**The fault model is trained on crews' outcomes, with random inspections.** One feature row per meter and week (`src/meterplat/faults/features.py`) compares the week with the meter's own previous three weeks and with its feeder, so a feeder-wide weather swing doesn't look like one household cutting its use. Labels come from simulated crews visiting the old rule list's picks each week, plus random inspections (`src/meterplat/sim/crews.py`). Rule-list labels alone only teach a model where crews were already sent, and `faults evaluate` measures that by training a second model on rule-list labels only (`src/meterplat/faults/model.py`). Dispatch skips meters with a confirmed fault and meters visited in the last four weeks.

**Infrastructure is code even where it isn't run here.** `infra/terraform` describes the AWS environment: private subnets only, RDS for Postgres 17 in Multi-AZ with point-in-time recovery, MSK with TLS and IAM auth, the S3 lake with lifecycle rules and KMS, EKS, and an IAM role per service account that can read only its own database secret. `deploy/k8s` has the consumer Deployment with a disruption budget, the API, the CronJobs (`concurrencyPolicy: Forbid`) and default-deny network policies. CI validates both but doesn't apply them.

## Running it

Needs Docker with Compose. Host ports can be overridden with `METER_PG_PORT` (default 5632), `METER_API_PORT` (8350), `METER_PROM_PORT` (9350) and `METER_KAFKA_PORT` (19192).

```bash
docker compose up -d --build --wait           # Postgres, Redpanda, migrate, 2 consumers, API, scheduler, Prometheus
docker compose run --rm jobs meterctl seed    # the whole synthetic run, about 8 minutes at the default scale
```

`seed` builds the synthetic territory (800 meters on 20 feeders, 84 days ending 2026-11-29), produces about 404,000 head-end blocks to Kafka, waits for the consumers, runs the daily job, produces the late blocks and runs the daily job again. It then replays 11 weeks of rule-list inspections, trains the model, dispatches the last week, evaluates it, archives the 14 days outside the hot window and runs a restore drill. `METER_SIM_METERS`, `METER_SIM_DAYS` and `METER_HOT_DAYS` make it smaller.

Then:

- `http://localhost:8350/ops/status`: partitions and runway, last job runs, last drill, archive, dead letters by reason
- `http://localhost:8350/billing/2026-11-29`: completeness and the meter-days held for review
- `http://localhost:8350/faults/dispatch`: this week's work orders with the reasons behind each score
- `http://localhost:8350/meters/MTR-000123/intervals?day=2026-09-07`: an archived day, served from the lake
- `http://localhost:8350/meters/MTR-000123/usage?start=2026-11-01&end=2026-11-29`: the portal's daily usage, from hourly rollups
- `http://localhost:9350/alerts`: the alert rules and what is firing
- `http://localhost:8350/docs`: the API

Operator commands, all run as `docker compose run --rm jobs meterctl <command>`:

```bash
meterctl ingest checksum                 # readings, watt-hours, actual and estimated counts, dead letters
meterctl daily                           # validate, estimate, bill and roll up every touched day
meterctl partitions maintain             # create partitions 14 days ahead
meterctl archive                         # verified archive of days older than the hot window
meterctl drill                           # backup, restore into a scratch database, compare, drop
meterctl faults train|dispatch|evaluate  # weekly ranking
meterctl lake "select local_day, count(*) from readings group by 1 order by 1"
meterctl bench --n 200                   # the portal's 30-day query: hourly rollups against raw intervals
```

To replay the whole topic and confirm nothing changes:

```bash
docker compose run --rm jobs meterctl ingest checksum
docker compose stop consumer
docker compose exec redpanda rpk group seek meter-ingest --to start -X brokers=localhost:9092
docker compose up -d --wait --no-deps --scale consumer=3 consumer
docker compose run --rm jobs meterctl ingest wait
docker compose run --rm jobs meterctl ingest checksum   # same readings and watt-hours; more dead letters,
                                                        # because blocks for archived days now have no partition
```

### What a default run produced

Measured on 2026-12-23 with Docker Desktop on a Windows 11 laptop, from `docker compose down -v` to the end of `seed` in 475 seconds:

| Step | Result |
|---|---|
| Head-end stream | 403,864 blocks in the main phase and 2,000 late ones; 208 dead-lettered (58 misaligned, 53 unknown meter, 52 wrong length, 45 broken JSON) |
| Ingest | about 6.45 million interval reads merged by two consumers in 79 seconds |
| Validation and estimation | 58,983 reads marked suspect (57,742 negative on meters without solar, 1,241 above the service limit). Estimates left in Postgres after archiving: 24,662 straight-line, 53,379 from the meter's own profile, 931 from the rate-class shape |
| Billing determinants | 99.2% of 67,200 meter-days billable. On 2026-11-29 it was 98.3%, and all 14 meters held for review are reversed-wiring meters past the seven-day estimation limit, so the completeness alert goes pending and fires after its one-hour hold, as it should |
| Fault ranking, week of 2026-11-23 | 54 faults were findable that week, 49 of them bypasses. The model's top 20 held 20 faults (15 bypass, 3 flatline, 2 reversed). The same model trained on rule-list labels only found 5 and no bypasses, and the old rule list found 3 |
| Archive | 14 days and 1,075,126 rows, each day verified against its Parquet copy before its partition was dropped |
| Restore drill | 100 tables and 7,126,379 rows matched; dump 16.6 s, restore 14.7 s |
| Portal query (`bench --n 200`) | a 30-day usage query for one meter: p95 5.8 ms from hourly rollups, 10.2 ms from raw intervals |

Synthetic faults are much cleaner than real ones, so the fault-ranking row shows that the mechanics work, not what to expect in the field. In production the top 50 found a fault about 70% of the time. The rule-labels-only row is the useful comparison: without the random inspections, no bypass is ever labelled and the model never learns to rank one. At 800 meters both portal queries are fast because everything fits in memory; the rollups matter at production size.

## Tests

```bash
scripts/test-in-docker.sh            # pytest inside the app image against a throwaway Postgres 17 on port 5633
```

The 38 tests run against a real Postgres 17. They cover local-midnight partitions and daylight saving, the versioned merge (replays, corrections, stale versions, estimates replaced by late actuals, duplicates within a batch), dead-letter reasons and offsets, role privileges, every estimation rule and its idempotence, holiday profiles, time-of-use determinants, the daily job's touched-day logic, and a verified archive that refuses a lossy copy. An end-to-end module runs the synthetic world through ingest, the daily job, late reads, the rule-list history, training, dispatch, evaluation, archiving, a restore drill and the API without a broker. Alert rules have their own unit tests (`monitoring/alerts_test.yml`, run with `promtool test rules`).

CI (`.github/workflows/ci.yml`) runs ruff and pytest against a Postgres 17 service, then validates the infrastructure: `terraform fmt` and `validate`, `kustomize build | kubeconform -strict`, `promtool check` and `test rules`, and a gitleaks secret scan. It then brings up the Compose stack at a smaller scale and runs `scripts/smoke.sh`, which runs the seed, the replay above with a rebalance, a lake query, the benchmark, a second archive and drill, and checks the API and Prometheus targets, rules and metrics.

## Layout

```
src/meterplat/
  ingest/        messages.py (block checks), merge.py (staging COPY + versioned merge), consumer.py (Kafka loop, metrics)
  partitions.py  local-midnight partitions, runway
  vee.py         validation, interpolation, hour-of-week profiles, the 7-day rule
  billing.py     determinants, hourly rollups, the daily job
  faults/        features.py (meter-week features), model.py (train, rank, dispatch, evaluate)
  archive.py     Parquet export, DuckDB verification, detach and drop, lake queries
  drill.py       snapshot checksums, pg_dump/pg_restore, comparison
  metrics.py     table-backed Prometheus collector
  api.py         FastAPI
  sim/           world.py (territory, loads, faults, confounders), produce.py (head-end stream), crews.py
  schema.sql     schemas, tables, grants
monitoring/      prometheus.yml, alerts.yml, alerts_test.yml
infra/terraform/ VPC, RDS, MSK, S3, KMS, Secrets Manager, EKS, IRSA
deploy/k8s/      Kustomize base and production overlay
scripts/         smoke.sh, smoke_checks.py, test-in-docker.sh
```

## What is deliberately left out

- The production integrations named above: MSK with IAM auth, S3 and Athena, RDS snapshots, Secrets Manager, PagerDuty and the Grafana capacity boards.
- Late reads for days that are already archived. Here they are dead-lettered with reason `no_partition`; production sends them to a correction path that rewrites the Parquet day.
- Rate tables and bill calculation. The platform stops at determinants, as it did in production, where the billing system applied the rates.
- The backfill and dual-write tooling used to migrate the original unpartitioned table.
- Gradual tampering. The change features compare a week with the three before it, and a small cut in evening use doesn't stand out against the meter's peers until it grows, so a bypass that ramps up over several weeks is hard to see, in production as here.
- Scale. The synthetic territory is 800 meters; production was about 300,000, with 24 Kafka partitions instead of 6. The synthetic world also has far more faults than a real one (about 11% of meters), so the billing completeness alert fires on it.

## License

MIT, Alex Kurinets
