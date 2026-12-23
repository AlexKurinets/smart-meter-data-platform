-- Applied by `meterctl db init` as meter_owner, after the roles exist. Idempotent.

create schema if not exists ref;
create schema if not exists core;
create schema if not exists ops;
create schema if not exists sim;   -- the simulator's ground truth; only the owner can read it

create table if not exists ref.feeders (
    feeder_id   text primary key,
    substation  text not null
);

create table if not exists ref.meters (
    meter_id            text primary key,
    feeder_id           text not null references ref.feeders,
    rate_class          text not null check (rate_class in ('residential', 'small_commercial')),
    has_solar           boolean not null,
    max_wh_per_interval integer not null      -- physical limit of the service, per 15 minutes
);

create table if not exists ref.holidays (
    day   date primary key,
    name  text not null
);

-- Interval readings, one row per meter and 15-minute interval, partitioned by local day.
-- quality: A actual, S suspect (failed validation, waiting for an estimate), E estimated.
-- version: the head-end's version for actual reads; 0 for an estimate that fills a gap.
create table if not exists core.readings (
    meter_id     text        not null,
    read_at      timestamptz not null,
    wh           integer     not null,
    quality      char(1)     not null check (quality in ('A', 'S', 'E')),
    version      smallint    not null,
    method       text,
    received_at  timestamptz not null default now(),
    primary key (meter_id, read_at)
) partition by range (read_at);

create table if not exists core.read_edits (
    meter_id          text        not null,
    read_at           timestamptz not null,
    original_wh       integer     not null,
    original_version  smallint    not null,
    reason            text        not null,
    logged_at         timestamptz not null default now(),
    primary key (meter_id, read_at)
);

create table if not exists core.meter_profiles (
    meter_id    text    not null,
    week_start  date    not null,
    profile     real[]  not null,           -- 672 hour-of-week slots (7 x 96), null where history is thin
    primary key (meter_id, week_start)
);

create table if not exists core.usage_hourly (
    meter_id             text        not null,
    hour_start           timestamptz not null,
    wh                   integer     not null,
    estimated_intervals  smallint    not null,
    primary key (meter_id, hour_start)
);

create table if not exists core.billing_days (
    meter_id             text     not null,
    local_day            date     not null,
    intervals_expected   smallint not null,
    intervals_actual     smallint not null,
    intervals_estimated  smallint not null,
    intervals_missing    smallint not null,
    total_wh             bigint   not null,
    on_peak_wh           bigint   not null,
    off_peak_wh          bigint   not null,
    peak_demand_w        integer,
    billable             boolean  not null,
    computed_at          timestamptz not null default now(),
    primary key (meter_id, local_day)
);

create table if not exists core.meter_weeks (
    meter_id                 text not null,
    week_start               date not null,
    zero_share               real,
    longest_zero_run         integer,
    negative_reads           integer,
    suspect_estimated_share  real,
    evening_ratio_vs_own     real,
    overnight_vs_own         real,
    level_vs_own             real,
    level_vs_feeder          real,
    evening_ratio_vs_peers   real,            -- evening/overnight ratio against the same rate class on the feeder
    rule_score               real not null,   -- the old rule list: near-zero days plus days with negatives
    primary key (meter_id, week_start)
);

create table if not exists ops.dead_letters (
    id              bigserial primary key,
    received_at     timestamptz not null default now(),
    kafka_partition integer,
    kafka_offset    bigint,
    meter_id        text,
    reason          text not null,
    payload         text not null
);

create table if not exists ops.day_status (
    local_day     date primary key,
    touched_at    timestamptz not null,
    processed_at  timestamptz
);

create table if not exists ops.job_runs (
    id           bigserial primary key,
    job          text not null,
    started_at   timestamptz not null default now(),
    finished_at  timestamptz,
    ok           boolean,
    detail       jsonb not null default '{}'
);
create index if not exists job_runs_job_idx on ops.job_runs (job, finished_at desc);

create table if not exists ops.archive_runs (
    local_day      date primary key,
    rows           bigint not null,
    wh_sum         bigint not null,
    estimated_rows bigint not null,
    file           text   not null,
    sha256         text   not null,
    verified_at    timestamptz not null,
    dropped_at     timestamptz
);

create table if not exists ops.drill_runs (
    id               bigserial primary key,
    started_at       timestamptz not null,
    finished_at      timestamptz not null,
    ok               boolean not null,
    dump_seconds     real,
    restore_seconds  real,
    tables_checked   integer not null,
    mismatches       integer not null,
    detail           jsonb not null default '{}'
);

create table if not exists ops.models (
    version      serial primary key,
    trained_at   timestamptz not null default now(),
    label_weeks  text not null,
    n_labels     integer not null,
    n_positive   integer not null,
    features     text[] not null,
    metrics      jsonb not null default '{}',
    artifact     bytea not null
);

-- One row per inspection. source: rule (the old list), model, or random.
create table if not exists ops.work_orders (
    meter_id      text not null,
    week_start    date not null,
    source        text not null check (source in ('rule', 'model', 'random')),
    rank          integer,
    score         real,
    reasons       jsonb not null default '[]',
    outcome       text check (outcome in ('fault', 'tamper', 'no_issue')),
    completed_on  date,
    primary key (meter_id, week_start)
);

create table if not exists sim.meter_faults (
    meter_id   text primary key,
    kind       text not null check (kind in ('flatline', 'reversed', 'bypass')),
    starts_on  date not null
);

create table if not exists sim.confounders (
    meter_id   text not null,
    kind       text not null check (kind in ('vacant', 'vacation')),
    starts_on  date not null,
    ends_on    date not null,
    primary key (meter_id, kind, starts_on)
);

-- Grants. Access through the partitioned parent is checked on the parent only, so new
-- partitions need no grants of their own.
grant usage on schema ref, core, ops to meter_ingest, meter_reader;
grant select on ref.meters to meter_ingest;
grant select, insert, update on core.readings to meter_ingest;
grant insert on ops.dead_letters to meter_ingest;
grant usage on sequence ops.dead_letters_id_seq to meter_ingest;
grant select, insert, update on ops.day_status to meter_ingest;
grant select on all tables in schema ref, core, ops to meter_reader;
