set local lock_timeout = '2s';

create table ops.stream_commit (
  consumer_id text not null,
  stream text not null,
  first_offset bigint not null,
  last_offset bigint not null,
  n_in int not null,
  n_out int not null,
  n_dlq int not null,
  committed_at timestamptz not null default now(),
  primary key (consumer_id, stream, first_offset),
  constraint n_in_matches_range check (n_in = last_offset - first_offset + 1),
  constraint n_in_is_out_plus_dlq check (n_in = n_out + n_dlq)
);

create table ops.dlq_index (
  dlq_key text primary key,
  stage text not null check (stage in ('producer', 'validator', 'translator')),
  input_stream text not null,
  input_offset bigint,
  src_offset bigint,
  rule_id text not null,
  schema_id int,
  failed_at timestamptz not null,
  triage text check (triage in ('replayed', 'discarded')),
  fix text,
  note text,
  triaged_at timestamptz
);

create table ops.halt (
  halt_id bigint generated always as identity primary key,
  contract text not null,
  opened_at timestamptz not null,
  reason text not null,
  window_in int not null,
  window_dlq int not null,
  at_offset bigint not null,
  closed_at timestamptz,
  note text,
  suppress_until_offset bigint
);
create unique index halt_one_open on ops.halt (contract) where closed_at is null;

create table ops.landing_file (
  file_id bigint generated always as identity primary key,
  stream text not null,
  first_offset bigint not null,
  last_offset bigint not null,
  event_hour timestamptz not null,
  path text not null unique,
  rows int not null,
  max_event_ms bigint not null,
  max_produced_at_ms bigint not null,
  unique (stream, first_offset, event_hour)
);

create table ops.job_watermark (
  job text primary key,
  value bigint not null
);

create table ops.producer_state (
  source text primary key,
  last_event_id text not null,
  updated_at timestamptz not null
);

create table ops.consumer_version (
  consumer_id text not null,
  contract text not null,
  major int not null,
  last_seen_at timestamptz not null,
  primary key (consumer_id, contract, major)
);

create table ops.alert (
  alert_id bigint generated always as identity primary key,
  at timestamptz not null,
  source text not null,
  check_id text not null,
  severity text not null check (severity in ('info', 'warn', 'page')),
  subject text not null,
  owner text not null,
  message text not null,
  dedup_key text not null unique
);

create table ops.metric (
  at timestamptz not null,
  name text not null,
  labels jsonb not null,
  value double precision not null
);
create index metric_name_at on ops.metric (name, at);

create table ops.dq_result (
  run_id uuid not null,
  check_id text not null,
  ran_at timestamptz not null,
  status text not null check (status in ('pass', 'fail', 'error')),
  violations int not null,
  sample jsonb,
  primary key (run_id, check_id)
);
