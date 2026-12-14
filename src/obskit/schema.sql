create schema if not exists ops;

create table if not exists ops.alert (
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

create table if not exists ops.metric (
  at timestamptz not null,
  name text not null,
  labels jsonb not null,
  value double precision not null
);
create index if not exists metric_name_at on ops.metric (name, at);
