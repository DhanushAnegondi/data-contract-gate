create table stream_commit (
  consumer_id text not null, stream text not null, first_offset bigint not null, last_offset bigint not null,
  n_in int not null, n_out int not null, n_dlq int not null, committed_at timestamptz not null default now(),
  primary key (consumer_id, stream, first_offset),
  check (n_in = last_offset - first_offset + 1), check (n_in = n_out + n_dlq));
create table dlq_index (
  dlq_key text primary key, stage text not null check (stage in ('producer', 'validator', 'translator')),
  input_stream text not null, input_offset bigint, src_offset bigint, rule_id text not null, schema_id int,
  failed_at timestamptz not null, triage text check (triage in ('replayed', 'discarded')), fix text,
  note text, triaged_at timestamptz);
create table landing_file (
  file_id bigint generated always as identity primary key, stream text not null, first_offset bigint not null,
  last_offset bigint not null, event_hour timestamptz not null, path text not null unique, rows int not null,
  max_event_ms bigint not null, max_produced_at_ms bigint not null, unique (stream, first_offset, event_hour));
create table job_watermark (job text primary key, value bigint not null);
create table dq_result (
  run_id uuid not null, check_id text not null, ran_at timestamptz not null,
  status text not null check (status in ('pass', 'fail', 'error')), violations int not null, sample jsonb,
  primary key (run_id, check_id));
create table wiki_hourly (
  wiki text not null, hour timestamptz not null, events bigint not null, edits bigint not null,
  new_pages bigint not null, bot_events bigint not null, distinct_editors bigint not null, bytes_delta bigint not null,
  final boolean not null, revision int not null default 1, primary key (wiki, hour),
  check (extract(epoch from hour) % 3600 = 0));
create table wiki_daily (
  wiki text not null, day date not null, events bigint not null, edits bigint not null, new_pages bigint not null,
  bot_events bigint not null, distinct_editors bigint not null, bytes_delta bigint not null,
  max_file_id bigint not null, revision int not null default 1, primary key (wiki, day));
