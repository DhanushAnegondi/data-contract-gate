set local lock_timeout = '2s';

alter table ops.stream_commit drop constraint if exists commit_bounds;
alter table ops.stream_commit add constraint commit_bounds check (
  last_offset >= first_offset
  and n_in > 0
  and n_out >= 0
  and n_dlq >= 0
  and n_in <= last_offset - first_offset + 1
);

create index if not exists stream_commit_fence
  on ops.stream_commit (consumer_id, stream, last_offset desc);

revoke delete on all tables in schema ops from dcg_app;
alter default privileges in schema ops revoke delete on tables from dcg_app;
