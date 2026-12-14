set local lock_timeout = '2s';

create table mart.wiki_hourly (
  wiki text not null,
  hour timestamptz not null,
  events bigint not null,
  edits bigint not null,
  new_pages bigint not null,
  bot_events bigint not null,
  distinct_editors bigint not null,
  bytes_delta bigint not null,
  final boolean not null,
  revision int not null default 1,
  primary key (wiki, hour),
  constraint hour_on_the_hour check (extract(epoch from hour) % 3600 = 0)
);

create table mart.wiki_daily (
  wiki text not null,
  day date not null,
  events bigint not null,
  edits bigint not null,
  new_pages bigint not null,
  bot_events bigint not null,
  distinct_editors bigint not null,
  bytes_delta bigint not null,
  max_file_id bigint not null,
  revision int not null default 1,
  primary key (wiki, day)
);
